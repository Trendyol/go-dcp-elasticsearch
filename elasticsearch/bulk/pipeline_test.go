package bulk

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

func newPipelineTestBulkWithCheckpoint(t *testing.T, srvURL string, batchSize, concurrent int, checkpointType string) *Bulk {
	t.Helper()
	es, err := client.NewClient(client.Config{
		Addresses:    []string{srvURL},
		DisableRetry: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(es.Close)

	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{srvURL},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			BatchSizeLimit:         batchSize,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      concurrent,
			MaxRetries:             1,
		},
	}
	cfg.Dcp.Checkpoint.Type = checkpointType
	cfg.ApplyDefaults()
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, nil)
	if err != nil {
		t.Fatalf("NewBulk: %v", err)
	}
	t.Cleanup(b.Close)
	return b
}

func newPipelineTestBulk(t *testing.T, srvURL string, batchSize, concurrent int) *Bulk {
	t.Helper()
	return newPipelineTestBulkWithCheckpoint(t, srvURL, batchSize, concurrent, "")
}

func TestPipeline_FullBatchPerConcurrentRequestAndFIFOAck(t *testing.T) {
	gate1 := make(chan struct{})
	var (
		inFlight   atomic.Int32
		maxSeen    atomic.Int32
		b1Entered  = make(chan struct{})
		b2Finished = make(chan struct{})
		mu         sync.Mutex
		reqSizes   []int
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		cur := inFlight.Add(1)
		for {
			prev := maxSeen.Load()
			if cur <= prev || maxSeen.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer inFlight.Add(-1)

		lines := strings.Count(body, `"index":`)
		mu.Lock()
		reqSizes = append(reqSizes, lines)
		mu.Unlock()

		if strings.Contains(body, `"b1-0"`) {
			close(b1Entered)
			<-gate1
		}
		_, _ = w.Write([]byte(`{"errors":false}`))
		if strings.Contains(body, `"b2-0"`) {
			close(b2Finished)
		}
	}))
	defer srv.Close()

	// Each batch has 2 actions = batchSizeLimit; must NOT split into 1-action chunks.
	b := newPipelineTestBulk(t, srv.URL, 2, 3)

	var ackMu sync.Mutex
	var ackOrder []int
	recordAck := func(id int) func() {
		return func() {
			ackMu.Lock()
			ackOrder = append(ackOrder, id)
			ackMu.Unlock()
		}
	}

	dispatch := func(prefix string, ackID int) {
		b.ProcessBatch(2, func(i int) (time.Time, string, []document.ESActionDocument) {
			id := fmt.Sprintf("%s-%d", prefix, i)
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte(id), []byte(`{"v":1}`), nil),
			}
		}, recordAck(ackID), nil)
	}

	dispatch("b1", 1)
	<-b1Entered
	dispatch("b2", 2)
	<-b2Finished
	// All-skipped batch 3 arrives while batch 1 is still in flight: must wait for FIFO order.
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", nil
	}, recordAck(3), nil)

	ackMu.Lock()
	premature := len(ackOrder)
	ackMu.Unlock()
	if premature != 0 {
		t.Fatalf("expected 0 acks while batch 1 is in flight, got %v", ackOrder)
	}

	close(gate1)
	b.Drain()

	if maxSeen.Load() < 2 {
		t.Fatalf("expected >= 2 concurrent in-flight bulk requests, got %d", maxSeen.Load())
	}
	if !reflect.DeepEqual(reqSizes, []int{2, 2}) {
		t.Fatalf("expected each bulk request to keep full batchSizeLimit=2, got %v", reqSizes)
	}
	if !reflect.DeepEqual(ackOrder, []int{1, 2, 3}) {
		t.Fatalf("expected strict FIFO ack order [1 2 3], got %v", ackOrder)
	}
}

func TestPipeline_PerKeyOrderingBarrier(t *testing.T) {
	v1Started := make(chan struct{})
	releaseV1 := make(chan struct{})
	var mu sync.Mutex
	var trace []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := string(raw)
		tag := "v2"
		if strings.Contains(body, `"v":1`) {
			tag = "v1"
		}
		mu.Lock()
		trace = append(trace, "start:"+tag)
		mu.Unlock()
		if tag == "v1" {
			close(v1Started)
			<-releaseV1
		}
		mu.Lock()
		trace = append(trace, "end:"+tag)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv.Close()

	b := newPipelineTestBulk(t, srv.URL, 10, 4)
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("hot"), []byte(`{"v":1}`), nil),
		}
	}, func() {}, nil)
	<-v1Started

	v2Submitted := make(chan struct{})
	go func() {
		defer close(v2Submitted)
		b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("hot"), []byte(`{"v":2}`), nil),
			}
		}, func() {}, nil)
	}()

	time.Sleep(30 * time.Millisecond)
	select {
	case <-v2Submitted:
		t.Fatal("batch 2 sharing key 'hot' must block until batch 1 completes")
	default:
	}

	close(releaseV1)
	<-v2Submitted
	b.Drain()

	want := []string{"start:v1", "end:v1", "start:v2", "end:v2"}
	if !reflect.DeepEqual(trace, want) {
		t.Fatalf("out-of-order write for same key: got %v, want %v", trace, want)
	}
}

func TestPipeline_AsyncFailureHaltsAcksAndNoDoublePanicOnClose(t *testing.T) {
	b1Gate := make(chan struct{})
	b2Done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if strings.Contains(string(raw), `"fail-doc"`) {
			<-b1Gate
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"boom"}`))
			return
		}
		_, _ = w.Write([]byte(`{"errors":false}`))
		close(b2Done)
	}))
	defer srv.Close()

	b := newPipelineTestBulk(t, srv.URL, 10, 2)
	var acks atomic.Int32
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("fail-doc"), []byte(`{}`), nil),
		}
	}, func() { acks.Add(1) }, nil)
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("ok-doc"), []byte(`{}`), nil),
		}
	}, func() { acks.Add(1) }, nil)

	<-b2Done
	close(b1Gate)

	var panicked any
	func() {
		defer func() { panicked = recover() }()
		b.Drain()
	}()
	if panicked == nil {
		t.Fatal("expected Drain to panic on failed async batch")
	}
	if acks.Load() != 0 {
		t.Fatalf("expected 0 acks when batch 1 failed (batch 2 must not jump ahead), got %d", acks.Load())
	}
	// Close must not double-panic or deadlock.
	b.Close()
}

func TestPipeline_FanOutAndForceCommitSyncDrain(t *testing.T) {
	var reqCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(15 * time.Millisecond)
		reqCount.Add(1)
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv.Close()

	b := newPipelineTestBulk(t, srv.URL, 2, 2)
	var acked atomic.Int32
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		out := make([]document.ESActionDocument, 5)
		for i := range out {
			out[i] = document.NewIndexAction([]byte{byte('a' + i)}, []byte(`{}`), nil)
		}
		return time.Now(), "_default", out
	}, func() { acked.Add(1) }, nil)
	b.Drain()
	if reqCount.Load() != 3 || acked.Load() != 1 {
		t.Fatalf("expected 3 fan-out requests and 1 ack, got reqs=%d acked=%d", reqCount.Load(), acked.Load())
	}

	// forceCommit drains synchronously before ProcessBatch returns (shutdown/rebalance straggler contract).
	// In default auto mode, batch.Ack() runs synchronously while batch.Commit() is left to go-dcp.
	b.SetForceCommit(true)
	var autoAcked, autoCommitted atomic.Int32
	b.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("last-auto"), []byte(`{}`), nil),
		}
	}, func() { autoAcked.Add(1) }, func() { autoCommitted.Add(1) })
	if autoAcked.Load() != 1 || autoCommitted.Load() != 0 {
		t.Fatalf("expected synchronous ack and 0 commits under forceCommit in auto mode, got ack=%d commit=%d",
			autoAcked.Load(), autoCommitted.Load())
	}

	// In manual mode, forceCommit drains synchronously and commits after ack.
	bManual := newPipelineTestBulkWithCheckpoint(t, srv.URL, 2, 2, "manual")
	bManual.SetForceCommit(true)
	var stragglerAcked, stragglerCommitted atomic.Int32
	bManual.ProcessBatch(1, func(_ int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("last"), []byte(`{}`), nil),
		}
	}, func() { stragglerAcked.Add(1) }, func() { stragglerCommitted.Add(1) })
	if stragglerAcked.Load() != 1 || stragglerCommitted.Load() != 1 {
		t.Fatalf("expected synchronous ack+commit under forceCommit in manual mode, got ack=%d commit=%d",
			stragglerAcked.Load(), stragglerCommitted.Load())
	}
}
