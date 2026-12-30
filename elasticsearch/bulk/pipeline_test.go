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

func TestOrderedSameKeyFlush_ExternalVersionAndInvalidActions(t *testing.T) {
	for _, concurrent := range []int{1, 4} {
		t.Run(fmt.Sprintf("concurrent_%d", concurrent), func(t *testing.T) {
			var mu sync.Mutex
			var reqBodies []string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				mu.Lock()
				reqBodies = append(reqBodies, string(raw))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"errors":false}`))
			}))
			defer srv.Close()

			es, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
			if err != nil {
				t.Fatal(err)
			}
			defer es.Close()

			handler := &recordingSinkHandler{}
			cfg := &config.Config{
				Elasticsearch: config.Elasticsearch{
					Urls:                   []string{srv.URL},
					CollectionIndexMapping: map[string]string{"_default": "idx"},
					BatchSizeLimit:         100,
					BatchTickerDuration:    time.Hour,
					ConcurrentRequest:      concurrent,
				},
			}
			cfg.ApplyDefaults()

			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			takeBodies := func() []string {
				mu.Lock()
				defer mu.Unlock()
				out := append([]string(nil), reqBodies...)
				reqBodies = nil
				return out
			}

			// 1) Descending external versions 12 -> 11 on key "ext-k" must NOT overwrite;
			//    they must flush in two sequential _bulk requests with a single final Ack.
			var acks atomic.Int32
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("ext-k"), []byte(`{"v":12}`), nil).
						WithExternalVersion(12),
					document.NewIndexActionWithIndexName("idx", []byte("ext-k"), []byte(`{"v":11}`), nil).
						WithExternalVersion(11),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 1: expected exactly 1 Ack across ordered chunk split, got %d", got)
			}
			if got := takeBodies(); len(got) != 2 || !strings.Contains(got[0], `"version":12`) || !strings.Contains(got[1], `"version":11`) {
				t.Fatalf("descending external versions collapsed or reordered: %v", got)
			}

			// 2) External followed by unconditional action on the same key also flushes in order.
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("mixed-k"), []byte(`{"v":2}`), nil).
						WithExternalVersion(2),
					document.NewIndexActionWithIndexName("idx", []byte("mixed-k"), []byte(`{"v":3}`), nil),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 2: expected 1 Ack, got %d", got)
			}
			if got := takeBodies(); len(got) != 2 ||
				!strings.Contains(got[0], `"version":2`) ||
				strings.Contains(got[1], `"version"`) ||
				!strings.Contains(got[1], `{"v":3}`) {
				t.Fatalf("external followed by unconditional action collapsed or kept version: %v", got)
			}

			// 3) Valid v11 followed by locally invalid v12 (CAS=0): v11 flushes and succeeds before invalid v12 errors.
			handler.mu.Lock()
			handler.success = nil
			handler.errors = nil
			handler.mu.Unlock()

			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("mix-k"), []byte(`{"v":11}`), nil).
						WithExternalVersion(11),
					document.NewIndexActionWithIndexName("idx", []byte("mix-k"), []byte(`{"v":12}`), nil).
						WithExternalVersionFromCAS(0),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 3: expected 1 Ack, got %d", got)
			}
			if got := takeBodies(); len(got) != 1 || !strings.Contains(got[0], `"version":11`) {
				t.Fatalf("valid v11 did not flush before invalid v12: %v", got)
			}
			handler.mu.Lock()
			succLen, errLen := len(handler.success), len(handler.errors)
			handler.mu.Unlock()
			if succLen != 1 || errLen != 1 {
				t.Fatalf("expected 1 success (v11) and 1 error (invalid v12), got %d / %d", succLen, errLen)
			}

			// 4) Unconditional Index with explicit ConflictPolicyStrict remains deduplicatable.
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("dedup-k"), []byte(`{"v":1}`), nil).
						WithConflictPolicy(document.ConflictPolicyStrict),
					document.NewIndexActionWithIndexName("idx", []byte("dedup-k"), []byte(`{"v":2}`), nil).
						WithConflictPolicy(document.ConflictPolicyStrict),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 4: expected 1 Ack, got %d", got)
			}
			if got := takeBodies(); len(got) != 1 || strings.Contains(got[0], `"v":1`) || !strings.Contains(got[0], `"v":2`) {
				t.Fatalf("unconditional Strict actions should deduplicate to v:2 in 1 call, got: %v", got)
			}

			// 5) Switching version modes must not coalesce equal or older writes.
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("seq-k"), []byte(`{"v":12}`), nil).
						WithExternalVersion(12),
					document.NewIndexActionWithIndexName("idx", []byte("seq-k"), []byte(`{"v":12}`), nil).
						WithExternalGTEVersion(12),
					document.NewIndexActionWithIndexName("idx", []byte("seq-k"), []byte(`{"v":11}`), nil).
						WithExternalGTEVersion(11),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 5: expected 1 Ack, got %d", got)
			}
			want := []string{
				`"version":12,"version_type":"external"`,
				`"version":12,"version_type":"external_gte"`,
				`"version":11,"version_type":"external_gte"`,
			}
			got5 := takeBodies()
			if len(got5) != len(want) {
				t.Fatalf("expected %d ordered requests, got %d: %v", len(want), len(got5), got5)
			}
			for i, meta := range want {
				if !strings.Contains(got5[i], meta) {
					t.Fatalf("request %d missing %s: %v", i, meta, got5[i])
				}
			}

			// 6) Equal-version external_gte Index -> Delete -> Index sequence flushes as 3 ordered requests.
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("ordered-gte"), []byte(`{"value":"A"}`), nil).
						WithExternalGTEVersion(100),
					document.NewDeleteActionWithIndexName("idx", []byte("ordered-gte"), nil).
						WithExternalGTEVersion(100),
					document.NewIndexActionWithIndexName("idx", []byte("ordered-gte"), []byte(`{"value":"B"}`), nil).
						WithExternalGTEVersion(100),
				}
			}, func() { acks.Add(1) }, nil)
			b.Drain()

			if got := acks.Swap(0); got != 1 {
				t.Fatalf("case 6: expected 1 Ack, got %d", got)
			}
			wantGTE := []string{
				`{"index":{"_index":"idx","_id":"ordered-gte","version":100,"version_type":"external_gte"}}`,
				`{"delete":{"_index":"idx","_id":"ordered-gte","version":100,"version_type":"external_gte"}}`,
				`{"index":{"_index":"idx","_id":"ordered-gte","version":100,"version_type":"external_gte"}}`,
			}
			got6 := takeBodies()
			if len(got6) != len(wantGTE) {
				t.Fatalf("expected %d ordered GTE requests, got %d: %v", len(wantGTE), len(got6), got6)
			}
			for i, meta := range wantGTE {
				if !strings.Contains(got6[i], meta) {
					t.Fatalf("ordered GTE request %d missing %s: %v", i, meta, got6[i])
				}
			}
			if !strings.Contains(got6[0], `{"value":"A"}`) || !strings.Contains(got6[2], `{"value":"B"}`) {
				t.Fatalf("ordered GTE source payloads reordered or dropped: %v", got6)
			}
		})
	}
}
