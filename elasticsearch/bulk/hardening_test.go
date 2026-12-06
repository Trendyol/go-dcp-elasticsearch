package bulk

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/models"
	"github.com/valyala/fasthttp"
)

func TestNDJSON_EscapingAndMultilineCompaction(t *testing.T) {
	routing := "r\"1\n2\\3"
	pretty := []byte("{\n  \"a\": 1,\n  \"msg\": \"line1\\nline2\"\n}\n")
	raw := appendEsActionJSON(
		nil,
		[]byte("id\\\"\n\r\x00"),
		document.Index,
		"idx\"name\n",
		&routing,
		pretty,
		[]byte("t\"p\n"),
	)
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected strictly 2 NDJSON lines, got %d:\n%s", len(lines), raw)
	}
	var meta map[string]map[string]string
	if err := json.Unmarshal([]byte(lines[0]), &meta); err != nil {
		t.Fatalf("metadata line invalid JSON: %v (%s)", err, lines[0])
	}
	if meta["index"]["_id"] != "id\\\"\n\r\x00" || meta["index"]["_index"] != "idx\"name\n" ||
		meta["index"]["routing"] != routing || meta["index"]["_type"] != "t\"p\n" {
		t.Fatalf("unexpected decoded metadata: %+v", meta)
	}
	if lines[1] != `{"a":1,"msg":"line1\nline2"}` {
		t.Fatalf("expected compacted JSON body, got %s", lines[1])
	}

	// Invalid JSON containing literal newlines stays single-line NDJSON (no extra action injected).
	malformed := appendEsActionJSON(nil, []byte("k"), document.Index, "idx", nil, []byte("{bad\n{\"delete\":{}}"), nil)
	if bytes.Count(malformed, []byte("\n")) != 2 {
		t.Fatalf("expected malformed body to stay on 1 NDJSON line, got:\n%s", malformed)
	}

	// Unknown action type panics explicitly instead of emitting truncated JSON.
	assertBulkPanics(t, func() {
		_ = appendEsActionJSON(nil, []byte("k"), document.EsAction("Bogus"), "idx", nil, nil, nil)
	})
}

func TestParseBulkItemErrors_StrictValidation(t *testing.T) {
	badPayloads := []struct {
		name     string
		body     string
		expected int
	}{
		{"missing_errors", `{}`, 1},
		{"truncated_after_false", `{"errors":false,"items":[{`, 1},
		{"trailing_garbage", `{"errors":false} garbage`, -1},
		{"errors_true_no_items", `{"errors":true}`, 1},
		{"errors_true_null_items", `{"errors":true,"items":null}`, 1},
		{"errors_true_zero_failed", `{"errors":true,"items":[{"index":{"_id":"1","status":201}}]}`, 1},
		{"short_items_array", `{"errors":false,"items":[{"index":{"_id":"1","status":201}}]}`, 2},
		{"corrupt_item_status", `{"errors":true,"items":[{"index":{"status":"not-int","error":{"type":"bad"}}}]}`, 1},
	}
	for _, tc := range badPayloads {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseBulkItemErrorsBytesWithCount([]byte(tc.body), tc.expected); err == nil {
				t.Fatalf("expected parse error for %s (%s)", tc.name, tc.body)
			}
		})
	}
}

func TestRetry_BackoffOverflowAndFastHTTPSentinels(t *testing.T) {
	if got := backoffDuration(5, -3, time.Second); got != 0 {
		t.Fatalf("negative initial must return 0, got %v", got)
	}
	if got := backoffDuration(1_000_000, 0, time.Second); got != 0 {
		t.Fatalf("zero initial must return 0 immediately, got %v", got)
	}
	// math.MaxInt64 must not overflow int64(backoff)+1 and panic.
	got := backoffDuration(3, time.Duration(1<<62), time.Duration(math.MaxInt64))
	if got < 0 {
		t.Fatalf("unexpected negative backoff: %v", got)
	}

	for _, err := range []error{
		fasthttp.ErrNoFreeConns,
		fasthttp.ErrDialTimeout,
		fasthttp.ErrTLSHandshakeTimeout,
		fasthttp.ErrConnectionClosed,
	} {
		if !isRetryableTransportErr(err) {
			t.Fatalf("expected %v to be retryable", err)
		}
	}
}

func TestBulk_MultiClusterPanicRecoveryAndByteChunkingAndCallerIsolation(t *testing.T) {
	st := &stubTransport{responder: func(call int) (*http.Response, error) {
		if call == 1 {
			return jsonResp(http.StatusUnauthorized, `{"error":"unauthorized"}`), nil
		}
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         100,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			Clusters:               map[string]config.Elasticsearch{"eu": {MaxRetries: 1, CollectionIndexMapping: map[string]string{"_default": "idx-eu"}}},
		}},
		nil,
		map[string]*client.Client{
			"":   esClientWithTransport(t, st),
			"eu": esClientWithTransport(t, st),
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// HTTP 401 panic inside errgroup child goroutine must be recovered and re-panicked on caller goroutine.
	assertBulkPanics(t, func() {
		a1 := document.NewIndexAction([]byte("1"), []byte(`{}`), nil)
		a2 := document.NewIndexAction([]byte("2"), []byte(`{}`), nil)
		a2.ClusterKey = "eu"
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{a1, a2}
		}, nil, nil)
	})

	// Pre-append byte-size chunking + caller slice non-mutation.
	var calls atomic.Int32
	stOK := &stubTransport{responder: func(_ int) (*http.Response, error) {
		calls.Add(1)
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}
	bChunk, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         100,
			BatchByteSizeLimit:     120,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stOK)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bChunk.Close()

	callerSlice := []document.ESActionDocument{
		document.NewIndexAction([]byte("c1"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
		document.NewIndexAction([]byte("c2"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
		document.NewIndexAction([]byte("c3"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
	}
	bChunk.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", callerSlice
	}, nil, nil)
	if calls.Load() < 3 {
		t.Fatalf("expected byte-size pre-append chunking into 3 calls, got %d", calls.Load())
	}
	if callerSlice[0].IndexName != "" {
		t.Fatalf("caller slice was mutated in place: IndexName=%q", callerSlice[0].IndexName)
	}
}

func TestBulk_PipelineAckPanicDoesNotDeadlockAndCloseStopsRetrySleep(t *testing.T) {
	// Ack panic in pipeline must NOT leave p.acking=true or deadlock Drain.
	stOK := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stOK)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	assertBulkPanics(t, func() {
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", nil
		}, func() { panic("ack boom") }, nil)
	})
	// Pipeline must be unlocked and drain immediately.
	b.Drain()

	// Concurrent waiter on waitAndTakeFatalLocked never panics with nil.
	p := newBulkPipeline(2)
	p.fatalErr = "real fatal"
	p.inFlight = 1
	var wg sync.WaitGroup
	errs := make(chan any, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.mu.Lock()
			e := p.waitAndTakeFatalLocked()
			p.mu.Unlock()
			errs <- e
		}()
	}
	time.Sleep(20 * time.Millisecond)
	p.mu.Lock()
	p.inFlight = 0
	p.cond.Broadcast()
	p.mu.Unlock()
	wg.Wait()
	close(errs)
	for e := range errs {
		if e == nil {
			t.Fatal("waitAndTakeFatalLocked returned nil fatal error")
		}
	}

	// Close() interrupts long retry backoff sleep promptly.
	st503 := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusServiceUnavailable, `{"error":"busy"}`), nil
	}}
	bRetry, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			Retry: &config.Retry{
				Enabled:         true,
				MaxRetries:      10,
				RetryOnStatus:   []int{503},
				InitialInterval: 10 * time.Second,
				MaxInterval:     10 * time.Second,
			},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, st503)},
		&recordingHandler{},
	)
	if err != nil {
		t.Fatal(err)
	}
	bRetry.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("k"), []byte(`{}`), nil)}
	}, nil, nil)
	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	bRetry.Close()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close() did not cancel retry backoff sleep promptly: %v", time.Since(start))
	}
}

func TestBulk_HotKeyArenaCompactionAndRebalanceDropsPendingAcksAndBoundedIndexCardinality(t *testing.T) {
	b, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         100,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, &stubTransport{})},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	var acked atomic.Int32
	ctx := &models.ListenerContext{Ack: func() { acked.Add(1) }}
	payload := bytes.Repeat([]byte("a"), 256)
	doc := []byte(fmt.Sprintf(`{"v":"%s"}`, payload))
	for range 200 {
		b.AddActions(ctx, time.Now(), []document.ESActionDocument{
			document.NewIndexAction([]byte("hot"), doc, nil),
		}, "_default", true)
	}
	// Tail overwrite keeps arena tiny despite 200 updates to the same key.
	if len(b.ndjsonArena) > 1024 {
		t.Fatalf("expected tail overwrite to keep ndjsonArena bounded, got %d bytes", len(b.ndjsonArena))
	}
	// Rebalance clears buffered actions WITHOUT invoking un-flushed acks.
	b.PrepareStartRebalancing()
	if acked.Load() != 0 {
		t.Fatalf("expected 0 acks after rebalance discarded un-flushed batch, got %d", acked.Load())
	}

	// Bounded index_name cardinality + deterministic sorted snapshot.
	b.LockMetrics()
	for i := range maxTrackedIndexLabels + 25 {
		b.countSuccessLocked(&document.ESActionDocument{
			Type:      document.Index,
			IndexName: fmt.Sprintf("idx-%04d", i),
		})
	}
	b.UnlockMetrics()
	if got := b.metric.IndexingSuccessActionCounter[overflowIndexLabel]; got != 25 {
		t.Fatalf("expected 25 overflow index counts under %q, got %d", overflowIndexLabel, got)
	}
	snap := b.SnapshotMetrics()
	for i := 1; i < len(snap.Actions); i++ {
		prev, cur := snap.Actions[i-1], snap.Actions[i]
		if prev.ActionType == cur.ActionType && prev.Result == cur.Result && prev.IndexName > cur.IndexName {
			t.Fatalf("SnapshotMetrics().Actions not sorted at %d: %q > %q", i, prev.IndexName, cur.IndexName)
		}
	}

	// NewBulk nil config & nil client checks.
	if _, err := NewBulk(nil, nil, map[string]*client.Client{"": {}}, nil); err == nil {
		t.Fatal("expected error for nil config")
	}
	if _, err := NewBulk(&config.Config{}, nil, map[string]*client.Client{"": {}, "eu": nil}, nil); err == nil {
		t.Fatal("expected error for nil named client")
	}

	// Nil BatchItem.Action skipped safely in getActions/getBytes/measureBatchItems.
	items := []*elasticsearch.BatchItem{nil, {Action: nil, Bytes: []byte("x")}, {IsSkipped: true, Action: &document.ESActionDocument{}}}
	if len(getActions(items)) != 0 || len(getBytes(items)) != 0 {
		t.Fatal("expected nil/skipped items filtered out")
	}
}
