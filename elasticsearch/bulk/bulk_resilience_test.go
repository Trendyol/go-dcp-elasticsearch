package bulk

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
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
	act := document.ESActionDocument{
		ID:        []byte("id\\\"\n\r\x00"),
		Type:      document.Index,
		IndexName: "idx\"name\n",
		Routing:   &routing,
		Source:    pretty,
	}
	raw := appendActionJSON(nil, &act, []byte("t\"p\n"))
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
	malformedAct := document.ESActionDocument{
		ID:        []byte("k"),
		Type:      document.Index,
		IndexName: "idx",
		Source:    []byte("{bad\n{\"delete\":{}}"),
	}
	malformed := appendActionJSON(nil, &malformedAct, nil)
	if bytes.Count(malformed, []byte("\n")) != 2 {
		t.Fatalf("expected malformed body to stay on 1 NDJSON line, got:\n%s", malformed)
	}

	// Unknown action type panics explicitly instead of emitting truncated JSON.
	bogus := document.ESActionDocument{ID: []byte("k"), Type: document.EsAction("Bogus"), IndexName: "idx"}
	assertBulkPanics(t, func() {
		_ = appendActionJSON(nil, &bogus, nil)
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
		{"duplicate_errors_false", `{"errors":true,"items":[{"index":{"status":500,"error":{"type":"x"}}}],"errors":false}`, 1},
		{"duplicate_items", `{"items":[{"index":{"status":201}}],"errors":true,"items":[{"index":{"status":500,"error":{"type":"x"}}}]}`, 1},
		{"non_object_item", `{"errors":true,"items":[null,{"index":{"status":500,"error":{"type":"x"}}}]}`, 2},
	}
	for _, tc := range badPayloads {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseBulkItemErrorsBytesWithCount([]byte(tc.body), tc.expected); err == nil {
				t.Fatalf("expected parse error for %s (%s)", tc.name, tc.body)
			}
		})
	}

	// HTTP status >= 400 without "error" object must still be reported (except delete 404).
	items, err := parseBulkItemErrorsBytesWithCount([]byte(`{"errors":true,"items":[{"delete":{"_id":"d","status":404}},{"index":{"_id":"b","status":429}}]}`), 2)
	if err != nil || len(items) != 1 || items[0].position != 1 || items[0].status != 429 {
		t.Fatalf("expected only position 1 status 429 error, got items=%+v err=%v", items, err)
	}

	// An unknown sibling field next to a known operation is tolerated; duplicate "error": null
	// after an error object must not hide the item error (even when status is 201).
	items, err = parseBulkItemErrorsBytesWithCount([]byte(`{"errors":true,"items":[{"":{},"index":{"_id":"1","status":500,"error":{"type":"x"},"error":null}}]}`), 1)
	if err != nil || len(items) != 1 || items[0].status != 500 {
		t.Fatalf("expected item error detected with duplicate null error, got items=%+v err=%v", items, err)
	}
	items, err = parseBulkItemErrorsBytesWithCount([]byte(`{"errors":true,"items":[{"index":{"_id":"1","status":201,"error":{"type":"x"},"error":null}}]}`), 1)
	if err != nil || len(items) != 1 || items[0].status != 201 || items[0].errType != "" {
		t.Fatalf("expected status 201 with non-null error before null to stay failed, got items=%+v err=%v", items, err)
	}

	// Item without a known bulk operation is rejected as malformed.
	if _, err := parseBulkItemErrorsBytesWithCount([]byte(`{"errors":true,"items":[{"":{"_id":"1","status":500,"error":{"type":"x"}}}]}`), 1); err == nil {
		t.Fatal("expected malformed-response error for item without a known bulk operation")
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
		fasthttp.ErrTimeout,
		context.DeadlineExceeded,
		&url.Error{Op: "Post", URL: "http://es", Err: io.ErrUnexpectedEOF},
	} {
		if !isRetryableTransportErr(err) {
			t.Fatalf("expected %v to be retryable", err)
		}
	}
	for _, err := range []error{
		context.Canceled,
		&url.Error{Op: "Post", URL: "http://es", Err: context.Canceled},
		&url.Error{Op: "Post", URL: "http://es", Err: x509.UnknownAuthorityError{}},
	} {
		if isRetryableTransportErr(err) {
			t.Fatalf("expected %v NOT to be retryable", err)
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
	var retryAcked, retryCommitted atomic.Int32
	recHandler := &recordingHandler{}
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
		func() { retryCommitted.Add(1) },
		map[string]*client.Client{"": esClientWithTransport(t, st503)},
		recHandler,
	)
	if err != nil {
		t.Fatal(err)
	}
	bRetry.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("k"), []byte(`{}`), nil)}
	}, func() { retryAcked.Add(1) }, func() { retryCommitted.Add(1) })
	time.Sleep(30 * time.Millisecond)
	start := time.Now()
	bRetry.Close()
	if time.Since(start) > 2*time.Second {
		t.Fatalf("Close() did not cancel retry backoff sleep promptly: %v", time.Since(start))
	}
	if retryAcked.Load() != 0 || retryCommitted.Load() != 0 {
		t.Fatalf("canceled batch must NOT be acked or committed (ack=%d commit=%d)", retryAcked.Load(), retryCommitted.Load())
	}
	if len(recHandler.errored) != 0 {
		t.Fatalf("canceled batch must NOT invoke OnError(context.Canceled), got %+v", recHandler.errored)
	}
}

func TestBulk_CloseBoundsHungSyncFlushAndCommitPanicUnlocksAndPositionalErrors(t *testing.T) {
	// Bulk.Close() arms drainTimer BEFORE flushLock.Lock() when a sync flush hangs.
	inFlight := make(chan struct{})
	stHang := &stubTransport{responder: func(_ int) (*http.Response, error) {
		select {
		case <-inFlight:
		default:
			close(inFlight)
		}
		time.Sleep(5 * time.Second)
		return nil, context.Canceled
	}}
	bHang, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         1,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stHang)},
		&recordingHandler{},
	)
	if err != nil {
		t.Fatal(err)
	}
	bHang.shutdownDrainTimeout = 50 * time.Millisecond
	var hangAcked atomic.Int32
	go bHang.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("h"), []byte(`{}`), nil)}
	}, func() { hangAcked.Add(1) }, nil)
	<-inFlight
	closeStart := time.Now()
	doneClose := make(chan struct{})
	go func() {
		defer close(doneClose)
		bHang.Close()
	}()
	// Wait until reqCtx canceled by drainTimer (stubTransport doesn't select on ctx, check reqCtx directly).
	deadline := time.After(time.Second)
	for bHang.requestContext().Err() == nil {
		select {
		case <-deadline:
			t.Fatalf("Bulk.Close() did not arm drainTimer before flushLock.Lock() (%v)", time.Since(closeStart))
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}

	// commitAfterAck panic must release commitMu via defer (no deadlock on FlushPendingCommit).
	commitCfg := &config.Config{Elasticsearch: config.Elasticsearch{
		BatchSizeLimit:         10,
		BatchByteSizeLimit:     "10mb",
		BatchTickerDuration:    time.Hour,
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": "idx"},
	}}
	commitCfg.Dcp.Checkpoint.Type = "manual"
	bCommit, err := NewBulk(
		commitCfg,
		func() {},
		map[string]*client.Client{"": esClientWithTransport(t, &stubTransport{})},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bCommit.Close()
	assertBulkPanics(t, func() {
		bCommit.commitAfterAck(func() { panic("commit boom") })
	})
	bCommit.hasUncommittedAcks.Store(true)
	bCommit.FlushPendingCommit()

	// Duplicate action keys are finalized strictly by position (item 0 succeeds, item 1 fails).
	recPos := &recordingHandler{}
	bPos := &Bulk{
		metric: &Metric{
			IndexingSuccessActionCounter: map[string]int64{},
			IndexingErrorActionCounter:   map[string]int64{},
		},
		sinkResponseHandler: recPos,
	}
	a0 := document.NewIndexActionWithIndexName("idx", []byte("same"), []byte(`{"v":0}`), nil)
	a1 := document.NewIndexActionWithIndexName("idx", []byte("same"), []byte(`{"v":1}`), nil)
	bPos.finalizeProcess([]*document.ESActionDocument{&a0, &a1}, map[int]string{1: "bad doc 1"}, nil)
	if len(recPos.success) != 1 || len(recPos.errored) != 1 {
		t.Fatalf("expected 1 success + 1 error for duplicate keys, got success=%d err=%d", len(recPos.success), len(recPos.errored))
	}

	// Oversized first unique error in formatAggregatedErrors includes a truncated prefix (not 0 bytes).
	hugeMsg := strings.Repeat("E", maxAggregatedErrorBytes+1000)
	agg := formatAggregatedErrors("hdr:\n", []*document.ESActionDocument{&a0}, map[int]string{0: hugeMsg})
	if !strings.Contains(agg.Error(), "EEEE") || !strings.Contains(agg.Error(), "...(truncated)") {
		t.Fatalf("expected truncated prefix for oversized first error, got %q", agg.Error())
	}

	// No quadratic nested retry multiplication when client-level retries are enabled.
	var eofCalls atomic.Int32
	cRetry, err := client.NewClient(client.Config{
		Addresses:  []string{"http://es:9200"},
		MaxRetries: 3, // maxAttempts = 4
		Transport: &stubTransport{responder: func(_ int) (*http.Response, error) {
			eofCalls.Add(1)
			return nil, io.ErrUnexpectedEOF
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cRetry.Close()
	item := &elasticsearch.BatchItem{Action: &a0, Bytes: []byte("{}\n{}\n")}
	_ = bPos.requestFunc(config.VersionConflictPolicyStrict, []*elasticsearch.BatchItem{item}, cRetry, 3)()
	if eofCalls.Load() != 4 {
		t.Fatalf("expected 4 total attempts (no quadratic retry), got %d", eofCalls.Load())
	}
}

func TestBulk_AddActionsByteChunkingAndEmptyPendingAcksAndFullDetach(t *testing.T) {
	var calls atomic.Int32
	stOK := &stubTransport{responder: func(_ int) (*http.Response, error) {
		calls.Add(1)
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}
	b, err := NewBulk(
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
	var ackCount atomic.Int32
	b.AddActions(&models.ListenerContext{Ack: func() { ackCount.Add(1) }}, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("a1"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
		document.NewIndexAction([]byte("a2"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
		document.NewIndexAction([]byte("a3"), []byte(`{"pad":"012345678901234567890123456789"}`), nil),
	}, "_default", true)
	b.flushMessages()
	if calls.Load() < 3 || ackCount.Load() != 1 {
		t.Fatalf("expected AddActions chunked into >=3 calls and 1 ack, got calls=%d acks=%d", calls.Load(), ackCount.Load())
	}

	// Empty AddActions ack is flushed on Close() even when len(batch) == 0.
	b.AddActions(&models.ListenerContext{Ack: func() { ackCount.Add(1) }}, time.Now(), nil, "_default", true)
	b.Close()
	if ackCount.Load() != 2 {
		t.Fatalf("expected empty tail ack drained on Close(), got %d", ackCount.Load())
	}

	// OnBeforeBulk retained BatchItems, *BatchItem, Action, and Bytes stay intact across batch reset.
	var retained []*elasticsearch.BatchItem
	bh := &bulkRetainingHandler{onBefore: func(items []*elasticsearch.BatchItem) {
		if retained == nil {
			retained = items
		}
	}}
	bDet, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stOK)},
		bh,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bDet.Close()
	bDet.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("first"), []byte(`{"n":1}`), nil)}
	}, nil, nil)
	snapBytes := string(retained[0].Bytes)
	bDet.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("second"), []byte(`{"n":2}`), nil)}
	}, nil, nil)
	if retained[0] == nil || retained[0].Action == nil || string(retained[0].Action.ID) != "first" || string(retained[0].Bytes) != snapBytes {
		t.Fatalf("retained BatchItem corrupted after reset: %+v", retained[0])
	}

	// Invalid DocUpdate JSON is rejected per-item without poisoning healthy sibling items in the same batch.
	stCap := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusOK, `{"errors":false,"items":[{"update":{"_id":"good","status":200}}]}`), nil
	}}
	recUpd := &recordingHandler{}
	bUpd, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stCap)},
		recUpd,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bUpd.Close()
	badUpd := document.NewDocUpdateAction([]byte("bad"), []byte(`1,"role":"admin"`), nil, "details")
	goodUpd := document.NewDocUpdateAction([]byte("good"), []byte(`{"ok":true}`), nil, "details")
	bUpd.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{badUpd, goodUpd}
	}, nil, nil)
	if len(recUpd.errored) != 1 || recUpd.errored[0] != "bad" || len(recUpd.success) != 1 || recUpd.success[0] != "good" {
		t.Fatalf("expected bad isolated and good succeeded, got err=%v ok=%v", recUpd.errored, recUpd.success)
	}

	// Mid-flight shutdown cancellation inside sync OnError does not escape as unrecovered panic.
	onErrEntered := make(chan struct{})
	cancelHandler := &callbackHandler{
		onError: func(ctx *elasticsearch.SinkResponseHandlerContext) {
			close(onErrEntered)
			<-ctx.Context.Done()
			panic(ctx.Context.Err())
		},
	}
	st400 := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusBadRequest, `{"error":"bad"}`), nil
	}}
	bMid, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, st400)},
		cancelHandler,
	)
	if err != nil {
		t.Fatal(err)
	}
	var midPanic any
	var midAcked atomic.Int32
	midDone := make(chan struct{})
	go func() {
		defer close(midDone)
		defer func() { midPanic = recover() }()
		bMid.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("m1"), []byte(`{}`), nil)}
		}, func() { midAcked.Add(1) }, nil)
	}()
	<-onErrEntered
	bMid.SetStopping(true)
	bMid.Cancel()
	<-midDone
	bMid.Close()
	if midPanic != nil || midAcked.Load() != 0 {
		t.Fatalf("mid-flight sync cancel leaked panic=%v or ack=%d", midPanic, midAcked.Load())
	}

	// syncFatal (concurrentRequest == 1) is visible via DrainErr, Drain, and non-stopping ProcessBatch.
	bSF, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, st400)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	bSF.SetStopping(true)
	bSF.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("sf1"), []byte(`{}`), nil)}
	}, nil, nil)
	if bSF.DrainErr() == nil {
		t.Fatal("expected DrainErr() to report latched syncFatal")
	}
	bSF.SetStopping(false)
	assertBulkPanics(t, func() {
		bSF.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", nil
		}, nil, nil)
	})
	bSF.Close()

	// flushMessagesForClose(true) drops buffered batch & pendingAcks without invoking OnBeforeBulk or acks.
	var beforeCalled, ackCalled atomic.Int32
	bDrop, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         100,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, stOK)},
		&bulkRetainingHandler{onBefore: func(_ []*elasticsearch.BatchItem) { beforeCalled.Add(1) }},
	)
	if err != nil {
		t.Fatal(err)
	}
	bDrop.AddActions(&models.ListenerContext{Ack: func() { ackCalled.Add(1) }}, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("drop1"), []byte(`{}`), nil),
	}, "_default", true)
	bDrop.recordSyncFatal("prior-fatal")
	bDrop.Close()
	if beforeCalled.Load() != 0 || ackCalled.Load() != 0 {
		t.Fatalf("expected Close() after fatal error to drop buffered batch/acks, got before=%d ack=%d", beforeCalled.Load(), ackCalled.Load())
	}

	// executeSlotSafe classifies shutdown context.Canceled panic as canceled=true (not fatalErr).
	bSlot, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, st400)},
		&callbackHandler{onError: func(_ *elasticsearch.SinkResponseHandlerContext) { panic(context.Canceled) }},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bSlot.Close()
	bSlot.closing.Store(true)
	slot := newBatchSlot(1)
	bSlot.appendSingleActionToSlot(slot, document.NewIndexActionWithIndexName("idx", []byte("c"), []byte(`{}`), nil), []byte("{}\n{}\n"))
	pVal, wasCanceled := bSlot.executeSlotSafe(slot)
	if pVal != nil || !wasCanceled {
		t.Fatalf("expected canceled=true, panicVal=nil on shutdown context.Canceled panic; got pVal=%v canceled=%t", pVal, wasCanceled)
	}
}

func TestBulk_NonShutdownContextCanceledTreatedAsFailureAndMultiClusterPanicPriority(t *testing.T) {
	stCanceled := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return nil, context.Canceled
	}}
	mkCfg := func(concurrent int) *config.Config {
		return &config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      concurrent,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}}
	}
	mapOne := func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("k1"), []byte(`{}`), nil),
		}
	}

	// Sync mode without handler: bare context.Canceled while running must panic immediately.
	bSyncNoH, err := NewBulk(mkCfg(1), nil, map[string]*client.Client{"": esClientWithTransport(t, stCanceled)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bSyncNoH.Close()
	assertBulkPanics(t, func() { bSyncNoH.ProcessBatch(1, mapOne, nil, nil) })

	// Pipelined mode without handler: bare context.Canceled while running must latch fatalErr and panic on Drain().
	bPipeNoH, err := NewBulk(mkCfg(2), nil, map[string]*client.Client{"": esClientWithTransport(t, stCanceled)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bPipeNoH.Close()
	bPipeNoH.ProcessBatch(1, mapOne, nil, nil)
	assertBulkPanics(t, bPipeNoH.Drain)
	if bPipeNoH.pipeline.wasCanceled() {
		t.Fatal("non-shutdown context.Canceled must not latch pipeline.canceled")
	}

	// With SinkResponseHandler (sync & pipelined): invokes OnError, OnAfterBulk, and Ack() without stalling.
	for _, conc := range []int{1, 2} {
		var afterCalled, ackCalled atomic.Int32
		rec := &afterTrackingHandler{onAfter: func() { afterCalled.Add(1) }}
		bWithH, bErr := NewBulk(mkCfg(conc), nil, map[string]*client.Client{"": esClientWithTransport(t, stCanceled)}, rec)
		if bErr != nil {
			t.Fatal(bErr)
		}
		bWithH.ProcessBatch(1, mapOne, func() { ackCalled.Add(1) }, nil)
		bWithH.Drain()
		if len(rec.errored) != 1 || afterCalled.Load() != 1 || ackCalled.Load() != 1 {
			bWithH.Close()
			t.Fatalf(
				"conc=%d: expected OnError=1 OnAfterBulk=1 Ack=1, got err=%d after=%d ack=%d",
				conc, len(rec.errored), afterCalled.Load(), ackCalled.Load(),
			)
		}
		bWithH.Close()
	}

	// MarkShuttingDown latches stopping and forceCommit monotonically against SetStopping(false)/SetForceCommit(false).
	bShut, err := NewBulk(mkCfg(1), nil, map[string]*client.Client{"": esClientWithTransport(t, stCanceled)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bShut.Close()
	bShut.MarkShuttingDown()
	bShut.SetStopping(false)
	bShut.SetForceCommit(false)
	if !bShut.IsShuttingDown() || !bShut.IsStopping() || !bShut.isForceCommit() {
		t.Fatal("MarkShuttingDown must remain latched across SetStopping(false) and SetForceCommit(false)")
	}

	// Sync-mode shutdown cancellation latches syncCanceled so subsequent batches do not ack past it.
	bSyncCancel, err := NewBulk(mkCfg(1), nil, map[string]*client.Client{"": esClientWithTransport(t, stCanceled)}, &recordingHandler{})
	if err != nil {
		t.Fatal(err)
	}
	defer bSyncCancel.Close()
	bSyncCancel.SetStopping(true)
	var ack1, ack2 atomic.Int32
	bSyncCancel.ProcessBatch(1, mapOne, func() { ack1.Add(1) }, nil)
	bSyncCancel.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", nil
	}, func() { ack2.Add(1) }, nil)
	if ack1.Load() != 0 || ack2.Load() != 0 || !bSyncCancel.syncCanceled.Load() {
		t.Fatalf("expected syncCanceled latched and zero acks, got ack1=%d ack2=%d canceled=%t",
			ack1.Load(), ack2.Load(), bSyncCancel.syncCanceled.Load())
	}

	// During stopping (before Close/Cancel), a bare context.Canceled panic from OnError is recorded as syncFatal.
	st400 := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusBadRequest, `{"error":"bad"}`), nil
	}}
	bStopPanic, err := NewBulk(
		mkCfg(1),
		nil,
		map[string]*client.Client{"": esClientWithTransport(t, st400)},
		&callbackHandler{onError: func(_ *elasticsearch.SinkResponseHandlerContext) { panic(context.Canceled) }},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bStopPanic.Close()
	bStopPanic.SetStopping(true)
	bStopPanic.ProcessBatch(1, mapOne, nil, nil)
	if bStopPanic.DrainErr() == nil {
		t.Fatal("expected bare context.Canceled panic before reqCtx cancel to record syncFatal")
	}

	// bulkRequestMultiCluster prefers a real fatal panic over a shutdown context.Canceled panic.
	cancelPanicked := make(chan struct{})
	realErr := errors.New("cluster-b-fatal")
	mcHandler := &callbackHandler{onError: func(ctx *elasticsearch.SinkResponseHandlerContext) {
		if ctx.Action.ClusterKey == "" {
			close(cancelPanicked)
			panic(context.Canceled)
		}
		<-cancelPanicked
		time.Sleep(10 * time.Millisecond)
		panic(realErr)
	}}
	mcCfg := &config.Config{Elasticsearch: config.Elasticsearch{
		BatchSizeLimit:         10,
		BatchByteSizeLimit:     "10mb",
		BatchTickerDuration:    time.Hour,
		ConcurrentRequest:      1,
		MaxRetries:             1,
		CollectionIndexMapping: map[string]string{"_default": "idx"},
		Clusters: map[string]config.Elasticsearch{
			"secondary": {Urls: []string{"http://es2:9200"}},
		},
	}}
	bMC, err := NewBulk(mcCfg, nil, map[string]*client.Client{
		"":          esClientWithTransport(t, st400),
		"secondary": esClientWithTransport(t, st400),
	}, mcHandler)
	if err != nil {
		t.Fatal(err)
	}
	defer bMC.Close()
	bMC.closing.Store(true)
	a1 := document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{}`), nil)
	a2 := document.NewIndexActionWithIndexName("idx", []byte("2"), []byte(`{}`), nil)
	a2.ClusterKey = "secondary"
	var mcPanic any
	func() {
		defer func() { mcPanic = recover() }()
		_ = bMC.bulkRequestMultiCluster([]*elasticsearch.BatchItem{
			{Action: &a1, Bytes: []byte("{}\n{}\n")},
			{Action: &a2, Bytes: []byte("{}\n{}\n")},
		})
	}()
	if mcErr, ok := mcPanic.(error); !ok || !errors.Is(mcErr, realErr) {
		t.Fatalf("expected non-cancellation panic %v to win over shutdown cancel panic, got %v", realErr, mcPanic)
	}
}

func TestBulk_MultiClusterErrorPriorityAndAddActionsSyncCanceledGate(t *testing.T) {
	// Nil Bulk SetForceCommit is a safe no-op.
	var nilBulk *Bulk
	nilBulk.SetForceCommit(true)

	// Multi-cluster with SinkResponseHandler: if cluster B returns HTTP 400 first and
	// cluster A returns errShutdownCanceled second, bulkRequestMultiCluster must return
	// errShutdownCanceled so OnAfterBulk, Ack, and Commit are all skipped.
	bDone := make(chan struct{})
	stClusterB := &stubTransport{responder: func(_ int) (*http.Response, error) {
		defer close(bDone)
		return jsonResp(http.StatusBadRequest, `{"error":"bad-b"}`), nil
	}}
	stClusterA := &stubTransport{responder: func(_ int) (*http.Response, error) {
		<-bDone
		time.Sleep(10 * time.Millisecond)
		return nil, context.Canceled
	}}
	mcCfg := func() *config.Config {
		return &config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			Clusters: map[string]config.Elasticsearch{
				"secondary": {
					Urls:                   []string{"http://es2:9200"},
					CollectionIndexMapping: map[string]string{"_default": "idx"},
				},
			},
		}}
	}
	var afterCalled, ackCalled, commitCalled atomic.Int32
	rec := &afterTrackingHandler{onAfter: func() { afterCalled.Add(1) }}
	bMCH, err := NewBulk(mcCfg(), func() { commitCalled.Add(1) }, map[string]*client.Client{
		"":          esClientWithTransport(t, stClusterA),
		"secondary": esClientWithTransport(t, stClusterB),
	}, rec)
	if err != nil {
		t.Fatal(err)
	}
	defer bMCH.Close()
	bMCH.SetStopping(true)
	bMCH.ProcessBatch(2, func(i int) (time.Time, string, []document.ESActionDocument) {
		if i == 0 {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("a1"), []byte(`{}`), nil),
			}
		}
		a := document.NewIndexAction([]byte("b1"), []byte(`{}`), nil)
		a.ClusterKey = "secondary"
		return time.Now(), "_default", []document.ESActionDocument{a}
	}, func() { ackCalled.Add(1) }, func() { commitCalled.Add(1) })
	if afterCalled.Load() != 0 || ackCalled.Load() != 0 || commitCalled.Load() != 0 || !bMCH.syncCanceled.Load() {
		t.Fatalf(
			"expected canceled multi-cluster partition to skip after/ack/commit, got after=%d ack=%d commit=%d canceled=%t",
			afterCalled.Load(), ackCalled.Load(), commitCalled.Load(), bMCH.syncCanceled.Load(),
		)
	}

	// Multi-cluster without handler: if cluster A cancels first and cluster B returns HTTP 400
	// second, the non-cancellation error must be preserved (not masked by errShutdownCanceled).
	aDone := make(chan struct{})
	stCancelFirst := &stubTransport{responder: func(_ int) (*http.Response, error) {
		defer close(aDone)
		return nil, context.Canceled
	}}
	st400Second := &stubTransport{responder: func(_ int) (*http.Response, error) {
		<-aDone
		time.Sleep(10 * time.Millisecond)
		return jsonResp(http.StatusBadRequest, `{"error":"real-err"}`), nil
	}}
	bMCNoH, err := NewBulk(mcCfg(), nil, map[string]*client.Client{
		"":          esClientWithTransport(t, stCancelFirst),
		"secondary": esClientWithTransport(t, st400Second),
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bMCNoH.Close()
	bMCNoH.SetStopping(true)
	bMCNoH.ProcessBatch(2, func(i int) (time.Time, string, []document.ESActionDocument) {
		if i == 0 {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("a2"), []byte(`{}`), nil),
			}
		}
		a := document.NewIndexAction([]byte("b2"), []byte(`{}`), nil)
		a.ClusterKey = "secondary"
		return time.Now(), "_default", []document.ESActionDocument{a}
	}, nil, nil)
	if bMCNoH.DrainErr() == nil {
		t.Fatal("expected non-cancellation error from cluster B latched even when cluster A canceled first")
	}

	// Direct AddActions / flushMessages must NOT ack or commit subsequent calls after syncCanceled.
	var callNum atomic.Int32
	stCancelThenOK := &stubTransport{responder: func(_ int) (*http.Response, error) {
		if callNum.Add(1) == 1 {
			return nil, context.Canceled
		}
		return jsonResp(http.StatusOK, `{"errors":false,"items":[{"index":{"_id":"2","status":201}}]}`), nil
	}}
	var aaAck1, aaAck2, aaCommit atomic.Int32
	bAA, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         1,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		}},
		func() { aaCommit.Add(1) },
		map[string]*client.Client{"": esClientWithTransport(t, stCancelThenOK)},
		&recordingHandler{},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bAA.Close()
	bAA.SetStopping(true)
	bAA.AddActions(&models.ListenerContext{Ack: func() { aaAck1.Add(1) }}, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("1"), []byte(`{}`), nil),
	}, "_default", true)
	bAA.AddActions(&models.ListenerContext{Ack: func() { aaAck2.Add(1) }}, time.Now(), nil, "_default", true)
	bAA.flushMessages()
	if aaAck1.Load() != 0 || aaAck2.Load() != 0 || aaCommit.Load() != 0 {
		t.Fatalf("AddActions/flushMessages acked past syncCanceled: ack1=%d ack2=%d commit=%d",
			aaAck1.Load(), aaAck2.Load(), aaCommit.Load())
	}
}

type afterTrackingHandler struct {
	recordingHandler
	onAfter func()
}

func (h *afterTrackingHandler) OnAfterBulk(_ *elasticsearch.SinkResponseHandlerBulkContext) {
	if h.onAfter != nil {
		h.onAfter()
	}
}

type callbackHandler struct {
	recordingHandler
	onError func(*elasticsearch.SinkResponseHandlerContext)
}

func (h *callbackHandler) OnError(ctx *elasticsearch.SinkResponseHandlerContext) {
	if h.onError != nil {
		h.onError(ctx)
	}
}

type bulkRetainingHandler struct {
	recordingHandler
	onBefore func([]*elasticsearch.BatchItem)
}

func (h *bulkRetainingHandler) OnBeforeBulk(ctx *elasticsearch.SinkResponseHandlerBulkContext) {
	if h.onBefore != nil {
		h.onBefore(ctx.BatchItems)
	}
}

func FuzzParseBulkItemErrors(f *testing.F) {
	for _, seed := range []string{
		`{"errors":false,"items":[]}`,
		`{"errors":true,"items":[{"index":{"_id":"1","_index":"idx","status":400,"error":{"type":"bad"}}}]}`,
		`{"items":[{"delete":{"_id":"1","status":404}}],"errors":false}`,
		`{"errors":true,"items":[{"":{},"index":{"status":429}}]}`,
		`{}`,
	} {
		f.Add([]byte(seed), -1)
		f.Add([]byte(seed), 1)
	}
	f.Fuzz(func(_ *testing.T, data []byte, expected int) {
		_, _ = parseBulkItemErrorsBytesWithCount(data, expected)
	})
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

func TestRetainingHandler_SmallFlushDetachSizingAndAlternatingBatches(t *testing.T) {
	st := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}

	var mu sync.Mutex
	var retained [][]*elasticsearch.BatchItem
	handler := &recordingSinkHandler{
		onBefore: func(ctx *elasticsearch.SinkResponseHandlerBulkContext) {
			mu.Lock()
			retained = append(retained, ctx.BatchItems)
			mu.Unlock()
		},
	}

	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         1000,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		},
	}
	cfg.ApplyDefaults()

	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, st)}, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// 500 sequential 1-item hot-key ordered flushes with BatchSizeLimit=1000.
	// Without cap=n detach sizing, 500 resets would allocate ~100 MB of 1000-cap backing arrays.
	hotBatch := make([]document.ESActionDocument, 500)
	for i := range hotBatch {
		hotBatch[i] = document.NewIndexActionWithIndexName("idx", []byte("hot-key"), []byte(fmt.Sprintf(`{"seq":%d}`, i)), nil).
			WithExternalVersion(int64(i + 1))
	}

	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", hotBatch
	}, func() {}, nil)

	// Verify all three sync detached backing arrays shrank via detachedSliceCap
	// (including 144-byte ESActionDocument backing slice b.batchActions).
	b.flushLock.Lock()
	syncBatchCap, syncItemsCap, syncActionsCap := cap(b.batch), cap(b.batchItems), cap(b.batchActions)
	b.flushLock.Unlock()
	if syncBatchCap > 4 || syncItemsCap > 4 || syncActionsCap > 4 {
		t.Fatalf("sync detached reset failed to shrink all backing arrays: batch=%d batchItems=%d batchActions=%d",
			syncBatchCap, syncItemsCap, syncActionsCap)
	}

	// Verify pipelined batchSlot.reset(1000, true) applies the same cap shrink across all three slices.
	slot := newBatchSlot(1000)
	b.appendActionsToSlot(slot, time.Now(), hotBatch[:1], "_default")
	slot.reset(1000, true)
	if cap(slot.batch) > 4 || cap(slot.batchItems) > 4 || cap(slot.actions) > 4 {
		t.Fatalf("slot detached reset failed to shrink all backing arrays: batch=%d batchItems=%d actions=%d",
			cap(slot.batch), cap(slot.batchItems), cap(slot.actions))
	}

	mu.Lock()
	gotRetained := append([][]*elasticsearch.BatchItem(nil), retained...)
	mu.Unlock()
	if len(gotRetained) != 500 {
		t.Fatalf("expected 500 retained 1-item batches, got %d", len(gotRetained))
	}
	for i, batch := range gotRetained {
		if len(batch) != 1 {
			t.Fatalf("batch %d len=%d, want 1", i, len(batch))
		}
		// Batch 0 uses NewBulk's initial preallocation (cap=batchSizeLimit); every
		// subsequent 1-item detached reset shrinks capacity via detachedSliceCap.
		if i > 0 && cap(batch) > 4 {
			t.Fatalf("batch %d retained slice cap=%d, want detached small cap (<= 4)", i, cap(batch))
		}
		v, ok := batch[0].Action.ExternalVersion()
		if !ok || v != int64(i+1) {
			t.Fatalf("retained batch %d corrupted: ExternalVersion=(%d,%v), want %d", i, v, ok, i+1)
		}
	}

	// Alternating 1-item and 1000-item batches verify slice regrowth and pointer fixups remain valid.
	fullBatch := make([]document.ESActionDocument, 1000)
	for i := range fullBatch {
		fullBatch[i] = document.NewIndexActionWithIndexName("idx", []byte(fmt.Sprintf("k-%d", i)), []byte(`{"ok":true}`), nil)
	}
	for round := range 3 {
		single := document.NewIndexActionWithIndexName("idx", []byte(fmt.Sprintf("single-%d", round)), []byte(`{"s":1}`), nil)
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{single}
		}, func() {}, nil)
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", fullBatch
		}, func() {}, nil)
	}

	mu.Lock()
	lastFull := retained[len(retained)-1]
	mu.Unlock()
	if len(lastFull) != 1000 || string(lastFull[0].Action.ID) != "k-0" || string(lastFull[999].Action.ID) != "k-999" {
		t.Fatalf("unexpected retained 1000-item batch after alternating sizes: len=%d", len(lastFull))
	}
}
