package bulk

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/models"
)

func assertBulkPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}

func TestNewBulk_RequiresDefaultClient(t *testing.T) {
	if _, err := NewBulk(&config.Config{}, nil, nil, nil); err == nil {
		t.Fatal("expected error when esClients is nil")
	}
	if _, err := NewBulk(&config.Config{}, nil, map[string]*client.Client{"other": {}}, nil); err == nil {
		t.Fatal("expected error when default cluster client missing")
	}
}

func TestBulk_AddActionsRebalanceDedupAndStartBulk(t *testing.T) {
	var commits atomic.Int32
	st := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	cfg := &config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration:    10 * time.Millisecond,
		BatchSizeLimit:         2,
		BatchByteSizeLimit:     "10mb",
		ConcurrentRequest:      1,
		MaxRetries:             1,
		CollectionIndexMapping: map[string]string{"_default": "idx"},
	}}
	cfg.Dcp.Checkpoint.Type = "manual"
	b, err := NewBulk(
		cfg,
		func() { commits.Add(1) },
		map[string]*client.Client{"": esClientWithTransport(t, st)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}

	var acks atomic.Int32
	ctx := &models.ListenerContext{Ack: func() { acks.Add(1) }}

	// Rebalancing drops AddActions calls and ignores flushMessages.
	b.PrepareStartRebalancing()
	b.AddActions(ctx, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("drop"), []byte(`{}`), nil),
	}, "_default", true)
	b.flushMessages()
	if acks.Load() != 0 || st.calls() != 0 {
		t.Fatalf("expected AddActions/flush ignored while rebalancing, got acks=%d calls=%d", acks.Load(), st.calls())
	}
	b.PrepareEndRebalancing()

	// Un-flushed AddActions records clamped ProcessLatencyMs and deduplicates in place.
	b.AddActions(ctx, time.Now().Add(-15*time.Millisecond), []document.ESActionDocument{
		document.NewIndexAction([]byte("k1"), []byte(`{"v":1}`), nil),
	}, "_default", true)
	b.AddActions(ctx, time.Time{}, []document.ESActionDocument{
		document.NewIndexAction([]byte("k1"), []byte(`{"v":2}`), nil),
	}, "_default", true)
	if st.calls() != 0 || acks.Load() != 0 {
		t.Fatalf("expected deduped batch to stay buffered with deferred acks=0, got calls=%d acks=%d", st.calls(), acks.Load())
	}
	if b.SnapshotMetrics().ProcessLatencyMs < 10 {
		t.Fatalf("expected un-flushed ProcessLatencyMs >= 10, got %d", b.SnapshotMetrics().ProcessLatencyMs)
	}

	// Second distinct key hits batchSizeLimit=2, flushes immediately, runs all 3 queued acks, and commits in manual mode.
	b.AddActions(ctx, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("k2"), []byte(`{"v":3}`), nil),
	}, "_default", true)
	if st.calls() != 1 || acks.Load() != 3 || commits.Load() != 1 {
		t.Fatalf("expected immediate flush on batchSizeLimit with 3 acks and 1 commit, got calls=%d acks=%d commits=%d",
			st.calls(), acks.Load(), commits.Load())
	}

	// StartBulk flushes buffered item via batchTicker and commits synchronously in manual mode.
	loopDone := make(chan struct{})
	go func() {
		defer close(loopDone)
		b.StartBulk()
	}()

	b.AddActions(ctx, time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("k3"), []byte(`{"v":4}`), nil),
	}, "_default", true)

	deadline := time.Now().Add(2 * time.Second)
	for st.calls() < 2 || commits.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for StartBulk tick: calls=%d commits=%d", st.calls(), commits.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}

	b.Close()
	select {
	case <-loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("StartBulk did not exit on Close")
	}
}

func TestBulk_CheckpointModesSyncFanOutAndValidationPanics(t *testing.T) {
	var autoCommits atomic.Int32
	st := &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(200, `{"errors":false}`), nil
	}}
	bAuto, err := NewBulk(
		&config.Config{Elasticsearch: config.Elasticsearch{
			BatchTickerDuration:    time.Hour,
			BatchSizeLimit:         2,
			BatchByteSizeLimit:     "10mb",
			ConcurrentRequest:      1,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			Clusters: map[string]config.Elasticsearch{
				"analytics": {CollectionIndexMapping: map[string]string{"events": "idx-events"}},
			},
		}},
		func() { autoCommits.Add(1) },
		map[string]*client.Client{
			"":          esClientWithTransport(t, st),
			"analytics": esClientWithTransport(t, st),
		},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bAuto.Close()

	// count == 0 is a no-op.
	bAuto.ProcessBatch(0, nil, func() { t.Fatal("must not ack count=0") }, nil)

	// Sync fan-out chunking (5 actions with BatchSizeLimit=2 -> 3 bulk requests).
	// Default checkpoint mode is auto (manualCommit == false): acks run, commits do not.
	var batchCommitCalls atomic.Int32
	var ackCalls atomic.Int32
	bAuto.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		out := make([]document.ESActionDocument, 5)
		for i := range out {
			out[i] = document.NewIndexAction([]byte(fmt.Sprintf("f%d", i)), []byte(`{}`), nil)
		}
		return time.Now(), "_default", out
	}, func() { ackCalls.Add(1) }, func() { batchCommitCalls.Add(1) })
	if st.calls() != 3 || ackCalls.Load() != 1 {
		t.Fatalf("expected 3 sync fan-out calls and 1 ack, got calls=%d acks=%d", st.calls(), ackCalls.Load())
	}
	// Even under forceCommit or explicit FlushPendingCommit/CheckAndCommit, auto mode never invokes commit callbacks.
	bAuto.SetForceCommit(true)
	bAuto.hasUncommittedAcks.Store(true)
	bAuto.FlushPendingCommit()
	bAuto.CheckAndCommit()
	bAuto.commitAfterAck(func() { batchCommitCalls.Add(1) })
	if autoCommits.Load() != 0 || batchCommitCalls.Load() != 0 {
		t.Fatalf("expected 0 commits in auto mode, got dcp=%d batch=%d", autoCommits.Load(), batchCommitCalls.Load())
	}

	// Named cluster collection mapping resolves cleanly.
	if got := bAuto.getIndexName("events", "", "analytics"); got != "idx-events" {
		t.Fatalf("getIndexName = %q, want idx-events", got)
	}

	// Missing collection mapping panics.
	assertBulkPanics(t, func() {
		_ = bAuto.getIndexName("unknown_col", "", "")
	})

	// Unknown cluster key panics in prepareActionLocked.
	assertBulkPanics(t, func() {
		_ = bAuto.prepareActionLocked(document.ESActionDocument{ClusterKey: "missing"}, time.Now(), "_default")
	})

	// Nil/empty FlushPendingCommit and CheckAndCommit are safe.
	var nilBulk *Bulk
	nilBulk.FlushPendingCommit()
	nilBulk.CheckAndCommit()
	(&Bulk{}).CheckAndCommit()
	(&Bulk{manualCommit: true}).CheckAndCommit()

	// Sync batch growth & oversized batchKeys shrink in resetBatchLocked.
	raw := &Bulk{
		batchSizeLimit: 1,
		esClients:      map[string]*client.Client{"": {}},
		config:         &config.Config{Elasticsearch: config.Elasticsearch{CollectionIndexMapping: map[string]string{"_default": "idx"}}},
	}
	raw.appendActionsLocked(time.Now(), []document.ESActionDocument{
		document.NewIndexAction([]byte("a"), []byte(`{}`), nil),
		document.NewIndexAction([]byte("b"), []byte(`{}`), nil),
		document.NewIndexAction([]byte("c"), []byte(`{}`), nil),
		document.NewIndexAction([]byte("d"), []byte(`{}`), nil),
		document.NewIndexAction([]byte("e"), []byte(`{}`), nil),
	}, "_default")
	raw.ndjsonArena = make([]byte, 8, maxRetainedArenaCap+1)
	raw.resetBatchLocked()
	if raw.ndjsonArena != nil || len(raw.batchKeys) != 0 || raw.batchSize != 0 {
		t.Fatal("expected oversized arena and keys reset")
	}

	// Explicit manual checkpoint mode (case-insensitive, trimmed) commits synchronously after every flushed batch
	// and flushes pending acks on FlushPendingCommit.
	var manualDcpCommits, manualBatchCommits atomic.Int32
	manualCfg := &config.Config{Elasticsearch: config.Elasticsearch{
		BatchTickerDuration:    time.Hour,
		BatchSizeLimit:         10,
		BatchByteSizeLimit:     "10mb",
		ConcurrentRequest:      1,
		MaxRetries:             1,
		CollectionIndexMapping: map[string]string{"_default": "idx"},
	}}
	manualCfg.Dcp.Checkpoint.Type = " MANUAL "
	bManual, err := NewBulk(
		manualCfg,
		func() { manualDcpCommits.Add(1) },
		map[string]*client.Client{"": esClientWithTransport(t, st)},
		nil,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer bManual.Close()
	if !bManual.manualCommit {
		t.Fatal("expected manualCommit=true for checkpoint.type=\" MANUAL \"")
	}
	bManual.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexAction([]byte("m1"), []byte(`{}`), nil),
		}
	}, func() {}, func() { manualBatchCommits.Add(1) })
	bManual.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", nil
	}, func() {}, nil)
	if manualBatchCommits.Load() != 1 || manualDcpCommits.Load() != 1 {
		t.Fatalf("expected 1 batch commit and 1 fallback dcp commit in manual mode, got batch=%d dcp=%d",
			manualBatchCommits.Load(), manualDcpCommits.Load())
	}
	bManual.hasUncommittedAcks.Store(true)
	bManual.FlushPendingCommit()
	if manualDcpCommits.Load() != 2 {
		t.Fatalf("expected FlushPendingCommit to commit pending acks in manual mode, got %d", manualDcpCommits.Load())
	}
}

func TestBulk_ParseEdgeCasesBackoffAndNilGuards(t *testing.T) {
	// "items" field appearing BEFORE "errors": true must still capture item errors.
	payload := []byte(`{"items":[{"index":{"_index":"idx","_id":"1","status":201}},` +
		`{"delete":{"_index":"idx","_id":"2","status":400,"error":{"type":"bad"}}}],"took":3,"errors":true}`)
	errs, err := parseBulkItemErrorsBytes(payload)
	if err != nil || len(errs) != 1 || errs[0].id != "2" || errs[0].position != 1 || errs[0].status != 400 {
		t.Fatalf("unexpected parsed errors: errs=%+v err=%v", errs, err)
	}

	// Unknown, missing, or multiple operations in a single item are malformed responses.
	for name, body := range map[string]string{
		"unknown_operation":   `{"errors":true,"items":[{"unknown":{"status":500,"error":{"type":"x"}}}]}`,
		"missing_operation":   `{"errors":true,"items":[{}]}`,
		"multiple_operations": `{"errors":true,"items":[{"index":{"status":409,"error":{"type":"version_conflict_engine_exception"}},"delete":{"status":500,"error":{"type":"internal_server_error"}}}]}`,
	} {
		if _, err := parseBulkItemErrorsBytesWithCount([]byte(body), 1); err == nil {
			t.Fatalf("expected malformed-response error for %s (%s)", name, body)
		}
	}

	// A single item with only a non-object unknown sibling has no known operation and stays malformed.
	metaOnly := `{"errors":true,"items":[{"meta":"not-an-obj"}]}`
	for _, expectedCount := range []int{-1, 1} {
		if _, err := parseBulkItemErrorsBytesWithCount([]byte(metaOnly), expectedCount); err == nil {
			t.Fatalf("expected malformed-response error for operation-less item with expectedCount=%d", expectedCount)
		}
	}

	// A failed known operation alongside an unknown sibling remains an item error
	// with conflict ignore disabled (errType cleared) rather than a malformed response.
	for name, tc := range map[string]struct {
		body   string
		status int
	}{
		"unknown_with_known": {
			body:   `{"errors":true,"items":[{"index":{"status":409,"error":{"type":"version_conflict_engine_exception"}},"unknown":{"status":500,"error":{"type":"internal_server_error"}}}]}`,
			status: 409,
		},
		"non_object_operation": {
			body:   `{"errors":true,"items":[{"index":{"status":500,"error":{"type":"x"}},"meta":"not-an-obj"}]}`,
			status: 500,
		},
	} {
		errs, err := parseBulkItemErrorsBytesWithCount([]byte(tc.body), 1)
		if err != nil || len(errs) != 1 || errs[0].errType != "" || errs[0].status != tc.status {
			t.Fatalf("unexpected %s parse: errs=%+v err=%v", name, errs, err)
		}
	}

	// Non-object element inside items array must fail explicitly rather than being skipped as success.
	if _, err := parseBulkItemErrorsBytes([]byte(`{"errors":true,"items":["skip-non-obj"]}`)); err == nil {
		t.Fatal("expected error for non-object element in items")
	}

	// Non-array items field fails explicitly instead of silently reporting success.
	if _, err := parseBulkItemErrorsBytes([]byte(`{"errors":true,"items":"bad"}`)); err == nil {
		t.Fatal("expected error for non-array items")
	}

	// Missing errors field fails explicitly.
	if _, err := parseBulkItemErrorsBytes([]byte(`{"status":"ok"}`)); err == nil {
		t.Fatal("expected error for missing errors field")
	}

	// errors=true with no item errors fails explicitly.
	if _, err := parseBulkItemErrorsBytes([]byte(`{"errors":true,"items":[]}`)); err == nil {
		t.Fatal("expected error for errors=true with empty items")
	}

	// Truncated JSON after errors=false fails explicitly.
	if _, err := parseBulkItemErrorsBytes([]byte(`{"errors":false,"items":[{`)); err == nil {
		t.Fatal("expected error for truncated bulk response after errors=false")
	}

	// Non-object root JSON fails.
	if _, err := parseBulkItemErrorsBytes([]byte(`[]`)); err == nil {
		t.Fatal("expected error for non-object root")
	}

	// Nil response handling.
	if _, _, err := hasResponseError(nil, nil, config.VersionConflictPolicyStrict); err == nil {
		t.Fatal("expected error for nil response in hasResponseError")
	}
	if _, err := parseBulkItemErrors(nil); err == nil {
		t.Fatal("expected error for nil response in parseBulkItemErrors")
	}

	// joinItemErrors fails all submitted actions when position is out of range.
	submitted := []*document.ESActionDocument{{ID: []byte("a"), IndexName: "idx", Type: document.Index}}
	ivd, _, err := joinItemErrors([]bulkItemError{{position: 99, id: "x", index: "idx", msg: "boom\n"}}, submitted, config.VersionConflictPolicyStrict)
	if err == nil || !strings.Contains(ivd[0], "out of range") {
		t.Fatalf("unexpected out-of-range joinItemErrors: ivd=%v err=%v", ivd, err)
	}

	// requestFunc with maxRetries=0 performs a single attempt instead of failing with "max retry cannot be 0".
	handler := &recordingHandler{}
	b := buildBulk(esClientWithTransport(t, &stubTransport{responder: func(_ int) (*http.Response, error) {
		return jsonResp(http.StatusOK, `{"errors":false}`), nil
	}}), handler)
	if err := b.requestFunc(config.VersionConflictPolicyStrict, []*elasticsearch.BatchItem{indexItem("z")}, b.esClients[""], 0)(); err != nil {
		t.Fatalf("expected single attempt when maxRetries == 0, got %v", err)
	}
	if len(handler.success) != 1 || b.metric.IndexingSuccessActionCounter["idx"] != 1 {
		t.Fatalf("expected item finalized as success on maxRetries=0, got success=%v counter=%d",
			handler.success, b.metric.IndexingSuccessActionCounter["idx"])
	}

	// backoffDuration boundary branches.
	if got := backoffDuration(0, 0, time.Second); got != 0 {
		t.Fatalf("expected 0 for zero initial backoff, got %v", got)
	}
	if got := backoffDuration(10, time.Second, 2*time.Second); got < 0 || got > 2*time.Second {
		t.Fatalf("expected backoff capped to [0, 2s], got %v", got)
	}

	// Nil guards & lazy map initialization.
	var nilBulk *Bulk
	if snap := nilBulk.SnapshotMetrics(); snap.BulkRequestSize != 0 || len(snap.Actions) != 0 {
		t.Fatalf("unexpected nil SnapshotMetrics: %+v", snap)
	}
	partial := &Bulk{metric: &Metric{}}
	partial.countSuccessLocked(nil)
	partial.countErrorLocked(nil)
	partial.countSuccessLocked(&document.ESActionDocument{Type: document.Index, IndexName: "i"})
	partial.countSuccessLocked(&document.ESActionDocument{Type: document.Delete, IndexName: "i"})
	partial.countErrorLocked(&document.ESActionDocument{Type: document.Index, IndexName: "i"})
	partial.countErrorLocked(&document.ESActionDocument{Type: document.Delete, IndexName: "i"})
	if partial.metric.IndexingSuccessActionCounter["i"] != 1 ||
		partial.metric.DeletionSuccessActionCounter["i"] != 1 ||
		partial.metric.IndexingErrorActionCounter["i"] != 1 ||
		partial.metric.DeletionErrorActionCounter["i"] != 1 {
		t.Fatalf("expected lazy map init counts=1, got %+v", partial.metric)
	}

	// Uninitialized named cluster counter is safely ignored.
	partial.recordBulkRequestOutcome("unknown", nil)
	// Nil item inside measureBatchItems is skipped without counting as action skipped.
	ss, sb, sk := measureBatchItems([]*elasticsearch.BatchItem{nil, {IsSkipped: true}, indexItem("1")})
	if ss != 1 || sb == 0 || sk != 1 {
		t.Fatalf("unexpected measureBatchItems: (%d, %d, %d)", ss, sb, sk)
	}
}
