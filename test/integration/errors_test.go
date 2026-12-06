package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

func TestElasticsearch_ErrorResponses(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	t.Run("401_unauthorized_wrong_password_panics_with_handler", func(t *testing.T) {
		testErr401WrongPassword(t, env, es)
	})
	t.Run("401_unauthorized_missing_credentials_panics", func(t *testing.T) {
		testErr401MissingCredentials(t, env, es)
	})
	t.Run("403_forbidden_readonly_user", func(t *testing.T) {
		testErr403ReadOnlyUser(t, env, es)
	})
	t.Run("400_strict_mapping_mixed_batch_and_rejection_log", func(t *testing.T) {
		testErr400StrictMappingAndRejectionLog(t, env, es)
	})
	t.Run("400_malformed_json_long_id_and_invalid_script", func(t *testing.T) {
		testErr400MalformedDocs(t, env, es)
	})
	t.Run("403_readonly_index_block_and_400_closed_index", func(t *testing.T) {
		testErrIndexBlocksAndClosed(t, env, es)
	})
	t.Run("selective_retry_503_and_429_against_real_es", func(t *testing.T) {
		testSelectiveRetryAgainstRealES(t, env, es)
	})
}

// TestHelper_CrashConnector executes a single connector crash scenario in an
// isolated subprocess because go-dcp's BatchConsumer invokes bulk flushes on a
// background goroutine whose intentional panic exits the process.
func TestHelper_CrashConnector(t *testing.T) {
	crashCase := os.Getenv("IT_CRASH_CASE")
	if crashCase == "" {
		return
	}
	env := loadTestEnv(t)
	idx := os.Getenv("IT_CRASH_INDEX")
	esCfg := config.Elasticsearch{
		Username:               os.Getenv("IT_CRASH_ES_USER"),
		Password:               os.Getenv("IT_CRASH_ES_PASS"),
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": idx},
	}
	cfg := baseLiveConfig(env, "grp-crash-"+crashCase, 0, esCfg)
	builder := dcpelasticsearch.NewConnectorBuilder(cfg)
	if os.Getenv("IT_CRASH_WITH_HANDLER") == "1" {
		builder = builder.SetSinkResponseHandler(newRecordingHandler())
	}
	conn, err := builder.Build()
	if err != nil {
		t.Fatalf("Build connector: %v", err)
	}
	defer conn.Close()
	conn.Start()
}

func runExpectPanicSubprocess(t *testing.T, caseName, index, esUser, esPass string, withHandler bool) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestHelper_CrashConnector$")
	handlerFlag := "0"
	if withHandler {
		handlerFlag = "1"
	}
	cmd.Env = append(os.Environ(),
		"IT_CRASH_CASE="+caseName,
		"IT_CRASH_INDEX="+index,
		"IT_CRASH_ES_USER="+esUser,
		"IT_CRASH_ES_PASS="+esPass,
		"IT_CRASH_WITH_HANDLER="+handlerFlag,
	)
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("subprocess %s timed out; output:\n%s", caseName, out)
	}
	if err == nil {
		t.Fatalf("expected subprocess %s to panic/exit non-zero, got exit 0; output:\n%s", caseName, out)
	}
	outStr := string(out)
	if !strings.Contains(outStr, "panic:") {
		t.Fatalf("expected panic output in subprocess %s (err=%v):\n%s", caseName, err, outStr)
	}
	return outStr
}

func testErr401WrongPassword(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const idx = "test-err-401-wrong"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "auth-1", []byte(`{"a":1}`), 0)

	out := runExpectPanicSubprocess(t, "401-wrong", idx, env.esUser, "definitely-wrong-password", true)
	if !strings.Contains(strings.ToLower(out), "unauthorized") {
		t.Fatalf("expected unauthorized panic, got:\n%s", out)
	}
	esRefresh(t, es, idx)
	if esCount(t, es, idx) != 0 {
		t.Fatal("401 must not index any doc")
	}
}

func testErr401MissingCredentials(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const idx = "test-err-401-missing"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "auth-2", []byte(`{"a":2}`), 0)

	out := runExpectPanicSubprocess(t, "401-missing", idx, "", "", false)
	if !strings.Contains(strings.ToLower(out), "unauthorized") {
		t.Fatalf("expected unauthorized panic, got:\n%s", out)
	}
}

func testErr403ReadOnlyUser(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const (
		idx    = "test-err-403-ro"
		role   = "cbes_it_readonly_role"
		roUser = "cbes_it_readonly_user"
		roPass = "readonlypass123!"
	)
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	esCreateReadOnlyUser(t, es, role, roUser, roPass, idx)

	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")
	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "ro-1", []byte(`{"a":1}`), 0)

	// With SinkResponseHandler: must report OnError and increment result="error" (never "success").
	port := pickFreePort(t)
	handler := newRecordingHandler()
	cfg := baseLiveConfig(env, "grp-403-handler", port, config.Elasticsearch{
		Username:               roUser,
		Password:               roPass,
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": idx},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetSinkResponseHandler(handler))
	waitFor(t, 30*time.Second, "403 error captured in handler", func() bool {
		requireNotPanicked(t, rc)
		_, errs := handler.counts()
		return errs == 1
	})
	succ, errs := handler.snapshot()
	if len(succ) != 0 || (!strings.Contains(errs["ro-1"], "security_exception") && !strings.Contains(errs["ro-1"], "403")) {
		t.Fatalf("expected 403 security_exception error and 0 successes, got succ=%v errs=%v", succ, errs)
	}
	m := scrapeMetrics(t, port)
	if v, ok := metricValue(
		m, "cbgo_elasticsearch_connector_action_total_current",
		`action_type="index"`, `index_name="test-err-403-ro"`, `result="error"`,
	); !ok || v < 1 {
		t.Fatalf("expected error action counter >= 1 on 403, got (%v, %v)", v, ok)
	}
	rc.stop(t)

	// Without SinkResponseHandler: must panic.
	cbFlushBucket(t, env, "checkpoint")
	out := runExpectPanicSubprocess(t, "403-ro", idx, roUser, roPass, false)
	if !strings.Contains(out, "403") && !strings.Contains(out, "security_exception") {
		t.Fatalf("expected 403 panic without handler, got:\n%s", out)
	}
}

func testErr400StrictMappingAndRejectionLog(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const (
		idx       = "test-err-mapping"
		rejectIdx = "test-cbes-rejects"
	)
	mapping := `{
		"settings":{"number_of_shards":1,"number_of_replicas":0},
		"mappings":{
			"dynamic":"strict",
			"properties":{
				"amount":{"type":"integer"},
				"created_at":{"type":"date"}
			}
		}
	}`
	esCreateIndex(t, es, idx, mapping)
	esDeleteIndex(t, es, rejectIdx)
	t.Cleanup(func() {
		esDeleteIndex(t, es, idx)
		esDeleteIndex(t, es, rejectIdx)
	})

	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")
	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "good-1", []byte(`{"amount":42,"created_at":"2026-12-06T00:00:00Z"}`), 0)
	cb.upsert(t, "_default", "_default", "bad-int", []byte(`{"amount":"not-an-int"}`), 0)
	cb.upsert(t, "_default", "_default", "bad-strict", []byte(`{"unknown_field":"boom"}`), 0)
	cb.upsert(t, "_default", "_default", "bad-date", []byte(`{"created_at":"not-a-date"}`), 0)

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "grp-mapping-rejects", port, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         4,
		BatchTickerDuration:    300 * time.Millisecond,
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": idx},
		RejectionLog: config.RejectionLog{
			Index:         rejectIdx,
			IncludeSource: true,
		},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetSinkResponseHandler(dcpElasticsearch.NewRejectionLogSinkResponseHandler()))

	waitFor(t, 30*time.Second, "1 valid doc + 3 rejection logs", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		esRefresh(t, es, rejectIdx)
		return esCount(t, es, idx) == 1 && esCount(t, es, rejectIdx) == 3
	})

	rejects := esSearchRejects(t, es, rejectIdx)
	byID := make(map[string]dcpElasticsearch.RejectionLog, len(rejects))
	for _, r := range rejects {
		byID[string(r.DocumentID)] = r
	}
	for _, badID := range []string{"bad-int", "bad-strict", "bad-date"} {
		rec, ok := byID[badID]
		if !ok {
			t.Fatalf("missing rejection log for %q: got %+v", badID, byID)
		}
		if rec.Index != idx || rec.Source == "" || rec.Error == "" {
			t.Fatalf("incomplete rejection log for %q: %+v", badID, rec)
		}
	}

	var succV, errV float64
	waitFor(t, 15*time.Second, "mapping action metrics finalized", func() bool {
		requireNotPanicked(t, rc)
		m, scrapeErr := tryScrapeMetrics(port)
		if scrapeErr != nil {
			return false
		}
		var ok1, ok2 bool
		succV, ok1 = metricValue(
			m, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-err-mapping"`, `result="success"`,
		)
		errV, ok2 = metricValue(
			m, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-err-mapping"`, `result="error"`,
		)
		return ok1 && ok2 && int(succV) >= 1 && int(errV) >= 3
	})
	if int(succV) != 1 || int(errV) != 3 {
		t.Fatalf("expected action metrics success=1 error=3, got success=%v error=%v", succV, errV)
	}
	rc.stop(t)

	// Without SinkResponseHandler: mapping rejection panics without acking.
	cbFlushBucket(t, env, "checkpoint")
	out := runExpectPanicSubprocess(t, "400-mapping", idx, env.esUser, env.esPass, false)
	if !strings.Contains(out, "parsing_exception") && !strings.Contains(out, "mapping_exception") {
		t.Fatalf("expected mapping/parsing exception panic, got:\n%s", out)
	}
}

func testErr400MalformedDocs(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const idx = "test-err-malformed"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "bad-json", []byte(`{not valid json`), 0)
	cb.upsert(t, "_default", "_default", "long-id", []byte(`{"ok":true}`), 0)
	cb.upsert(t, "_default", "_default", "bad-script", []byte(`{"ok":true}`), 0)
	cb.upsert(t, "_default", "_default", "valid-doc", []byte(`{"ok":true}`), 0)

	longESID := strings.Repeat("x", 520)
	badScript := []byte(`{"source":"this is not valid painless (((","lang":"painless"}`)
	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		switch string(event.Key) {
		case "long-id":
			return []document.ESActionDocument{document.NewIndexAction([]byte(longESID), event.Value, nil)}
		case "bad-script":
			return []document.ESActionDocument{document.NewScriptUpdateAction(event.Key, badScript, nil)}
		default:
			return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
		}
	}

	handler := newRecordingHandler()
	cfg := baseLiveConfig(env, "grp-malformed", 0, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         1,
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": idx},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(mapper).
		SetSinkResponseHandler(handler))

	waitFor(t, 30*time.Second, "1 valid + 3 malformed errors", func() bool {
		requireNotPanicked(t, rc)
		s, e := handler.counts()
		return s == 1 && e == 3
	})
	succ, errs := handler.snapshot()
	if succ["valid-doc"] != 1 {
		t.Fatalf("expected valid-doc succeeded, got %v", succ)
	}
	for _, k := range []string{"bad-json", longESID, "bad-script"} {
		if errs[k] == "" {
			t.Fatalf("expected error for %q, got errs=%v", k, errs)
		}
	}
}

func testErrIndexBlocksAndClosed(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const (
		roIdx     = "test-err-ro-block"
		closedIdx = "test-err-closed"
	)
	esCreateIndex(t, es, roIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.blocks.read_only_allow_delete":true}}`)
	esCreateIndex(t, es, closedIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	st, data := esDo(t, es, http.MethodPost, "/"+closedIdx+"/_close", "", "")
	if st != http.StatusOK {
		t.Fatalf("close index returned %d: %s", st, data)
	}
	t.Cleanup(func() {
		esDeleteIndex(t, es, roIdx)
		esDeleteIndex(t, es, closedIdx)
	})

	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")
	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "hit-ro", []byte(`{"a":1}`), 0)
	cb.upsert(t, "_default", "_default", "hit-closed", []byte(`{"a":2}`), 0)

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		target := roIdx
		if string(event.Key) == "hit-closed" {
			target = closedIdx
		}
		return []document.ESActionDocument{document.NewIndexActionWithIndexName(target, event.Key, event.Value, nil)}
	}

	handler := newRecordingHandler()
	cfg := baseLiveConfig(env, "grp-index-blocks", 0, config.Elasticsearch{
		Username:          env.esUser,
		Password:          env.esPass,
		BatchSizeLimit:    2,
		ConcurrentRequest: 1,
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(mapper).
		SetSinkResponseHandler(handler))

	waitFor(t, 30*time.Second, "ro-block and closed-index errors", func() bool {
		requireNotPanicked(t, rc)
		_, e := handler.counts()
		return e == 2
	})
	_, errs := handler.snapshot()
	if !strings.Contains(errs["hit-ro"], "cluster_block_exception") && !strings.Contains(errs["hit-ro"], "403") {
		t.Fatalf("expected cluster_block_exception for read-only index, got %q", errs["hit-ro"])
	}
	if !strings.Contains(errs["hit-closed"], "index_closed_exception") && !strings.Contains(errs["hit-closed"], "400") {
		t.Fatalf("expected index_closed_exception for closed index, got %q", errs["hit-closed"])
	}
}

func newRetryFaultProxy(esURL, idx string) *httptest.Server {
	var injected503, injected429 atomic.Bool
	hc := &http.Client{Timeout: 15 * time.Second}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, err := readAndCloseBody(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/_bulk" {
			if injected503.CompareAndSwap(false, true) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"circuit_breaking_exception","status":503}`))
				return
			}
			if injected429.CompareAndSwap(false, true) {
				if handlePartial429(w, r, hc, esURL, idx, rawBody) {
					return
				}
				injected429.Store(false)
			}
		}
		forwardToES(w, r, hc, esURL, rawBody)
	}))
}

func handlePartial429(w http.ResponseWriter, r *http.Request, hc *http.Client, esURL, idx string, rawBody []byte) bool {
	lines := strings.Split(strings.TrimSpace(string(rawBody)), "\n")
	if len(lines) != 2 && len(lines) != 4 {
		return false
	}
	type bulkMeta struct {
		Index struct {
			ID string `json:"_id"`
		} `json:"index"`
	}
	var items []map[string]any
	if len(lines) == 4 {
		var meta0, meta1 bulkMeta
		if err := json.Unmarshal([]byte(lines[0]), &meta0); err != nil {
			return false
		}
		if err := json.Unmarshal([]byte(lines[2]), &meta1); err != nil {
			return false
		}
		fwdReq, err := http.NewRequestWithContext(
			r.Context(),
			http.MethodPost,
			esURL+"/_bulk",
			strings.NewReader(lines[0]+"\n"+lines[1]+"\n"),
		)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return true
		}
		fwdReq.Header.Set("Content-Type", "application/x-ndjson")
		fwdReq.Header.Set("Authorization", r.Header.Get("Authorization"))
		fwdResp, err := hc.Do(fwdReq)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return true
		}
		_, _ = io.Copy(io.Discard, fwdResp.Body)
		_ = fwdResp.Body.Close()
		if fwdResp.StatusCode < 200 || fwdResp.StatusCode > 299 {
			w.WriteHeader(http.StatusBadGateway)
			return true
		}
		items = []map[string]any{
			{"index": map[string]any{"_index": idx, "_id": meta0.Index.ID, "status": 201}},
			{"index": map[string]any{
				"_index": idx, "_id": meta1.Index.ID, "status": 429,
				"error": map[string]any{"type": "es_rejected_execution_exception", "reason": "queue full"},
			}},
		}
	} else {
		var meta0 bulkMeta
		if err := json.Unmarshal([]byte(lines[0]), &meta0); err != nil {
			return false
		}
		items = []map[string]any{
			{"index": map[string]any{
				"_index": idx, "_id": meta0.Index.ID, "status": 429,
				"error": map[string]any{"type": "es_rejected_execution_exception", "reason": "queue full"},
			}},
		}
	}
	payload, err := json.Marshal(map[string]any{"errors": true, "items": items})
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
	return true
}

func isHopByHopHeader(k string) bool {
	switch strings.ToLower(k) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"te", "trailer", "transfer-encoding", "upgrade":
		return true
	default:
		return false
	}
}

func forwardToES(w http.ResponseWriter, r *http.Request, hc *http.Client, esURL string, rawBody []byte) {
	fwdReq, err := http.NewRequestWithContext(r.Context(), r.Method, esURL+r.URL.RequestURI(), bytes.NewReader(rawBody))
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	for k, vals := range r.Header {
		if isHopByHopHeader(k) {
			continue
		}
		for _, v := range vals {
			fwdReq.Header.Add(k, v)
		}
	}
	fwdResp, err := hc.Do(fwdReq)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer func() { _ = fwdResp.Body.Close() }()
	for k, vals := range fwdResp.Header {
		if isHopByHopHeader(k) {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(fwdResp.StatusCode)
	_, _ = io.Copy(w, fwdResp.Body)
}

func testSelectiveRetryAgainstRealES(t *testing.T, env testEnv, es *client.Client) {
	t.Helper()
	const idx = "test-err-retry"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	proxy := newRetryFaultProxy(env.esURL, idx)
	t.Cleanup(proxy.Close)

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "retry-1", []byte(`{"n":1}`), 0)
	cb.upsert(t, "_default", "_default", "retry-2", []byte(`{"n":2}`), 0)

	port := pickFreePort(t)
	handler := newRecordingHandler()
	cfg := baseLiveConfig(env, "grp-retry-proxy", port, config.Elasticsearch{
		Urls:                   []string{proxy.URL},
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         2,
		BatchTickerDuration:    300 * time.Millisecond,
		ConcurrentRequest:      1,
		CollectionIndexMapping: map[string]string{"_default": idx},
		Retry: &config.Retry{
			Enabled:         true,
			MaxRetries:      3,
			RetryOnStatus:   []int{429, 502, 503, 504},
			InitialInterval: 20 * time.Millisecond,
			MaxInterval:     50 * time.Millisecond,
		},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetSinkResponseHandler(handler))

	waitFor(t, 30*time.Second, "both retried docs indexed and finalized", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		if esCount(t, es, idx) != 2 {
			return false
		}
		succ, errs := handler.snapshot()
		if len(errs) != 0 || succ["retry-1"] != 1 || succ["retry-2"] != 1 {
			return false
		}
		m, scrapeErr := tryScrapeMetrics(port)
		if scrapeErr != nil {
			return false
		}
		statusRetries, _ := metricValue(m, "cbgo_elasticsearch_connector_bulk_retry_total", `reason="status"`)
		itemRetries, _ := metricValue(m, "cbgo_elasticsearch_connector_bulk_retry_total", `reason="item_status"`)
		return statusRetries >= 1 && itemRetries >= 1
	})
}
