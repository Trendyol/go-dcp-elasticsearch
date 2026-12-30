package bulk

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

type conflictRecordingHandler struct {
	recordingSinkHandler
	onConflict func(ctx *elasticsearch.SinkResponseHandlerContext)
	conflicts  []struct {
		act document.ESActionDocument
		err elasticsearch.VersionConflictError
	}
}

func (h *conflictRecordingHandler) OnConflict(ctx *elasticsearch.SinkResponseHandlerContext) {
	if h.onConflict != nil {
		h.onConflict(ctx)
	}
	var vcErr *elasticsearch.VersionConflictError
	if !errors.As(ctx.Err, &vcErr) || vcErr == nil {
		panic("OnConflict expected *VersionConflictError")
	}
	h.mu.Lock()
	h.conflicts = append(h.conflicts, struct {
		act document.ESActionDocument
		err elasticsearch.VersionConflictError
	}{act: *ctx.Action, err: *vcErr})
	h.mu.Unlock()
}

// bodyCaptureTransport records each bulk request body and delegates the response
// to respond, letting tests assert exact NDJSON wire metadata across retries.
type bodyCaptureTransport struct {
	mu      sync.Mutex
	bodies  []string
	respond func(call int) (*http.Response, error)
}

func (t *bodyCaptureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if !strings.Contains(req.URL.Path, "_bulk") {
		return jsonResp(http.StatusOK, `{}`), nil
	}
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	_ = req.Body.Close()
	t.mu.Lock()
	call := len(t.bodies) + 1
	t.bodies = append(t.bodies, string(raw))
	t.mu.Unlock()
	return t.respond(call)
}

func (t *bodyCaptureTransport) bulkBodies() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.bodies...)
}

func TestConflictClassification_MixedRetryAndPolicyMatrix(t *testing.T) {
	var callNum atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := callNum.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// 5 items:
			//   0: plain Index -> 201
			//   1: external Index + Inherit on ignore_external cluster -> 409 ignored
			//   2: plain Index -> 429 retryable
			//   3: plain Index -> 400 terminal
			//   4: external Index + explicit Strict on ignore_external cluster -> 409 strict
			_, _ = w.Write([]byte(`{"errors":true,"items":[` +
				`{"index":{"_index":"products","_id":"0","status":201}},` +
				`{"index":{"_index":"products","_id":"1","error":{"type":"version_conflict_engine_exception","reason":"[1]: version conflict, current version [20] is higher than the one provided [10]"},"status":409}},` +
				`{"index":{"_index":"products","_id":"2","status":429,"error":{"type":"es_rejected_execution_exception","reason":"busy"}}},` +
				`{"index":{"_index":"products","_id":"3","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad field"}}},` +
				`{"index":{"_index":"products","_id":"4","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale strict"}}}` +
				`]}`))
			return
		}
		// Attempt 2: ONLY item 2 must be retried.
		_, _ = w.Write([]byte(`{"errors":false,"items":[{"index":{"_index":"products","_id":"2","status":200}}]}`))
	}))
	defer srv.Close()

	es, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close()

	ignoreExt := config.VersionConflictPolicyIgnoreExternal
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{srv.URL},
			CollectionIndexMapping: map[string]string{"_default": "products"},
			BatchSizeLimit:         100,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			VersionConflictPolicy:  &ignoreExt,
			Retry: &config.Retry{
				Enabled:         true,
				MaxRetries:      2,
				InitialInterval: time.Millisecond,
				MaxInterval:     5 * time.Millisecond,
			},
		},
	}
	cfg.ApplyDefaults()

	handler := &conflictRecordingHandler{}
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	batch := []document.ESActionDocument{
		document.NewIndexActionWithIndexName("products", []byte("0"), []byte(`{"v":0}`), nil),
		document.NewIndexActionWithIndexName("products", []byte("1"), []byte(`{"v":1}`), nil).WithExternalVersion(10),
		document.NewIndexActionWithIndexName("products", []byte("2"), []byte(`{"v":2}`), nil),
		document.NewIndexActionWithIndexName("products", []byte("3"), []byte(`{"v":3}`), nil),
		document.NewIndexActionWithIndexName("products", []byte("4"), []byte(`{"v":4}`), nil).
			WithExternalVersion(10).
			WithConflictPolicy(document.ConflictPolicyStrict),
	}

	var acked bool
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", batch
	}, func() { acked = true }, nil)

	if !acked {
		t.Fatal("expected Ack after handler processed mixed outcomes")
	}
	if callNum.Load() != 2 {
		t.Fatalf("expected 2 _bulk HTTP attempts, got %d", callNum.Load())
	}
	if len(handler.success) != 2 || string(handler.success[0].ID) != "0" || string(handler.success[1].ID) != "2" {
		t.Fatalf("expected successes [0, 2], got %+v", handler.success)
	}
	if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != "1" ||
		handler.conflicts[0].err.Status != 409 ||
		handler.conflicts[0].err.Type != "version_conflict_engine_exception" ||
		!strings.Contains(handler.conflicts[0].err.Reason, "higher than the one provided") {
		t.Fatalf("unexpected conflicts: %+v", handler.conflicts)
	}
	if len(handler.errors) != 2 || string(handler.errors[0].act.ID) != "3" || string(handler.errors[1].act.ID) != "4" {
		t.Fatalf("expected strict errors [3, 4], got %+v", handler.errors)
	}

	snap := b.SnapshotMetrics()
	if len(snap.ConflictIgnored) != 1 || snap.ConflictIgnored[0].ActionType != "index" ||
		snap.ConflictIgnored[0].IndexName != "products" || snap.ConflictIgnored[0].Count != 1 {
		t.Fatalf("unexpected ConflictIgnored snapshot: %+v", snap.ConflictIgnored)
	}
}

func TestConflictClassification_409InRetryOnStatusNeverRetriesIgnoredItem(t *testing.T) {
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := attempts.Add(1)
		raw, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// Item 0: ignored 409 (external) -> MUST NOT retry even though 409 is in retryOnStatus.
			// Item 1: strict 409 (external) -> MUST retry because 409 is in retryOnStatus.
			// Item 2: ignored 409 (external_gte) -> MUST NOT retry; absent from the retry body.
			// Item 3: strict 409 (external_gte) -> MUST retry and surface as a strict error.
			_, _ = w.Write([]byte(`{"errors":true,"items":[` +
				`{"index":{"_index":"idx","_id":"ignored-ext","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},` +
				`{"index":{"_index":"idx","_id":"strict-ext","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},` +
				`{"index":{"_index":"idx","_id":"ignored-gte","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},` +
				`{"index":{"_index":"idx","_id":"strict-gte","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}}` +
				`]}`))
			return
		}
		if strings.Contains(string(raw), `"ignored-ext"`) || strings.Contains(string(raw), `"ignored-gte"`) {
			t.Errorf("ignored conflict item must not be retried: %s", raw)
		}
		if !strings.Contains(string(raw), `"_id":"strict-ext"`) || !strings.Contains(string(raw), `"_id":"strict-gte"`) {
			t.Errorf("retry body must contain both strict items: %s", raw)
		}
		_, _ = w.Write([]byte(`{"errors":true,"items":[` +
			`{"index":{"_index":"idx","_id":"strict-ext","status":200}},` +
			`{"index":{"_index":"idx","_id":"strict-gte","status":409,"error":{"type":"version_conflict_engine_exception","reason":"still stale"}}}` +
			`]}`))
	}))
	defer srv.Close()
	es, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close()

	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{srv.URL},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			BatchSizeLimit:         10,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			Retry: &config.Retry{
				Enabled:         true,
				MaxRetries:      1,
				RetryOnStatus:   []int{409, 429, 503},
				InitialInterval: time.Millisecond,
				MaxInterval:     5 * time.Millisecond,
			},
		},
	}
	cfg.ApplyDefaults()

	handler := &conflictRecordingHandler{}
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexActionWithIndexName("idx", []byte("ignored-ext"), []byte(`{"v":1}`), nil).
				WithExternalVersion(5).
				WithConflictPolicy(document.ConflictPolicyIgnore),
			document.NewIndexActionWithIndexName("idx", []byte("strict-ext"), []byte(`{"v":2}`), nil).
				WithExternalVersion(5).
				WithConflictPolicy(document.ConflictPolicyStrict),
			document.NewIndexActionWithIndexName("idx", []byte("ignored-gte"), []byte(`{"v":3}`), nil).
				WithExternalGTEVersion(5).
				WithConflictPolicy(document.ConflictPolicyIgnore),
			document.NewIndexActionWithIndexName("idx", []byte("strict-gte"), []byte(`{"v":4}`), nil).
				WithExternalGTEVersion(5).
				WithConflictPolicy(document.ConflictPolicyStrict),
		}
	}, func() {}, nil)

	if attempts.Load() != 2 {
		t.Fatalf("expected 2 attempts (only strict 409 retried), got %d", attempts.Load())
	}
	if len(handler.conflicts) != 2 {
		t.Fatalf("expected ignored-ext and ignored-gte in OnConflict, got %+v", handler.conflicts)
	}
	conflictIDs := map[string]bool{}
	for _, c := range handler.conflicts {
		conflictIDs[string(c.act.ID)] = true
	}
	if !conflictIDs["ignored-ext"] || !conflictIDs["ignored-gte"] {
		t.Fatalf("expected ignored-ext and ignored-gte conflicts, got %+v", handler.conflicts)
	}
	if len(handler.success) != 1 || string(handler.success[0].ID) != "strict-ext" {
		t.Fatalf("expected strict-ext to succeed on retry, got %+v", handler.success)
	}
	if len(handler.errors) != 1 || string(handler.errors[0].act.ID) != "strict-gte" {
		t.Fatalf("expected strict-gte to surface as a strict error, got %+v", handler.errors)
	}
}

func TestConflictClassification_AmbiguousErrorShapesStayStrict(t *testing.T) {
	defaultAction := document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"v":1}`), nil).
		WithExternalVersion(5).
		WithConflictPolicy(document.ConflictPolicyIgnore)
	unversionedAction := document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"v":1}`), nil)

	ambiguousResponses := []struct {
		name       string
		statusCode int
		body       string
		action     *document.ESActionDocument
	}{
		{
			name:       "string_error",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":"version_conflict_engine_exception"}}]}`,
		},
		{
			name:       "nested_caused_by_cannot_spoof_top_type",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"illegal_argument_exception","caused_by":{"type":"version_conflict_engine_exception"}}}}]}`,
		},
		{
			name:       "missing_top_level_type",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"reason":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "duplicate_conflicting_type_keys",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception","type":"other_exception"}}}]}`,
		},
		{
			name:       "duplicate_conflicting_type_keys_reversed",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"other_exception","type":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "duplicate_error_fields",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"},"error":{"type":"other_exception"}}}]}`,
		},
		{
			name:       "duplicate_error_fields_reversed",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"other_exception"},"error":{"type":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "duplicate_status_fields",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"status":500,"error":{"type":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "duplicate_status_fields_reversed",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":500,"status":409,"error":{"type":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "non_409_status_with_conflict_exception_type",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":500,"error":{"type":"version_conflict_engine_exception","reason":"unexpected status"}}}]}`,
		},
		{
			name:       "unversioned_action_409_conflict_stays_strict",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception","reason":"seq_no conflict"}}}]}`,
			action:     &unversionedAction,
		},
		{
			name:       "multiple_operations_in_item",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"}},"delete":{"_index":"idx","_id":"1","status":500,"error":{"type":"internal_server_error"}}}]}`,
		},
		{
			name:       "unknown_operation_alongside_conflict",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"}},"unknown":{"_index":"idx","_id":"1","status":500,"error":{"type":"internal_server_error"}}}]}`,
		},
		{
			name:       "operation_name_mismatch",
			statusCode: http.StatusOK,
			body:       `{"errors":true,"items":[{"delete":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}`,
		},
		{
			name:       "whole_http_409",
			statusCode: http.StatusConflict,
			body:       `{"error":{"type":"version_conflict_engine_exception","reason":"whole request"}}`,
		},
	}

	for _, tc := range ambiguousResponses {
		t.Run(tc.name, func(t *testing.T) {
			st := &stubTransport{responder: func(int) (*http.Response, error) {
				return jsonResp(tc.statusCode, tc.body), nil
			}}
			ignoreExt := config.VersionConflictPolicyIgnoreExternal
			handler := &conflictRecordingHandler{}
			cfg := &config.Config{
				Elasticsearch: config.Elasticsearch{
					Urls:                   []string{"http://es:9200"},
					CollectionIndexMapping: map[string]string{"_default": "idx"},
					BatchSizeLimit:         10,
					BatchTickerDuration:    time.Hour,
					ConcurrentRequest:      1,
					VersionConflictPolicy:  &ignoreExt,
				},
			}
			cfg.ApplyDefaults()

			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, st)}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			act := defaultAction
			if tc.action != nil {
				act = *tc.action
			}
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{act}
			}, func() {}, nil)

			if len(handler.conflicts) != 0 || len(handler.errors) != 1 {
				t.Fatalf("%s must stay strict: conflicts=%d errors=%d", tc.name, len(handler.conflicts), len(handler.errors))
			}
		})
	}
}

func TestConflictClassification_HandlerCompatibilityAndPanic(t *testing.T) {
	var rejectPosts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "cbes-rejects") {
			rejectPosts.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.HasPrefix(r.URL.Path, "/_bulk") {
			_, _ = w.Write([]byte(`{"errors":true,"items":[{"delete":{"_index":"idx","_id":"d1","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale delete"}}}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	es, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close()

	mkConfig := func() *config.Config {
		ignoreExt := config.VersionConflictPolicyIgnoreExternal
		cfg := &config.Config{
			Elasticsearch: config.Elasticsearch{
				Urls:                   []string{srv.URL},
				CollectionIndexMapping: map[string]string{"_default": "idx"},
				BatchSizeLimit:         10,
				BatchTickerDuration:    time.Hour,
				ConcurrentRequest:      1,
				VersionConflictPolicy:  &ignoreExt,
				RejectionLog:           config.RejectionLog{Index: "cbes-rejects"},
			},
		}
		cfg.ApplyDefaults()
		return cfg
	}

	delAct := document.NewDeleteActionWithIndexName("idx", []byte("d1"), nil).WithExternalVersion(5)
	legacy := &recordingSinkHandler{}

	cases := []struct {
		name    string
		handler elasticsearch.SinkResponseHandler
		verify  func(t *testing.T)
	}{
		{
			name:    "nil_handler",
			handler: nil,
		},
		{
			name:    "legacy_5_method_handler",
			handler: legacy,
			verify: func(t *testing.T) {
				t.Helper()
				if len(legacy.success) != 0 || len(legacy.errors) != 0 {
					t.Fatalf("legacy handler must not receive OnSuccess/OnError for ignored conflict: %+v / %+v", legacy.success, legacy.errors)
				}
			},
		},
		{
			name:    "rejection_log_handler",
			handler: elasticsearch.NewRejectionLogSinkResponseHandler(),
			verify: func(t *testing.T) {
				t.Helper()
				if rejectPosts.Load() != 0 {
					t.Fatalf("expected 0 cbes-rejects writes for ignored conflict, got %d", rejectPosts.Load())
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, buildErr := NewBulk(mkConfig(), func() {}, map[string]*client.Client{"": es}, tc.handler)
			if buildErr != nil {
				t.Fatal(buildErr)
			}
			defer b.Close()

			var acks int
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{delAct}
			}, func() { acks++ }, nil)

			if acks != 1 {
				t.Fatalf("expected exactly 1 Ack on ignored conflict, got %d", acks)
			}
			snap := b.SnapshotMetrics()
			if len(snap.ClusterRequests) == 0 || snap.ClusterRequests[0].Success != 1 || snap.ClusterRequests[0].Error != 0 {
				t.Fatalf("conflict-only partition must record bulk_request_total success=1 error=0, got %+v", snap.ClusterRequests)
			}
			if len(snap.ConflictIgnored) != 1 || snap.ConflictIgnored[0].ActionType != "delete" || snap.ConflictIgnored[0].Count != 1 {
				t.Fatalf("expected delete conflict_ignored=1, got %+v", snap.ConflictIgnored)
			}
			if tc.verify != nil {
				tc.verify(t)
			}
		})
	}

	t.Run("on_conflict_panic_blocks_ack", func(t *testing.T) {
		const panicSentinel = "conflict handler boom"
		panicHandler := &conflictRecordingHandler{
			onConflict: func(*elasticsearch.SinkResponseHandlerContext) {
				panic(panicSentinel)
			},
		}
		bPanic, buildErr := NewBulk(mkConfig(), func() {}, map[string]*client.Client{"": es}, panicHandler)
		if buildErr != nil {
			t.Fatal(buildErr)
		}
		defer bPanic.Close()

		panicAcked := false
		var caught any
		func() {
			defer func() { caught = recover() }()
			bPanic.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{delAct}
			}, func() { panicAcked = true }, nil)
		}()
		if caught != panicSentinel || panicAcked {
			t.Fatalf("expected OnConflict panic %q to propagate and block Ack (caught=%v acked=%v)", panicSentinel, caught, panicAcked)
		}
	})
}

func TestConflictPolicy_PerClusterResolutionAndRawInheritance(t *testing.T) {
	conflictResp := `{"errors":true,"items":[{"index":{"_index":"products","_id":"doc","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}}]}`
	strict := config.VersionConflictPolicyStrict
	ignoreExt := config.VersionConflictPolicyIgnoreExternal

	for _, tc := range []struct {
		name            string
		rootPolicy      config.VersionConflictPolicy
		secPolicy       config.VersionConflictPolicy
		wantConflictID  string
		wantStrictErrID string
	}{
		{
			name:            "named_ignore_overrides_root_strict",
			rootPolicy:      strict,
			secPolicy:       ignoreExt,
			wantConflictID:  "sec-doc",
			wantStrictErrID: "def-doc",
		},
		{
			name:            "named_strict_overrides_root_ignore",
			rootPolicy:      ignoreExt,
			secPolicy:       strict,
			wantConflictID:  "def-doc",
			wantStrictErrID: "sec-doc",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defTransport := &bodyCaptureTransport{respond: func(int) (*http.Response, error) { return jsonResp(http.StatusOK, conflictResp), nil }}
			secTransport := &bodyCaptureTransport{respond: func(int) (*http.Response, error) { return jsonResp(http.StatusOK, conflictResp), nil }}

			rootPol := tc.rootPolicy
			secPol := tc.secPolicy
			cfg := &config.Config{
				Elasticsearch: config.Elasticsearch{
					Urls:                  []string{"http://def:9200"},
					VersionConflictPolicy: &rootPol,
					BatchSizeLimit:        10,
					BatchTickerDuration:   time.Hour,
					ConcurrentRequest:     1,
					Clusters: map[string]config.Elasticsearch{
						"secondary": {
							Urls:                  []string{"http://sec:9200"},
							VersionConflictPolicy: &secPol,
						},
					},
				},
			}
			cfg.ApplyDefaults()

			handler := &conflictRecordingHandler{}
			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{
				"":          esClientWithTransport(t, defTransport),
				"secondary": esClientWithTransport(t, secTransport),
			}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			defAct := document.NewIndexActionWithIndexName("products", []byte("def-doc"), []byte(`{"v":1}`), nil).WithExternalVersion(5)
			secAct := document.NewIndexActionWithIndexName("products", []byte("sec-doc"), []byte(`{"v":1}`), nil).WithExternalVersion(5)
			secAct.ClusterKey = "secondary"
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{defAct, secAct}
			}, func() {}, nil)

			defBodies := defTransport.bulkBodies()
			secBodies := secTransport.bulkBodies()
			if len(defBodies) != 1 || !strings.Contains(defBodies[0], `"_id":"def-doc"`) || strings.Contains(defBodies[0], `"_id":"sec-doc"`) {
				t.Fatalf("unexpected default cluster wire body: %v", defBodies)
			}
			if len(secBodies) != 1 || !strings.Contains(secBodies[0], `"_id":"sec-doc"`) || strings.Contains(secBodies[0], `"_id":"def-doc"`) {
				t.Fatalf("unexpected secondary cluster wire body: %v", secBodies)
			}
			if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != tc.wantConflictID {
				t.Fatalf("expected conflict [%s], got %+v", tc.wantConflictID, handler.conflicts)
			}
			if len(handler.errors) != 1 || string(handler.errors[0].act.ID) != tc.wantStrictErrID {
				t.Fatalf("expected strict error [%s], got %+v", tc.wantStrictErrID, handler.errors)
			}
		})
	}

	t.Run("raw_new_bulk_inherits_root_policy_without_apply_defaults", func(t *testing.T) {
		defTransport := &bodyCaptureTransport{respond: func(int) (*http.Response, error) { return jsonResp(http.StatusOK, `{"errors":false}`), nil }}
		secTransport := &bodyCaptureTransport{respond: func(int) (*http.Response, error) { return jsonResp(http.StatusOK, conflictResp), nil }}

		// Intentionally omit cfg.ApplyDefaults() to verify NewBulk's defensive fallback.
		cfg := &config.Config{
			Elasticsearch: config.Elasticsearch{
				Urls:                  []string{"http://def:9200"},
				VersionConflictPolicy: &ignoreExt,
				BatchSizeLimit:        10,
				BatchTickerDuration:   time.Hour,
				ConcurrentRequest:     1,
				Clusters: map[string]config.Elasticsearch{
					"secondary": {Urls: []string{"http://sec:9200"}},
				},
			},
		}

		handler := &conflictRecordingHandler{}
		b, err := NewBulk(cfg, func() {}, map[string]*client.Client{
			"":          esClientWithTransport(t, defTransport),
			"secondary": esClientWithTransport(t, secTransport),
		}, handler)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Close()

		act := document.NewIndexActionWithIndexName("products", []byte("sec-doc"), []byte(`{"v":1}`), nil).WithExternalVersion(5)
		act.ClusterKey = "secondary"
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{act}
		}, func() {}, nil)

		if len(secTransport.bulkBodies()) != 1 || len(defTransport.bulkBodies()) != 0 {
			t.Fatalf("expected request routed only to secondary cluster, got def=%d sec=%d", len(defTransport.bulkBodies()), len(secTransport.bulkBodies()))
		}
		if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != "sec-doc" || len(handler.errors) != 0 {
			t.Fatalf("expected root policy inherited by named cluster with zero errors, got conflicts=%+v errors=%+v", handler.conflicts, handler.errors)
		}
	})
}

func TestConflictClassification_ConflictSurvivesLaterTerminalTransportError(t *testing.T) {
	st := &stubTransport{responder: func(call int) (*http.Response, error) {
		if call == 1 {
			return jsonResp(200, `{"errors":true,"items":[`+
				`{"index":{"_index":"idx","_id":"conflicted","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},`+
				`{"index":{"_index":"idx","_id":"retried","status":429,"error":{"type":"es_rejected_execution_exception","reason":"busy"}}}`+
				`]}`), nil
		}
		return nil, io.ErrUnexpectedEOF
	}}
	ignoreExt := config.VersionConflictPolicyIgnoreExternal
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{"http://es:9200"},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			BatchSizeLimit:         10,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			VersionConflictPolicy:  &ignoreExt,
			Retry: &config.Retry{
				Enabled:         true,
				MaxRetries:      1,
				RetryOnStatus:   []int{429},
				InitialInterval: time.Millisecond,
				MaxInterval:     time.Millisecond,
			},
		},
	}
	cfg.ApplyDefaults()

	handler := &conflictRecordingHandler{}
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, st)}, handler)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{
			document.NewIndexActionWithIndexName("idx", []byte("conflicted"), []byte(`{"v":1}`), nil).WithExternalVersion(5),
			document.NewIndexActionWithIndexName("idx", []byte("retried"), []byte(`{"v":2}`), nil).WithExternalVersion(5),
		}
	}, func() {}, nil)

	if st.calls() != 2 {
		t.Fatalf("expected 2 HTTP attempts (429 selective retry -> EOF), got %d", st.calls())
	}
	if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != "conflicted" {
		t.Fatalf("expected prior conflict to survive later transport error, got %+v", handler.conflicts)
	}
	if len(handler.errors) != 1 || string(handler.errors[0].act.ID) != "retried" || !strings.Contains(handler.errors[0].err, io.ErrUnexpectedEOF.Error()) {
		t.Fatalf("expected retried item to end with second-attempt EOF error, got %+v", handler.errors)
	}
	if len(handler.success) != 0 {
		t.Fatalf("expected no success callbacks, got %+v", handler.success)
	}
}

func TestConflictClassification_LocalInvalidPositionRemap(t *testing.T) {
	cases := []struct {
		name         string
		enableRetry  bool
		wantRequests int
	}{
		{name: "retry_disabled", enableRetry: false, wantRequests: 1},
		{name: "selective_retry", enableRetry: true, wantRequests: 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &bodyCaptureTransport{respond: func(call int) (*http.Response, error) {
				if call == 1 {
					aItem := `{"index":{"_index":"idx","_id":"a","status":201}}`
					if tc.enableRetry {
						aItem = `{"index":{"_index":"idx","_id":"a","status":429,"error":{"type":"es_rejected_execution_exception","reason":"busy"}}}`
					}
					return jsonResp(http.StatusOK, `{"errors":true,"items":[`+
						aItem+`,`+
						`{"index":{"_index":"idx","_id":"b","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},`+
						`{"index":{"_index":"idx","_id":"bad","status":400,"error":{"type":"mapper_parsing_exception","reason":"bad field"}}}`+
						`]}`), nil
				}
				return jsonResp(http.StatusOK, `{"errors":false,"items":[{"index":{"_index":"idx","_id":"a","status":201}}]}`), nil
			}}

			ignoreExt := config.VersionConflictPolicyIgnoreExternal
			cfg := &config.Config{
				Elasticsearch: config.Elasticsearch{
					Urls:                   []string{"http://es:9200"},
					CollectionIndexMapping: map[string]string{"_default": "idx"},
					BatchSizeLimit:         10,
					BatchTickerDuration:    time.Hour,
					ConcurrentRequest:      1,
					VersionConflictPolicy:  &ignoreExt,
				},
			}
			if tc.enableRetry {
				cfg.Elasticsearch.Retry = &config.Retry{
					Enabled:         true,
					MaxRetries:      2,
					RetryOnStatus:   []int{429},
					InitialInterval: time.Millisecond,
					MaxInterval:     5 * time.Millisecond,
				}
			}
			cfg.ApplyDefaults()

			handler := &conflictRecordingHandler{}
			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, transport)}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			// Place locally invalid item in the middle (index 1) so remapping must track
			// arbitrary surviving positions rather than a trivial leading offset.
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("a"), []byte(`{"v":1}`), nil).
						WithExternalVersion(5).
						WithConflictPolicy(document.ConflictPolicyStrict),
					document.NewIndexActionWithIndexName("idx", []byte("invalid"), []byte(`{"v":0}`), nil).
						WithExternalVersionFromCAS(0),
					document.NewIndexActionWithIndexName("idx", []byte("b"), []byte(`{"v":2}`), nil).
						WithExternalVersion(5),
					document.NewIndexActionWithIndexName("idx", []byte("bad"), []byte(`{"v":3}`), nil).
						WithExternalVersion(5),
				}
			}, func() {}, nil)

			bodies := transport.bulkBodies()
			if len(bodies) != tc.wantRequests {
				t.Fatalf("expected %d requests, got %d: %v", tc.wantRequests, len(bodies), bodies)
			}
			if strings.Contains(bodies[0], `"invalid"`) ||
				!strings.Contains(bodies[0], `"a"`) ||
				!strings.Contains(bodies[0], `"b"`) ||
				!strings.Contains(bodies[0], `"bad"`) {
				t.Fatalf("first request body mismatch: %s", bodies[0])
			}
			if tc.enableRetry && (!strings.Contains(bodies[1], `"a"`) || strings.Contains(bodies[1], `"b"`) || strings.Contains(bodies[1], `"bad"`)) {
				t.Fatalf("second request must retry only item a: %s", bodies[1])
			}
			if len(handler.success) != 1 || string(handler.success[0].ID) != "a" {
				t.Fatalf("expected success [a], got %+v", handler.success)
			}
			if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != "b" {
				t.Fatalf("expected conflict [b], got %+v", handler.conflicts)
			}
			if len(handler.errors) != 2 || string(handler.errors[0].act.ID) != "invalid" || string(handler.errors[1].act.ID) != "bad" {
				t.Fatalf("expected errors [invalid, bad], got %+v", handler.errors)
			}
		})
	}
}

func TestConflictClassification_PipelinedConflictOnlyNilHandlerFIFO(t *testing.T) {
	d1Started := make(chan struct{})
	var d1StartOnce sync.Once
	releaseD1 := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() {
		releaseOnce.Do(func() { close(releaseD1) })
	}

	var requestCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		requestCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(string(raw), `"d1"`):
			d1StartOnce.Do(func() { close(d1Started) })
			select {
			case <-releaseD1:
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write([]byte(`{"errors":true,"items":[{"delete":{"_index":"idx","_id":"d1","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}}]}`))
		case strings.Contains(string(raw), `"d2"`):
			_, _ = w.Write([]byte(`{"errors":true,"items":[{"delete":{"_index":"idx","_id":"d2","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}}]}`))
		default:
			t.Errorf("unexpected bulk request body: %s", raw)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	es, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer es.Close()

	ignoreExt := config.VersionConflictPolicyIgnoreExternal
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{srv.URL},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			BatchSizeLimit:         10,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			VersionConflictPolicy:  &ignoreExt,
		},
	}
	cfg.ApplyDefaults()

	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	var submitWG sync.WaitGroup
	defer submitWG.Wait()
	// Registered after submitWG.Wait() so LIFO defer releases any held HTTP request
	// before waiting for submission goroutines and before b.Close() / srv.Close().
	defer releaseGate()

	var ackMu sync.Mutex
	var acks []int
	submitDeleteAsync := func(n int, id string) <-chan struct{} {
		done := make(chan struct{})
		submitWG.Add(1)
		go func() {
			defer submitWG.Done()
			defer close(done)
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewDeleteActionWithIndexName("idx", []byte(id), nil).WithExternalVersion(5),
				}
			}, func() {
				ackMu.Lock()
				acks = append(acks, n)
				ackMu.Unlock()
			}, nil)
		}()
		return done
	}

	d1Submitted := submitDeleteAsync(1, "d1")
	select {
	case <-d1Submitted:
	case <-time.After(5 * time.Second):
		releaseGate()
		t.Fatal("timed out waiting for d1 ProcessBatch submission")
	}
	select {
	case <-d1Started:
	case <-time.After(5 * time.Second):
		releaseGate()
		t.Fatal("timed out waiting for d1 bulk request to reach server")
	}

	d2Submitted := submitDeleteAsync(2, "d2")
	select {
	case <-d2Submitted:
	case <-time.After(5 * time.Second):
		releaseGate()
		t.Fatal("d2 submission blocked behind in-flight d1 despite ConcurrentRequest=2")
	}

	// Wait until pipeline slot 2 (d2) finishes completely while slot 1 (d1) is still held.
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.pipeline.mu.Lock()
		d2DoneWhileD1Pending := b.pipeline.pendingLenLocked() == 2 &&
			!b.pipeline.pendingAcks[b.pipeline.pendingHead].done &&
			b.pipeline.pendingAcks[b.pipeline.pendingHead+1].done
		b.pipeline.mu.Unlock()
		if d2DoneWhileD1Pending {
			break
		}
		if time.Now().After(deadline) {
			releaseGate()
			t.Fatal("timed out waiting for d2 pipeline slot to complete out-of-order ahead of d1")
		}
		time.Sleep(time.Millisecond)
	}

	ackMu.Lock()
	prematureAcks := append([]int(nil), acks...)
	ackMu.Unlock()
	if len(prematureAcks) != 0 {
		releaseGate()
		t.Fatalf("d2 must not Ack ahead of blocked d1; got premature acks %v", prematureAcks)
	}

	releaseGate()
	b.Drain()

	ackMu.Lock()
	defer ackMu.Unlock()
	if len(acks) != 2 || acks[0] != 1 || acks[1] != 2 {
		t.Fatalf("expected FIFO acks [1 2], got %v", acks)
	}
	if got := requestCount.Load(); got != 2 {
		t.Fatalf("expected 2 conflict-only requests, got %d", got)
	}
	snap := b.SnapshotMetrics()
	if len(snap.ConflictIgnored) != 1 || snap.ConflictIgnored[0].ActionType != "delete" || snap.ConflictIgnored[0].Count != 2 {
		t.Fatalf("expected 2 ignored delete conflicts, got %+v", snap.ConflictIgnored)
	}
	if len(snap.ClusterRequests) == 0 || snap.ClusterRequests[0].Success != 2 || snap.ClusterRequests[0].Error != 0 {
		t.Fatalf("expected 2 successful conflict-only requests, got %+v", snap.ClusterRequests)
	}
}

func TestConflictClassification_TransportRetrySelfConflict(t *testing.T) {
	cases := []struct {
		name           string
		selectiveRetry bool
		withStrictDoc  bool
		wantAttempts   int
		wantReqSuccess uint64
		wantReqError   uint64
	}{
		{
			name:           "selective_ignore_self_conflict",
			selectiveRetry: true,
			withStrictDoc:  false,
			wantAttempts:   2,
			wantReqSuccess: 1,
			wantReqError:   0,
		},
		{
			name:           "selective_with_strict_override",
			selectiveRetry: true,
			withStrictDoc:  true,
			wantAttempts:   3,
			wantReqSuccess: 0,
			wantReqError:   1,
		},
		{
			name:           "legacy_eof_retry_self_conflict",
			selectiveRetry: false,
			withStrictDoc:  false,
			wantAttempts:   2,
			wantReqSuccess: 1,
			wantReqError:   0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			transport := &bodyCaptureTransport{respond: func(call int) (*http.Response, error) {
				if call == 1 {
					return nil, io.ErrUnexpectedEOF
				}
				if call == 2 {
					items := `{"index":{"_index":"products","_id":"doc-a","status":409,"error":{"type":"version_conflict_engine_exception","reason":"[doc-a]: version conflict, current version [123] is higher than the one provided [123]"}}},` +
						`{"index":{"_index":"products","_id":"doc-b","status":201}}`
					if tc.withStrictDoc {
						items += `,{"index":{"_index":"products","_id":"doc-strict","status":409,"error":{"type":"version_conflict_engine_exception","reason":"[doc-strict]: version conflict"}}}`
					}
					return jsonResp(http.StatusOK, `{"errors":true,"items":[`+items+`]}`), nil
				}
				return jsonResp(http.StatusOK, `{"errors":true,"items":[`+
					`{"index":{"_index":"products","_id":"doc-strict","status":409,"error":{"type":"version_conflict_engine_exception","reason":"[doc-strict]: version conflict"}}}`+
					`]}`), nil
			}}

			ignoreExt := config.VersionConflictPolicyIgnoreExternal
			cfg := &config.Config{
				Elasticsearch: config.Elasticsearch{
					Urls:                   []string{"http://es:9200"},
					CollectionIndexMapping: map[string]string{"_default": "products"},
					BatchSizeLimit:         10,
					BatchTickerDuration:    time.Hour,
					ConcurrentRequest:      1,
					VersionConflictPolicy:  &ignoreExt,
					MaxRetries:             2,
				},
			}
			if tc.selectiveRetry {
				cfg.Elasticsearch.Retry = &config.Retry{
					Enabled:         true,
					MaxRetries:      2,
					RetryOnStatus:   []int{409, 429, 503},
					InitialInterval: time.Millisecond,
					MaxInterval:     5 * time.Millisecond,
				}
			}
			cfg.ApplyDefaults()

			handler := &conflictRecordingHandler{}
			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": esClientWithTransport(t, transport)}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			batch := []document.ESActionDocument{
				document.NewIndexActionWithIndexName("products", []byte("doc-a"), []byte(`{"v":1}`), nil).WithExternalVersion(123),
				document.NewIndexActionWithIndexName("products", []byte("doc-b"), []byte(`{"v":2}`), nil).WithExternalVersion(456),
			}
			if tc.withStrictDoc {
				batch = append(batch, document.NewIndexActionWithIndexName("products", []byte("doc-strict"), []byte(`{"v":3}`), nil).
					WithExternalVersion(789).
					WithConflictPolicy(document.ConflictPolicyStrict))
			}

			var acks atomic.Int32
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", batch
			}, func() { acks.Add(1) }, nil)

			if acks.Load() != 1 {
				t.Fatalf("expected Ack once, got %d", acks.Load())
			}
			bodies := transport.bulkBodies()
			if len(bodies) != tc.wantAttempts {
				t.Fatalf("expected %d bulk attempts, got %d: %v", tc.wantAttempts, len(bodies), bodies)
			}
			if bodies[0] != bodies[1] {
				t.Fatalf("EOF retry must resend identical NDJSON wire body:\ncall 1: %q\ncall 2: %q", bodies[0], bodies[1])
			}
			if tc.withStrictDoc && (strings.Contains(bodies[2], `"doc-a"`) || strings.Contains(bodies[2], `"doc-b"`) || !strings.Contains(bodies[2], `"doc-strict"`)) {
				t.Fatalf("attempt 3 must retry only strict doc, got: %s", bodies[2])
			}
			if len(handler.conflicts) != 1 || string(handler.conflicts[0].act.ID) != "doc-a" {
				t.Fatalf("expected doc-a ignored self-conflict, got %+v", handler.conflicts)
			}
			if len(handler.success) != 1 || string(handler.success[0].ID) != "doc-b" {
				t.Fatalf("expected doc-b success, got %+v", handler.success)
			}
			if tc.withStrictDoc {
				if len(handler.errors) != 1 || string(handler.errors[0].act.ID) != "doc-strict" {
					t.Fatalf("expected doc-strict strict error, got %+v", handler.errors)
				}
			} else if len(handler.errors) != 0 {
				t.Fatalf("expected no errors, got %+v", handler.errors)
			}

			snap := b.SnapshotMetrics()
			if len(snap.ConflictIgnored) != 1 || snap.ConflictIgnored[0].ActionType != "index" ||
				snap.ConflictIgnored[0].IndexName != "products" || snap.ConflictIgnored[0].Count != 1 {
				t.Fatalf("unexpected ConflictIgnored snapshot: %+v", snap.ConflictIgnored)
			}
			if len(snap.ClusterRequests) == 0 ||
				snap.ClusterRequests[0].Success != tc.wantReqSuccess ||
				snap.ClusterRequests[0].Error != tc.wantReqError {
				t.Fatalf("unexpected ClusterRequests snapshot: %+v", snap.ClusterRequests)
			}
		})
	}
}

func conflictTestConfig(serverURL string, retry *config.Retry) *config.Config {
	ignoreExt := config.VersionConflictPolicyIgnoreExternal
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{serverURL},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			BatchSizeLimit:         10,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			VersionConflictPolicy:  &ignoreExt,
			Retry:                  retry,
		},
	}
	cfg.ApplyDefaults()
	return cfg
}

func conflictRetryConfig() *config.Retry {
	return &config.Retry{
		Enabled:         true,
		MaxRetries:      1,
		RetryOnStatus:   []int{429, 503},
		InitialInterval: time.Millisecond,
		MaxInterval:     5 * time.Millisecond,
	}
}

func TestBulkResponseErrorsTrue_MissingOrInvalidStatusNeverSilentlySucceeded(t *testing.T) {
	badItems := []struct {
		name string
		item string
	}{
		{name: "missing_status", item: `{"index":{}}`},
		{name: "zero_status", item: `{"index":{"status":0}}`},
		{name: "negative_status", item: `{"index":{"status":-1}}`},
		{name: "1xx_status", item: `{"index":{"status":100}}`},
		{name: "3xx_status", item: `{"index":{"status":302}}`},
		{name: "out_of_range_status", item: `{"index":{"status":600}}`},
		{name: "string_status", item: `{"index":{"status":"201"}}`},
		{name: "null_status", item: `{"index":{"status":null}}`},
	}
	for _, bad := range badItems {
		for _, enableRetry := range []bool{false, true} {
			mode := "no_retry"
			if enableRetry {
				mode = "with_retry"
			}
			t.Run(bad.name+"/"+mode, func(t *testing.T) {
				body := `{"errors":true,"items":[` +
					`{"index":{"_index":"idx","_id":"first","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}},` +
					bad.item + `]}`
				var retry *config.Retry
				if enableRetry {
					retry = conflictRetryConfig()
				}
				batch := []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("first"), []byte(`{"v":1}`), nil).
						WithExternalVersion(5).
						WithConflictPolicy(document.ConflictPolicyIgnore),
					document.NewIndexActionWithIndexName("idx", []byte("second"), []byte(`{"v":2}`), nil).
						WithExternalVersion(5).
						WithConflictPolicy(document.ConflictPolicyIgnore),
				}

				st := &stubTransport{responder: func(int) (*http.Response, error) {
					return jsonResp(http.StatusOK, body), nil
				}}
				handler := &conflictRecordingHandler{}
				b, err := NewBulk(
					conflictTestConfig("http://es:9200", retry),
					func() {},
					map[string]*client.Client{"": esClientWithTransport(t, st)},
					handler,
				)
				if err != nil {
					t.Fatal(err)
				}
				defer b.Close()

				acked := false
				b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
					return time.Now(), "_default", batch
				}, func() { acked = true }, nil)

				if !acked {
					t.Fatal("expected batch Ack after handler received item errors")
				}
				if len(handler.success) != 0 || len(handler.conflicts) != 0 || len(handler.errors) != 2 {
					t.Fatalf("malformed item must fail both actions: success=%d conflicts=%d errors=%d",
						len(handler.success), len(handler.conflicts), len(handler.errors))
				}
				if string(handler.errors[0].act.ID) != "first" || string(handler.errors[1].act.ID) != "second" {
					t.Fatalf("expected errors for [first, second], got %+v", handler.errors)
				}

				stNoHandler := &stubTransport{responder: func(int) (*http.Response, error) {
					return jsonResp(http.StatusOK, body), nil
				}}
				bNoHandler, err := NewBulk(
					conflictTestConfig("http://es:9200", retry),
					func() {},
					map[string]*client.Client{"": esClientWithTransport(t, stNoHandler)},
					nil,
				)
				if err != nil {
					t.Fatal(err)
				}
				defer bNoHandler.Close()

				var recovered any
				ackedWithoutHandler := false
				func() {
					defer func() { recovered = recover() }()
					bNoHandler.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
						return time.Now(), "_default", batch
					}, func() { ackedWithoutHandler = true }, nil)
				}()
				if recovered == nil || ackedWithoutHandler {
					t.Fatalf("expected panic and no Ack without handler: recovered=%v acked=%v", recovered, ackedWithoutHandler)
				}
				panicErr, ok := recovered.(error)
				if !ok || !strings.Contains(panicErr.Error(), "invalid bulk response item 1") {
					t.Fatalf("expected malformed item 1 panic error, got %T: %v", recovered, recovered)
				}
			})
		}
	}
}

func TestBulkResponse_UnknownSiblingDisablesConflictIgnore(t *testing.T) {
	const conflictOp = `"index":{"_index":"idx","_id":"1","status":409,"error":{"type":"version_conflict_engine_exception","reason":"stale"}}`
	cases := []struct {
		name string
		item string
	}{
		{name: "meta_object_before", item: `{"meta":{},` + conflictOp + `}`},
		{name: "meta_object_after", item: `{` + conflictOp + `,"meta":{}}`},
		{name: "meta_string_before", item: `{"meta":"info",` + conflictOp + `}`},
		{name: "meta_string_after", item: `{` + conflictOp + `,"meta":"info"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Verify the fixture parses as a valid item-level 409 with errType cleared
			// (rather than failing on a JSON syntax error).
			parsedItems, parseErr := parseBulkItemErrorsBytesWithCount([]byte(`{"errors":true,"items":[`+tc.item+`]}`), 1)
			if parseErr != nil || len(parsedItems) != 1 || parsedItems[0].status != 409 || parsedItems[0].errType != "" {
				t.Fatalf("expected valid item parse with status=409 and cleared errType, got items=%+v err=%v", parsedItems, parseErr)
			}

			st := &stubTransport{responder: func(int) (*http.Response, error) {
				return jsonResp(http.StatusOK, `{"errors":true,"items":[`+tc.item+`]}`), nil
			}}
			handler := &conflictRecordingHandler{}
			b, err := NewBulk(
				conflictTestConfig("http://es:9200", nil),
				func() {},
				map[string]*client.Client{"": esClientWithTransport(t, st)},
				handler,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"v":1}`), nil).
						WithExternalVersion(5),
				}
			}, func() {}, nil)

			if len(handler.conflicts) != 0 || len(handler.errors) != 1 || len(handler.success) != 0 {
				t.Fatalf("unknown sibling must disable conflict ignore: conflicts=%d errors=%d success=%d",
					len(handler.conflicts), len(handler.errors), len(handler.success))
			}
			if string(handler.errors[0].act.ID) != "1" {
				t.Fatalf("expected error for id 1, got %+v", handler.errors)
			}
		})
	}
}

func TestBulkResponse_UnknownSiblingFailureBecomesItemError(t *testing.T) {
	siblingCases := []struct {
		name    string
		sibling string
	}{
		{name: "status_503_no_retry", sibling: `"unknown":{"status":503}`},
		{name: "error_object_only", sibling: `"unknown":{"error":{"type":"internal_server_error"}}`},
		{name: "invalid_string_status", sibling: `"unknown":{"status":"500"}`},
	}
	for _, tc := range siblingCases {
		t.Run(tc.name, func(t *testing.T) {
			// Include a second healthy item ("2") so the test proves item-level failure
			// attribution (rather than whole-response parse/summary failure) and verifies
			// a failing 503 sibling does NOT trigger automatic retry of a 201 known write.
			st := &stubTransport{responder: func(int) (*http.Response, error) {
				return jsonResp(http.StatusOK, `{"errors":true,"items":[`+
					`{"index":{"_index":"idx","_id":"1","status":201},`+tc.sibling+`},`+
					`{"index":{"_index":"idx","_id":"2","status":201}}]}`), nil
			}}
			handler := &conflictRecordingHandler{}
			b, err := NewBulk(
				conflictTestConfig("http://es:9200", conflictRetryConfig()),
				func() {},
				map[string]*client.Client{"": esClientWithTransport(t, st)},
				handler,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			acked := false
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"v":1}`), nil),
					document.NewIndexActionWithIndexName("idx", []byte("2"), []byte(`{"v":2}`), nil),
				}
			}, func() { acked = true }, nil)

			if !acked {
				t.Fatal("expected batch Ack after handler processed item error")
			}
			if st.calls() != 1 {
				t.Fatalf("known 201 write with failing unknown sibling must not retry, got %d calls", st.calls())
			}
			if len(handler.success) != 1 || string(handler.success[0].ID) != "2" {
				t.Fatalf("expected healthy sibling item 2 to succeed, got %+v", handler.success)
			}
			if len(handler.conflicts) != 0 || len(handler.errors) != 1 || string(handler.errors[0].act.ID) != "1" {
				t.Fatalf("failing unknown sibling must surface as item 1 error: conflicts=%+v errors=%+v",
					handler.conflicts, handler.errors)
			}
		})
	}

	// Harmless unknown siblings next to a successful known operation stay successful.
	for _, raw := range []string{
		`{"":{},"index":{"_id":"1","status":201}}`,
		`{"meta":{},"index":{"_id":"1","status":201}}`,
		`{"index":{"_id":"1","status":201},"meta":"x"}`,
		`{"index":{"_id":"1","status":201},"unknown":{"status":200,"error":null}}`,
	} {
		if _, ok, inspectErr := inspectBulkItem([]byte(raw), 0); inspectErr != nil || ok {
			t.Fatalf("harmless unknown sibling must stay success (%s): ok=%v err=%v", raw, ok, inspectErr)
		}
	}
}

func TestBulkResponse_DuplicateStatusKeepsLastStatusForRetry(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		wantCalls   int
		wantSuccess int
		wantErrors  int
	}{
		{
			name:        "duplicate_status_500_then_503_retries",
			body:        `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":500,"status":503}}]}`,
			wantCalls:   2,
			wantSuccess: 1,
			wantErrors:  0,
		},
		{
			name:        "duplicate_status_503_then_200_terminal_error",
			body:        `{"errors":true,"items":[{"index":{"_index":"idx","_id":"1","status":503,"status":200}}]}`,
			wantCalls:   1,
			wantSuccess: 0,
			wantErrors:  1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &stubTransport{responder: func(call int) (*http.Response, error) {
				if call == 1 {
					return jsonResp(http.StatusOK, tc.body), nil
				}
				return jsonResp(http.StatusOK, `{"errors":false,"items":[{"index":{"_index":"idx","_id":"1","status":200}}]}`), nil
			}}
			handler := &conflictRecordingHandler{}
			b, err := NewBulk(
				conflictTestConfig("http://es:9200", conflictRetryConfig()),
				func() {},
				map[string]*client.Client{"": esClientWithTransport(t, st)},
				handler,
			)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", []document.ESActionDocument{
					document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{"v":1}`), nil),
				}
			}, func() {}, nil)

			if st.calls() != tc.wantCalls {
				t.Fatalf("expected %d bulk calls, got %d", tc.wantCalls, st.calls())
			}
			if len(handler.success) != tc.wantSuccess || len(handler.errors) != tc.wantErrors || len(handler.conflicts) != 0 {
				t.Fatalf("unexpected outcome: success=%d errors=%d conflicts=%d",
					len(handler.success), len(handler.errors), len(handler.conflicts))
			}
		})
	}
}
