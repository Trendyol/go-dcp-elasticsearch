package bulk

import (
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

func TestAppendActionJSON_ExternalAndUnconditionalWire(t *testing.T) {
	routing := "r1"
	phone := []byte(`{"name":"Phone"}`)

	cases := []struct {
		name     string
		typeName []byte
		act      document.ESActionDocument
		want     string
	}{
		{
			name: "index_plain",
			act:  document.NewIndexActionWithIndexName("products", []byte("42"), phone, nil),
			want: "{\"index\":{\"_index\":\"products\",\"_id\":\"42\"}}\n{\"name\":\"Phone\"}\n",
		},
		{
			name: "index_external_routing",
			act: document.NewIndexActionWithIndexName("products", []byte("42"), phone, &routing).
				WithExternalVersion(1720000000000000000),
			want: "{\"index\":{\"_index\":\"products\",\"_id\":\"42\",\"routing\":\"r1\",\"version\":1720000000000000000,\"version_type\":\"external\"}}\n{\"name\":\"Phone\"}\n",
		},
		{
			name: "delete_external",
			act: document.NewDeleteActionWithIndexName("products", []byte("42"), nil).
				WithExternalVersion(1720000000000000001),
			want: "{\"delete\":{\"_index\":\"products\",\"_id\":\"42\",\"version\":1720000000000000001,\"version_type\":\"external\"}}\n",
		},
		{
			name: "index_external_gte_routing",
			act: document.NewIndexActionWithIndexName("products", []byte("42"), phone, &routing).
				WithExternalGTEVersion(1720000000000000000),
			want: "{\"index\":{\"_index\":\"products\",\"_id\":\"42\",\"routing\":\"r1\",\"version\":1720000000000000000,\"version_type\":\"external_gte\"}}\n{\"name\":\"Phone\"}\n",
		},
		{
			name: "delete_external_gte",
			act: document.NewDeleteActionWithIndexName("products", []byte("42"), nil).
				WithExternalGTEVersion(1720000000000000001),
			want: "{\"delete\":{\"_index\":\"products\",\"_id\":\"42\",\"version\":1720000000000000001,\"version_type\":\"external_gte\"}}\n",
		},
		{
			name:     "index_external_legacy_type",
			typeName: []byte("_doc"),
			act: document.NewIndexActionWithIndexName("products", []byte("42"), phone, nil).
				WithExternalVersion(1720000000000000000),
			want: "{\"index\":{\"_index\":\"products\",\"_id\":\"42\",\"_type\":\"_doc\",\"version\":1720000000000000000,\"version_type\":\"external\"}}\n{\"name\":\"Phone\"}\n",
		},
		{
			name:     "delete_external_legacy_type",
			typeName: []byte("_doc"),
			act: document.NewDeleteActionWithIndexName("products", []byte("42"), nil).
				WithExternalVersion(1720000000000000001),
			want: "{\"delete\":{\"_index\":\"products\",\"_id\":\"42\",\"_type\":\"_doc\",\"version\":1720000000000000001,\"version_type\":\"external\"}}\n",
		},
		{
			name:     "index_external_gte_legacy_type_routing",
			typeName: []byte("_doc"),
			act: document.NewIndexActionWithIndexName("products", []byte("42"), phone, &routing).
				WithExternalGTEVersion(1720000000000000000),
			want: "{\"index\":{\"_index\":\"products\",\"_id\":\"42\",\"routing\":\"r1\",\"_type\":\"_doc\",\"version\":1720000000000000000,\"version_type\":\"external_gte\"}}\n{\"name\":\"Phone\"}\n",
		},
		{
			name:     "delete_external_gte_legacy_type",
			typeName: []byte("_doc"),
			act: document.NewDeleteActionWithIndexName("products", []byte("42"), nil).
				WithExternalGTEVersion(1720000000000000001),
			want: "{\"delete\":{\"_index\":\"products\",\"_id\":\"42\",\"_type\":\"_doc\",\"version\":1720000000000000001,\"version_type\":\"external_gte\"}}\n",
		},
		{
			name: "doc_update_plain",
			act:  document.NewDocUpdateActionWithIndexName([]byte("42"), []byte(`{"price":100}`), nil, "products", "product"),
			want: "{\"update\":{\"_index\":\"products\",\"_id\":\"42\"}}\n{\"doc\":{\"product\":{\"price\":100}}, \"doc_as_upsert\":true}\n",
		},
		{
			name: "script_update_plain",
			act:  document.NewScriptUpdateActionWithIndexName([]byte("42"), []byte(`{"source":"noop"}`), nil, "products"),
			want: "{\"update\":{\"_index\":\"products\",\"_id\":\"42\"}}\n{\"script\":{\"source\":\"noop\"},\"scripted_upsert\":true,\"upsert\":{}}\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			act := tc.act
			if got := string(appendActionJSON(nil, &act, tc.typeName)); got != tc.want {
				t.Fatalf("wire mismatch:\ngot:  %q\nwant: %q", got, tc.want)
			}
		})
	}

	// Invalid external-version attempts must never serialize as unconditional requests.
	invalidCAS := document.NewIndexActionWithIndexName("products", []byte("42"), phone, nil).
		WithExternalVersionFromCAS(0)
	if got := appendActionJSON(nil, &invalidCAS, nil); len(got) != 0 {
		t.Fatalf("invalid external version must not be serialized, got %q", got)
	}
	invalidCombo := document.NewDocUpdateActionWithIndexName([]byte("42"), []byte(`{"a":1}`), nil, "products", "p").
		WithExternalVersion(5)
	if got := appendActionJSON(nil, &invalidCombo, nil); len(got) != 0 {
		t.Fatalf("invalid external update combination must not be serialized, got %q", got)
	}
	invalidGTECAS := document.NewIndexActionWithIndexName("products", []byte("42"), phone, nil).
		WithExternalGTEVersionFromCAS(0)
	if got := appendActionJSON(nil, &invalidGTECAS, nil); len(got) != 0 {
		t.Fatalf("invalid gte external version must not be serialized, got %q", got)
	}
	invalidGTECombo := document.NewDocUpdateActionWithIndexName([]byte("42"), []byte(`{"a":1}`), nil, "products", "p").
		WithExternalGTEVersion(5)
	if got := appendActionJSON(nil, &invalidGTECombo, nil); len(got) != 0 {
		t.Fatalf("invalid gte external update combination must not be serialized, got %q", got)
	}
}

type recordingSinkHandler struct {
	mu       sync.Mutex
	onBefore func(ctx *elasticsearch.SinkResponseHandlerBulkContext)
	success  []document.ESActionDocument
	errors   []struct {
		act document.ESActionDocument
		err string
	}
}

func (h *recordingSinkHandler) OnInit(*elasticsearch.SinkResponseHandlerInitContext)      {}
func (h *recordingSinkHandler) OnAfterBulk(*elasticsearch.SinkResponseHandlerBulkContext) {}

func (h *recordingSinkHandler) OnBeforeBulk(ctx *elasticsearch.SinkResponseHandlerBulkContext) {
	if h.onBefore != nil {
		h.onBefore(ctx)
	}
}

func (h *recordingSinkHandler) OnSuccess(ctx *elasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.success = append(h.success, *ctx.Action)
	h.mu.Unlock()
}

func (h *recordingSinkHandler) OnError(ctx *elasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.errors = append(h.errors, struct {
		act document.ESActionDocument
		err string
	}{act: *ctx.Action, err: ctx.Err.Error()})
	h.mu.Unlock()
}

func TestEnqueueValidation_LocalIsolationAndAllInvalidPartition(t *testing.T) {
	for _, enableRetry := range []bool{false, true} {
		name := "no_retry"
		if enableRetry {
			name = "with_retry"
		}
		t.Run(name, func(t *testing.T) {
			var bulkCalls atomic.Int32
			var receivedBodies []string
			var bodyMu sync.Mutex

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				if strings.HasPrefix(r.URL.Path, "/_bulk") {
					bulkCalls.Add(1)
					bodyMu.Lock()
					receivedBodies = append(receivedBodies, string(raw))
					bodyMu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"errors":false}`))
					return
				}
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"result":"created"}`))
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
					CollectionIndexMapping: map[string]string{"_default": "products"},
					BatchSizeLimit:         100,
					BatchTickerDuration:    time.Hour,
					ConcurrentRequest:      1,
					MaxRetries:             1,
				},
			}
			if enableRetry {
				cfg.Elasticsearch.Retry = &config.Retry{Enabled: true, MaxRetries: 2, InitialInterval: time.Millisecond, MaxInterval: 5 * time.Millisecond}
			}
			cfg.ApplyDefaults()

			b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, handler)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()

			// Item 0: valid Index; Item 1: update + external version (locally invalid);
			// Item 2: CAS overflow (locally invalid); Item 3: valid external Index.
			badUpdateVer := document.NewIndexActionWithIndexName("products", []byte("bad-upd"), []byte(`{"doc":{"a":1}}`), nil).
				WithExternalVersion(9)
			badUpdateVer.Type = document.DocUpdate
			badCASOverflow := document.NewIndexActionWithIndexName("products", []byte("bad-cas"), []byte(`{"x":1}`), nil).
				WithExternalVersionFromCAS(1 << 63)

			batch := []document.ESActionDocument{
				document.NewIndexActionWithIndexName("products", []byte("ok-1"), []byte(`{"v":1}`), nil),
				badUpdateVer,
				badCASOverflow,
				document.NewIndexActionWithIndexName("products", []byte("ok-2"), []byte(`{"v":2}`), nil).
					WithExternalVersion(10),
			}
			acked := false
			b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
				return time.Now(), "_default", batch
			}, func() { acked = true }, nil)

			if !acked {
				t.Fatal("expected batch Ack after local error isolation with handler")
			}
			if bulkCalls.Load() != 1 {
				t.Fatalf("expected 1 _bulk call for valid siblings, got %d", bulkCalls.Load())
			}
			bodyMu.Lock()
			sent := receivedBodies[0]
			bodyMu.Unlock()
			if strings.Contains(sent, "bad-upd") || strings.Contains(sent, "bad-cas") {
				t.Fatalf("invalid items leaked onto wire: %s", sent)
			}
			if !strings.Contains(sent, `"_id":"ok-1"`) ||
				!strings.Contains(sent, `"_id":"ok-2","version":10,"version_type":"external"`) {
				t.Fatalf("valid siblings missing expected wire metadata: %s", sent)
			}
			if len(handler.success) != 2 ||
				string(handler.success[0].ID) != "ok-1" ||
				string(handler.success[1].ID) != "ok-2" {
				t.Fatalf("expected successes [ok-1, ok-2], got %+v", handler.success)
			}
			if len(handler.errors) != 2 ||
				string(handler.errors[0].act.ID) != "bad-upd" ||
				string(handler.errors[1].act.ID) != "bad-cas" {
				t.Fatalf("expected local errors [bad-upd, bad-cas], got %+v", handler.errors)
			}
		})
	}

	// All-invalid partition must send ZERO target _bulk calls while still writing rejections via
	// RejectionLogSinkResponseHandler. The completed partition is still counted in
	// bulk_request_total{result="error"} and bulk_request_size (before local validation), consistent
	// with prior local DocUpdate/ScriptUpdate rejection behavior.
	var targetBulkCalls atomic.Int32
	var rejectWrites atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/_bulk") {
			targetBulkCalls.Add(1)
		}
		if r.Method == http.MethodPost && strings.Contains(r.URL.Path, "cbes-rejects") {
			rejectWrites.Add(1)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"result":"created"}`))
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
			CollectionIndexMapping: map[string]string{"_default": "products"},
			BatchSizeLimit:         10,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			RejectionLog:           config.RejectionLog{Index: "cbes-rejects", IncludeSource: true},
		},
	}
	cfg.ApplyDefaults()

	rejHandler := elasticsearch.NewRejectionLogSinkResponseHandler()
	b, err := NewBulk(cfg, func() {}, map[string]*client.Client{"": es}, rejHandler)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	onlyInvalid := document.NewIndexActionWithIndexName("products", []byte("bad-only"), []byte(`{"k":"v"}`), nil).
		WithExternalVersionFromCAS(0)
	allInvalidAcked := false
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{onlyInvalid}
	}, func() { allInvalidAcked = true }, nil)

	if !allInvalidAcked {
		t.Fatal("expected batch Ack after RejectionLogSinkResponseHandler processed all-invalid partition")
	}
	if targetBulkCalls.Load() != 0 {
		t.Fatalf("expected 0 target _bulk calls on all-invalid partition, got %d", targetBulkCalls.Load())
	}
	if rejectWrites.Load() != 1 {
		t.Fatalf("expected 1 cbes-rejects write from RejectionLogSinkResponseHandler, got %d", rejectWrites.Load())
	}
	snap := b.SnapshotMetrics()
	if snap.BulkRequestSize != 1 || snap.BulkRequestByteSize != 0 {
		t.Fatalf("expected BulkRequestSize=1 and BulkRequestByteSize=0 (isolated invalid action), got size=%d bytes=%d",
			snap.BulkRequestSize, snap.BulkRequestByteSize)
	}
	if len(snap.ClusterRequests) != 1 || snap.ClusterRequests[0].Success != 0 || snap.ClusterRequests[0].Error != 1 {
		t.Fatalf("expected bulk_request_total success=0 error=1 for all-invalid partition, got %+v", snap.ClusterRequests)
	}
}

func TestRequiresOrderedFlush_EquivalenceMatrix(t *testing.T) {
	idx := document.NewIndexActionWithIndexName("idx", []byte("1"), []byte(`{}`), nil)
	del := document.NewDeleteActionWithIndexName("idx", []byte("1"), nil)
	upd := document.NewDocUpdateActionWithIndexName([]byte("1"), []byte(`{"a":1}`), nil, "idx", "doc")

	var zero document.ESActionDocument
	cases := []struct {
		name string
		act  *document.ESActionDocument
		want bool
	}{
		{"nil_action", nil, false},
		{"zero_value", &zero, false},
		{"plain_index", &idx, false},
		{"plain_delete", &del, false},
		{"plain_doc_update", &upd, false},
		{"plain_strict_policy", ptrAction(idx.WithConflictPolicy(document.ConflictPolicyStrict)), false},
		{"plain_inherit_policy", ptrAction(idx.WithConflictPolicy(document.ConflictPolicyInherit)), false},
		{"valid_external_index", ptrAction(idx.WithExternalVersion(10)), true},
		{"valid_external_delete", ptrAction(del.WithExternalVersion(10)), true},
		{"valid_external_gte_index", ptrAction(idx.WithExternalGTEVersion(10)), true},
		{"invalid_zero_version", ptrAction(idx.WithExternalVersion(0)), true},
		{"invalid_cas_zero", ptrAction(idx.WithExternalVersionFromCAS(0)), true},
		{"invalid_update_with_version", ptrAction(upd.WithExternalVersion(10)), true},
		{"invalid_plain_ignore_policy", ptrAction(idx.WithConflictPolicy(document.ConflictPolicyIgnore)), true},
		{"invalid_bogus_policy", ptrAction(idx.WithConflictPolicy(document.ConflictPolicy(255))), true},
		{"valid_then_invalid_version", ptrAction(idx.WithExternalVersion(10).WithExternalVersion(0)), true},
		{"valid_then_invalid_policy", ptrAction(idx.WithExternalVersion(10).WithConflictPolicy(document.ConflictPolicy(255))), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := requiresOrderedFlush(tc.act); got != tc.want {
				t.Fatalf("requiresOrderedFlush() = %v, want %v", got, tc.want)
			}
		})
	}
}

func ptrAction(act document.ESActionDocument) *document.ESActionDocument {
	return &act
}
