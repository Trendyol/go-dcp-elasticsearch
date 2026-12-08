package dcpelasticsearch

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
	"github.com/Trendyol/go-dcp/tracing"
	"github.com/couchbase/gocbcore/v10"
)

type recordingAcknowledger struct {
	mu      sync.Mutex
	acked   []uint64
	events  []string
	commits int
}

func (r *recordingAcknowledger) Ack(token *models.AckToken) {
	_, off, _, ok := token.Consume()
	if !ok {
		return
	}
	r.mu.Lock()
	r.acked = append(r.acked, off.SeqNo)
	r.events = append(r.events, "ack")
	r.mu.Unlock()
}

func (r *recordingAcknowledger) Commit() {
	r.mu.Lock()
	r.commits++
	r.events = append(r.events, "commit")
	r.mu.Unlock()
}

func (r *recordingAcknowledger) snapshot() ([]uint64, int, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	a := append([]uint64(nil), r.acked...)
	e := append([]string(nil), r.events...)
	return a, r.commits, e
}

type recordingSinkHandler struct {
	mu          sync.Mutex
	beforeCount int
	afterCount  int
	successes   []*document.ESActionDocument
	errors      []*document.ESActionDocument
}

func (h *recordingSinkHandler) OnInit(_ *dcpElasticsearch.SinkResponseHandlerInitContext) {}
func (h *recordingSinkHandler) OnBeforeBulk(_ *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	h.mu.Lock()
	h.beforeCount++
	h.mu.Unlock()
}

func (h *recordingSinkHandler) OnAfterBulk(_ *dcpElasticsearch.SinkResponseHandlerBulkContext) {
	h.mu.Lock()
	h.afterCount++
	h.mu.Unlock()
}

func (h *recordingSinkHandler) OnSuccess(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.successes = append(h.successes, ctx.Action)
	h.mu.Unlock()
}

func (h *recordingSinkHandler) OnError(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.errors = append(h.errors, ctx.Action)
	h.mu.Unlock()
}

func newTestESServer(t *testing.T, handler func(body string, w http.ResponseWriter)) *client.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		raw, _ := io.ReadAll(r.Body)
		handler(string(raw), w)
	}))
	t.Cleanup(srv.Close)

	es, err := client.NewClient(client.Config{
		Addresses:    []string{srv.URL},
		DisableRetry: true,
	})
	if err != nil {
		t.Fatalf("failed to create es client: %v", err)
	}
	t.Cleanup(es.Close)
	return es
}

func newTestBulkAndConnector(
	t *testing.T,
	es *client.Client,
	ack *recordingAcknowledger,
	batchSizeLimit int,
	checkpointType string,
	sink dcpElasticsearch.SinkResponseHandler,
) *connector {
	t.Helper()
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                   []string{"http://localhost:9200"},
			CollectionIndexMapping: map[string]string{"_default": "idx-default", "orders": "idx-orders"},
			BatchSizeLimit:         batchSizeLimit,
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      1,
			MaxRetries:             1,
		},
	}
	cfg.Dcp.Checkpoint.Type = checkpointType
	cfg.ApplyDefaults()
	b, err := bulk.NewBulk(cfg, ack.Commit, map[string]*client.Client{"": es}, sink)
	if err != nil {
		t.Fatalf("NewBulk failed: %v", err)
	}
	t.Cleanup(b.Close)

	conn := &connector{
		mapper:              DefaultMapper,
		config:              cfg,
		bulk:                b,
		esClient:            es,
		sinkResponseHandler: sink,
	}
	conn.tracerComponent.Store(tracing.NewTracerComponent())
	return conn
}

func makeMutationEvent(vbID uint16, seqNo uint64, col, key, val string) *models.MutationEvent {
	return &models.MutationEvent{
		DcpMutation: gocbcore.DcpMutation{
			VbID:  vbID,
			SeqNo: seqNo,
			Key:   []byte(key),
			Value: []byte(val),
			Cas:   100 + seqNo,
			RevNo: 1,
		},
		EventTime:      time.Now(),
		Offset:         models.EventOffset{SeqNo: seqNo, VbUUID: 42},
		CollectionName: col,
	}
}

func makeDeletionEvent(vbID uint16, seqNo uint64, col, key string) *models.DeletionEvent {
	return &models.DeletionEvent{
		DcpDeletion: gocbcore.DcpDeletion{
			VbID:  vbID,
			SeqNo: seqNo,
			Key:   []byte(key),
			Cas:   200 + seqNo,
			RevNo: 2,
		},
		EventTime:      time.Now(),
		Offset:         models.EventOffset{SeqNo: seqNo, VbUUID: 42},
		CollectionName: col,
	}
}

func makeExpirationEvent(vbID uint16, seqNo uint64, col, key string) *models.ExpirationEvent {
	return &models.ExpirationEvent{
		DcpExpiration: gocbcore.DcpExpiration{
			VbID:  vbID,
			SeqNo: seqNo,
			Key:   []byte(key),
			Cas:   300 + seqNo,
			RevNo: 3,
		},
		EventTime:      time.Now(),
		Offset:         models.EventOffset{SeqNo: seqNo, VbUUID: 42},
		CollectionName: col,
	}
}

func TestConnector_HandleBatch_AtLeastOnceOrderingAndContracts(t *testing.T) {
	for _, tc := range []struct {
		name           string
		checkpointType string
		wantCommits    int
		wantOrder      string
	}{
		{name: "default_auto", checkpointType: "", wantCommits: 0, wantOrder: "bulk,ack,ack,ack"},
		{name: "explicit_auto", checkpointType: "auto", wantCommits: 0, wantOrder: "bulk,ack,ack,ack"},
		{name: "manual", checkpointType: "manual", wantCommits: 1, wantOrder: "bulk,ack,ack,ack,commit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ack := &recordingAcknowledger{}
			var bulkBodies []string
			var ackedDuringBulk int

			es := newTestESServer(t, func(body string, w http.ResponseWriter) {
				acked, _, _ := ack.snapshot()
				ackedDuringBulk = len(acked)
				ack.mu.Lock()
				ack.events = append(ack.events, "bulk")
				ack.mu.Unlock()
				bulkBodies = append(bulkBodies, body)
				_, _ = w.Write([]byte(`{"errors":false}`))
			})

			conn := newTestBulkAndConnector(t, es, ack, 10, tc.checkpointType, nil)

			var seenTraceOK int
			conn.mapper = func(event couchbase.Event) []document.ESActionDocument {
				// Verify legacy contract: ListenerTrace is always non-nil and safe to derive child traces.
				child := event.ListenerTrace.CreateChildTrace("map", nil)
				defer child.Finish()
				seenTraceOK++
				if event.IsMutated {
					return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
				}
				return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
			}

			bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 3, AutoAck: false}, conn.handleBatch)
			bc.SetAcknowledger(ack)

			mut := makeMutationEvent(1, 10, "orders", "k1", `{"v":1}`)
			del := makeDeletionEvent(1, 11, "orders", "k2")
			exp := makeExpirationEvent(1, 12, "_default", "k3")

			if bc.OnMutation(mut) {
				t.Fatal("expected deferred ack from BatchConsumer.OnMutation")
			}
			// Mutate borrowed buffers immediately to ensure BatchConsumer's owned arena protects them.
			copy(mut.Key, "XX")
			copy(mut.Value, `{"v":9}`)

			if bc.OnDeletion(del) {
				t.Fatal("expected deferred ack from BatchConsumer.OnDeletion")
			}
			if bc.OnExpiration(exp) {
				t.Fatal("expected deferred ack from BatchConsumer.OnExpiration")
			}

			if ackedDuringBulk != 0 {
				t.Fatalf("events were acked before Elasticsearch bulk finished: %d", ackedDuringBulk)
			}
			if seenTraceOK != 3 || len(bulkBodies) != 1 {
				t.Fatalf("expected 3 traced events in 1 bulk request, got traces=%d bulks=%d", seenTraceOK, len(bulkBodies))
			}
			if !strings.Contains(bulkBodies[0], `"_index":"idx-orders","_id":"k1"`) ||
				!strings.Contains(bulkBodies[0], `{"v":1}`) ||
				!strings.Contains(bulkBodies[0], `"delete":{"_index":"idx-orders","_id":"k2"`) ||
				!strings.Contains(bulkBodies[0], `"delete":{"_index":"idx-default","_id":"k3"`) {
				t.Fatalf("unexpected bulk payload:\n%s", bulkBodies[0])
			}

			acked, commits, order := ack.snapshot()
			if len(acked) != 3 || acked[0] != 10 || acked[1] != 11 || acked[2] != 12 {
				t.Fatalf("unexpected acked seqNos: %v", acked)
			}
			if commits != tc.wantCommits {
				t.Fatalf("expected %d commits, got %d", tc.wantCommits, commits)
			}
			if gotOrder := strings.Join(order, ","); gotOrder != tc.wantOrder {
				t.Fatalf("event order = %s, want %s", gotOrder, tc.wantOrder)
			}
		})
	}
}

func TestConnector_HandleBatch_FailureDoesNotAckWithoutSinkHandler(t *testing.T) {
	ack := &recordingAcknowledger{}
	es := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	})

	conn := newTestBulkAndConnector(t, es, ack, 2, "manual", nil)
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 1, AutoAck: false}, conn.handleBatch)
	bc.SetAcknowledger(ack)

	var panicked any
	func() {
		defer func() { panicked = recover() }()
		bc.OnMutation(makeMutationEvent(0, 7, "_default", "k1", `{"a":1}`))
	}()
	if panicked == nil {
		t.Fatal("expected panic on bulk failure without SinkResponseHandler")
	}

	acked, commits, _ := ack.snapshot()
	if len(acked) != 0 || commits != 0 {
		t.Fatalf("expected 0 acks and 0 commits on failure, got acked=%v commits=%d", acked, commits)
	}
}

func TestConnector_HandleBatch_SinkHandlerReceivesOwnedActionOnError(t *testing.T) {
	ack := &recordingAcknowledger{}
	sink := &recordingSinkHandler{}
	es := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"errors":true,"items":[{"index":{"_index":"idx-default","_id":"bad",` +
			`"status":400,"error":{"type":"mapper_parsing_exception"}}}]}`))
	})

	conn := newTestBulkAndConnector(t, es, ack, 5, "manual", sink)
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 1, AutoAck: false}, conn.handleBatch)
	bc.SetAcknowledger(ack)

	bc.OnMutation(makeMutationEvent(0, 99, "_default", "bad", `{"bad":true}`))

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if sink.beforeCount != 1 || sink.afterCount != 1 || len(sink.errors) != 1 {
		t.Fatalf("unexpected sink callbacks: before=%d after=%d errors=%d", sink.beforeCount, sink.afterCount, len(sink.errors))
	}
	if string(sink.errors[0].ID) != "bad" || string(sink.errors[0].Source) != `{"bad":true}` {
		t.Fatalf("unexpected action in OnError: id=%q source=%q", sink.errors[0].ID, sink.errors[0].Source)
	}
	acked, commits, _ := ack.snapshot()
	if len(acked) != 1 || acked[0] != 99 || commits != 1 {
		t.Fatalf("expected ack+commit when SinkResponseHandler handles error, got acked=%v commits=%d", acked, commits)
	}
}

func TestConnector_HandleBatch_SkippedEventsAndFanOutChunking(t *testing.T) {
	ack := &recordingAcknowledger{}
	var requests atomic.Int32
	es := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		requests.Add(1)
		_, _ = w.Write([]byte(`{"errors":false}`))
	})

	conn := newTestBulkAndConnector(t, es, ack, 2, "manual", nil)
	conn.mapper = func(_ couchbase.Event) []document.ESActionDocument { return nil }

	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, AutoAck: false}, conn.handleBatch)
	bc.SetAcknowledger(ack)
	bc.OnMutation(makeMutationEvent(0, 1, "_default", "s1", `{}`))
	bc.OnMutation(makeMutationEvent(0, 2, "_default", "s2", `{}`))
	if requests.Load() != 0 {
		t.Fatalf("expected 0 ES requests for skipped events, got %d", requests.Load())
	}
	acked, commits, _ := ack.snapshot()
	if len(acked) != 2 || commits != 1 {
		t.Fatalf("expected 2 acks and 1 commit for skipped batch, got acked=%v commits=%d", acked, commits)
	}

	// Fan-out: 1 event produces 5 actions with BatchSizeLimit=2 -> 3 ES bulk requests.
	conn.mapper = func(event couchbase.Event) []document.ESActionDocument {
		out := make([]document.ESActionDocument, 5)
		for i := range out {
			out[i] = document.NewIndexAction([]byte{byte('a' + i)}, event.Value, nil)
		}
		return out
	}
	bc2 := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 1, AutoAck: false}, conn.handleBatch)
	bc2.SetAcknowledger(ack)
	bc2.OnMutation(makeMutationEvent(0, 3, "_default", "big", `{"ok":true}`))
	if requests.Load() != 3 {
		t.Fatalf("expected 3 chunked bulk requests, got %d", requests.Load())
	}
}

func TestConnector_BatchMapperAndCheckpointModeLifecycle(t *testing.T) {
	t.Run("auto_mode_never_calls_commit", func(t *testing.T) {
		ack := &recordingAcknowledger{}
		var bodies []string
		es := newTestESServer(t, func(body string, w http.ResponseWriter) {
			bodies = append(bodies, body)
			_, _ = w.Write([]byte(`{"errors":false}`))
		})

		conn := newTestBulkAndConnector(t, es, ack, 10, "", nil)
		conn.mapper = nil
		conn.batchMapper = func(batch *models.Batch) [][]document.ESActionDocument {
			// Return shorter outer slice (index 2 implicitly skipped) and nil for index 1.
			return [][]document.ESActionDocument{
				{document.NewIndexAction(batch.Items[0].Key, batch.Items[0].Value, nil)},
				nil,
			}
		}

		bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 3, AutoAck: false}, conn.handleBatch)
		bc.SetAcknowledger(ack)
		handler := bc.WrapEventHandler(&DcpEventHandler{bulk: conn.bulk})

		bc.OnMutation(makeMutationEvent(2, 20, "orders", "keep", `{"k":1}`))
		bc.OnMutation(makeMutationEvent(2, 21, "orders", "skip1", `{"k":2}`))
		bc.OnMutation(makeMutationEvent(2, 22, "orders", "skip2", `{"k":3}`))

		if len(bodies) != 1 || !strings.Contains(bodies[0], `"_id":"keep"`) || strings.Contains(bodies[0], "skip") {
			t.Fatalf("unexpected BatchMapper bulk body: %v", bodies)
		}
		acked, commits, _ := ack.snapshot()
		if len(acked) != 3 || commits != 0 {
			t.Fatalf("expected 3 acks and 0 commits in auto mode, got acked=%v commits=%d", acked, commits)
		}

		// Rebalance and stop hooks leave checkpoint saving to go-dcp in auto mode.
		handler.BeforeRebalanceStart()
		handler.BeforeStreamStop()
		bc.OnMutation(makeMutationEvent(2, 23, "orders", "straggler", `{"s":1}`))
		bc.FlushBeforeCheckpoint()
		handler.BeforeStreamStart()
		acked, commits, _ = ack.snapshot()
		if len(acked) != 4 || commits != 0 {
			t.Fatalf("expected 4 acks and 0 commits across lifecycle hooks in auto mode, got acked=%v commits=%d", acked, commits)
		}
	})

	t.Run("manual_mode_commits_every_flushed_batch", func(t *testing.T) {
		ack := &recordingAcknowledger{}
		es := newTestESServer(t, func(_ string, w http.ResponseWriter) {
			_, _ = w.Write([]byte(`{"errors":false}`))
		})

		conn := newTestBulkAndConnector(t, es, ack, 10, "manual", nil)
		bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 2, AutoAck: false}, conn.handleBatch)
		bc.SetAcknowledger(ack)
		handler := bc.WrapEventHandler(&DcpEventHandler{bulk: conn.bulk})

		bc.OnMutation(makeMutationEvent(2, 30, "orders", "m1", `{"k":1}`))
		bc.OnMutation(makeMutationEvent(2, 31, "orders", "m2", `{"k":2}`))
		acked, commits, _ := ack.snapshot()
		if len(acked) != 2 || commits != 1 {
			t.Fatalf("expected immediate commit in manual mode, got acked=%v commits=%d", acked, commits)
		}

		handler.BeforeStreamStop()
		bc.OnMutation(makeMutationEvent(2, 32, "orders", "straggler", `{"s":1}`))
		bc.FlushBeforeCheckpoint()
		acked, commits, _ = ack.snapshot()
		if len(acked) != 3 || commits != 2 {
			t.Fatalf("expected straggler commit in manual mode, got acked=%v commits=%d", acked, commits)
		}
	})
}

func TestConnector_BatchConsumerRebalanceDiscard(t *testing.T) {
	ack := &recordingAcknowledger{}
	var bodies []string
	es := newTestESServer(t, func(body string, w http.ResponseWriter) {
		bodies = append(bodies, body)
		_, _ = w.Write([]byte(`{"errors":false}`))
	})

	conn := newTestBulkAndConnector(t, es, ack, 10, "", nil)
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 10, AutoAck: false}, conn.handleBatch)
	bc.SetAcknowledger(ack)

	// Incremental rebalance: drop vbID 2 while keeping vbID 1.
	bc.OnMutation(makeMutationEvent(1, 10, "orders", "keep", `{"ok":1}`))
	bc.OnDeletion(makeDeletionEvent(2, 11, "orders", "drop"))
	bc.DiscardVBuckets([]uint16{2})
	bc.FlushBeforeCheckpoint()

	if len(bodies) != 1 || !strings.Contains(bodies[0], `"_id":"keep"`) || strings.Contains(bodies[0], "drop") {
		t.Fatalf("unexpected flushed body after DiscardVBuckets: %v", bodies)
	}
	acked, commits, _ := ack.snapshot()
	if len(acked) != 1 || acked[0] != 10 || commits != 0 {
		t.Fatalf("expected only surviving vbID 1 seqNo 10 acked with 0 manual commits in auto mode, got acked=%v commits=%d", acked, commits)
	}

	// Forced-full rebalance discard drops buffered events without ES flush or ack.
	bc.OnMutation(makeMutationEvent(1, 12, "orders", "stale", `{}`))
	bc.DiscardAllBuffered()
	bc.FlushBeforeCheckpoint()
	if len(bodies) != 1 {
		t.Fatalf("expected no ES request after DiscardAllBuffered, got %d", len(bodies))
	}
	acked, _, _ = ack.snapshot()
	if len(acked) != 1 {
		t.Fatalf("expected stale event unacked after DiscardAllBuffered, got %v", acked)
	}
}

func TestBulk_StartLoopsExitCleanlyOnIdempotentClose(t *testing.T) {
	ack := &recordingAcknowledger{}
	es := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		_, _ = w.Write([]byte(`{"errors":false}`))
	})

	conn := newTestBulkAndConnector(t, es, ack, 10, "manual", nil)

	done := make(chan struct{})
	go func() {
		defer close(done)
		conn.bulk.StartBulk()
	}()

	// All-skipped batch commits immediately in manual mode.
	conn.bulk.ProcessBatch(
		1,
		func(_ int) (time.Time, string, []document.ESActionDocument) { return time.Now(), "_default", nil },
		func() {},
		nil,
	)
	if _, commits, _ := ack.snapshot(); commits != 1 {
		t.Fatalf("expected 1 synchronous commit in manual mode, got %d", commits)
	}

	conn.bulk.Close()
	conn.bulk.Close() // idempotent
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("StartBulk did not exit after Close")
	}

	// Lazy StartBulk returns immediately after Close without leaking a ticker.
	conn.bulk.StartBulk()
}

func TestBuilderContractsAndURLRedaction(t *testing.T) {
	b := NewConnectorBuilder(config.Config{}).SetMapper(nil)
	if _, err := b.Build(); err == nil || !strings.Contains(err.Error(), "mapper cannot be nil") {
		t.Fatalf("expected nil mapper error, got %v", err)
	}

	// Last Set*Mapper call wins cleanly.
	bm := func(_ *models.Batch) [][]document.ESActionDocument { return nil }
	b2 := NewConnectorBuilder(config.Config{}).SetBatchMapper(bm)
	if b2.batchMapper == nil || b2.mapper != nil {
		t.Fatal("expected SetBatchMapper to clear prior mapper")
	}
	b2.SetMapper(DefaultMapper)
	if b2.mapper == nil || b2.batchMapper != nil {
		t.Fatal("expected SetMapper to clear prior batchMapper")
	}

	// printElasticsearchClusterBlock masks both Password and URL userinfo/query tokens.
	var logBuf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	defer logger.Set(slog.Default())

	printElasticsearchClusterBlock("default", config.Elasticsearch{
		Urls:     []string{"https://esuser:supersecret@es.local:9200?token=qsecret"},
		Password: "rawpassword",
	})
	logged := logBuf.String()
	for _, secret := range []string{"supersecret", "qsecret", "rawpassword"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("secret %q leaked in logged config: %s", secret, logged)
		}
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(logged)), &parsed); err != nil {
		t.Fatalf("expected valid json log entry: %v", err)
	}
}
