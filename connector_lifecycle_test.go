package dcpelasticsearch

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/models"
)

func TestYAMLConfig_ASTEnvExpansion(t *testing.T) {
	t.Setenv("ES_SIZE", "250")
	t.Setenv("ES_COMP", "true")
	t.Setenv("ES_TICK", "2s")
	t.Setenv("ES_PASS_INJECT", "p@ss: \"quote\"\nmaxRetries: 999 # comment")
	t.Setenv("ES_NULL_STR", "null")
	t.Setenv("ES_CHAIN_1", "${ES_CHAIN_2}")
	t.Setenv("ES_CHAIN_2", "SECOND_ORDER_SECRET")
	t.Setenv("ES_COMMENT_INJECT", "ignored\nusername: evil")
	t.Setenv("ES_CLUSTER_KEY", "analytics")
	t.Setenv("ES_EMPTY", "")
	t.Setenv("ES_MERGE", "<<")
	t.Setenv("ES_GOOD", "ok")
	t.Setenv("ES_TAGGED_INT", "42")

	yamlPath := filepath.Join(t.TempDir(), "config.yml")
	content := `
# comment with ${ES_COMMENT_INJECT}
elasticsearch:
  urls:
    - "http://localhost:9200"
  username: "${ES_CHAIN_1}"
  password: "${ES_PASS_INJECT}"
  typeName: ${ES_NULL_STR}
  batchSizeLimit: !!int ${ES_TAGGED_INT}
  concurrentRequest: ${ES_SIZE}
  compressionEnabled: ${ES_COMP}
  batchTickerDuration: ${ES_TICK}
  collectionIndexMapping:
    "${ES_MERGE}": idx-merge
    empty: ${ES_EMPTY}
    nested: prefix${bad_${ES_GOOD}
  clusters:
    "${ES_CLUSTER_KEY}":
      urls:
        - "http://localhost:9201"
`
	if err := os.WriteFile(yamlPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := newConnectorConfigFromPath(yamlPath)
	if err != nil {
		t.Fatalf("unexpected YAML decode error: %v", err)
	}
	if cfg.Elasticsearch.BatchSizeLimit != 42 || cfg.Elasticsearch.ConcurrentRequest != 250 ||
		!cfg.Elasticsearch.CompressionEnabled || cfg.Elasticsearch.BatchTickerDuration != 2*time.Second {
		t.Fatalf("typed/tagged env vars failed to decode: size=%d conc=%d comp=%t tick=%v",
			cfg.Elasticsearch.BatchSizeLimit, cfg.Elasticsearch.ConcurrentRequest,
			cfg.Elasticsearch.CompressionEnabled, cfg.Elasticsearch.BatchTickerDuration)
	}
	if cfg.Elasticsearch.CollectionIndexMapping["<<"] != "idx-merge" {
		t.Fatalf("merge key literal was altered: %+v", cfg.Elasticsearch.CollectionIndexMapping)
	}
	if v, ok := cfg.Elasticsearch.CollectionIndexMapping["empty"]; !ok || v != "" {
		t.Fatalf("empty env var must stay empty string, got ok=%t v=%q", ok, v)
	}
	if cfg.Elasticsearch.CollectionIndexMapping["nested"] != "prefix${bad_ok" {
		t.Fatalf("non-greedy nested placeholder mismatch: %q", cfg.Elasticsearch.CollectionIndexMapping["nested"])
	}
	if cfg.Elasticsearch.MaxRetries != 0 {
		t.Fatalf("YAML injection mutated maxRetries to %d", cfg.Elasticsearch.MaxRetries)
	}
	if cfg.Elasticsearch.Password != "p@ss: \"quote\"\nmaxRetries: 999 # comment" {
		t.Fatalf("password altered: %q", cfg.Elasticsearch.Password)
	}
	if cfg.Elasticsearch.TypeName != "null" {
		t.Fatalf("null literal should stay literal string, got %q", cfg.Elasticsearch.TypeName)
	}
	if cfg.Elasticsearch.Username != "${ES_CHAIN_2}" {
		t.Fatalf("second-order env expansion occurred: %q", cfg.Elasticsearch.Username)
	}
	if len(cfg.Elasticsearch.Clusters) != 1 || len(cfg.Elasticsearch.Clusters["analytics"].Urls) != 1 {
		t.Fatalf("expected single expanded cluster key, got %+v", cfg.Elasticsearch.Clusters)
	}
}

func TestPrintElasticsearchClusterBlock_RedactsTLSAndNoPanic(t *testing.T) {
	var buf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&buf, nil)))
	defer logger.Set(slog.Default())

	es := config.Elasticsearch{
		Urls:     []string{"https://user:urlpw@es.local:9200?api_key=tok"},
		Password: "pw",
		TLS: &config.TLS{
			CaCert: []byte("RAW-CA"),
			Cert:   []byte("RAW-CERT"),
			Key:    []byte("RAW-KEY"),
		},
	}
	printElasticsearchClusterBlock("default", es)
	out := buf.String()
	for _, secret := range []string{"RAW-CA", "RAW-CERT", "RAW-KEY", "urlpw", "tok", `"pw"`} {
		if strings.Contains(out, secret) {
			t.Fatalf("startup log leaked secret %q: %s", secret, out)
		}
	}
	if string(es.TLS.Key) != "RAW-KEY" {
		t.Fatal("printElasticsearchClusterBlock mutated original TLS.Key")
	}

	// Unmarshalable BatchByteSizeLimit logs error without panicking.
	es.BatchByteSizeLimit = math.NaN()
	printElasticsearchClusterBlock("default", es)
}

type blockingCloseDcp struct {
	stubDcp
	releaseClose chan struct{}
}

func (b *blockingCloseDcp) Close() {
	b.closed.Add(1)
	<-b.releaseClose
}

func TestConnector_LifecycleAndBoundedShutdown(t *testing.T) {
	// Nil receiver safety.
	var nilConn *connector
	nilConn.Start()
	nilConn.Close()
	if nilConn.GetDcpClient() != nil {
		t.Fatal("expected nil client on nil connector")
	}

	// Double Start, Start-after-Close, and double Close are idempotent.
	sdReady := make(chan struct{})
	close(sdReady)
	sd2 := &stubDcp{ready: sdReady}

	es, err := client.NewClient(client.Config{Addresses: []string{"http://127.0.0.1:9200"}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{}
	b, err := bulk.NewBulk(cfg, sd2.Commit, map[string]*client.Client{"": es}, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn := &connector{dcp: sd2, config: cfg, bulk: b, esClient: es, esClients: map[string]*client.Client{"": es}}
	conn.Start()
	conn.Start()
	conn.Close()
	conn.Close()
	conn.Start()
	if sd2.started.Load() != 1 || sd2.closed.Load() != 1 {
		t.Fatalf("expected Start=1 Close=1, got %d/%d", sd2.started.Load(), sd2.closed.Load())
	}

	// Bounded shutdown timer closes ES clients if dcp.Close() stalls.
	release := make(chan struct{})
	bd := &blockingCloseDcp{releaseClose: release}
	esSlow, err := client.NewClient(client.Config{Addresses: []string{"http://127.0.0.1:9200"}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	bSlow, err := bulk.NewBulk(&config.Config{}, nil, map[string]*client.Client{"": esSlow}, nil)
	if err != nil {
		t.Fatal(err)
	}
	slowConn := &connector{
		dcp:                  bd,
		bulk:                 bSlow,
		esClient:             esSlow,
		esClients:            map[string]*client.Client{"": esSlow},
		shutdownDrainTimeout: 30 * time.Millisecond,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		slowConn.Close()
	}()
	time.Sleep(80 * time.Millisecond)
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after unblock")
	}
}

func TestDcpEventHandler_NilGuardsRebalanceAndNoPanicOnFatalDrain(t *testing.T) {
	var nilH *DcpEventHandler
	nilH.BeforeRebalanceStart()
	nilH.AfterRebalanceStart()
	nilH.BeforeRebalanceEnd()
	nilH.AfterRebalanceEnd()
	nilH.BeforeStreamStart()
	nilH.BeforeStreamStop()
	(&DcpEventHandler{}).BeforeStreamStop()

	// Async 500 error in pipeline must NOT re-panic in BeforeStreamStop or trigger commit.
	var commits atomic.Int32
	c := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	})

	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		},
	}
	cfg.Dcp.Checkpoint.Type = "manual"
	b, err := bulk.NewBulk(cfg, func() { commits.Add(1) }, map[string]*client.Client{"": c}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", DefaultMapper(couchbase.Event{IsMutated: true, Key: []byte("k"), Value: []byte(`{}`)})
	}, nil, nil)

	eh := &DcpEventHandler{bulk: b}
	eh.BeforeStreamStop() // must not panic
	if commits.Load() != 0 {
		t.Fatalf("expected 0 commits after fatal async error, got %d", commits.Load())
	}
	// Fatal error must stay latched after BeforeStreamStop (so connector.Start can re-panic).
	if fatal := b.TakeFatalErr(); fatal == nil {
		t.Fatal("expected fatal async error to remain latched after BeforeStreamStop")
	}

	// Rebalance hooks must re-panic latched non-cancellation fatal errors while active.
	eh.BeforeStreamStart()
	b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", DefaultMapper(couchbase.Event{IsMutated: true, Key: []byte("k2"), Value: []byte(`{}`)})
	}, nil, nil)
	panicked := false
	func() {
		defer func() {
			if recover() != nil {
				panicked = true
			}
		}()
		eh.BeforeRebalanceStart()
	}()
	if !panicked {
		t.Fatal("expected BeforeRebalanceStart to re-panic latched fatal async error")
	}
}

func TestConnector_ShutdownHookArmsTimerAndBatchMapperIsolationAndStartRePanicsFatal(t *testing.T) {
	// batchMapper reslicing, mutating items, or calling view.Ack()/view.Commit() early
	// must not break original batch Ack after ES bulk completes.
	ack := &recordingAcknowledger{}
	var ackedDuringBulk int
	stOK := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		a, _, _ := ack.snapshot()
		ackedDuringBulk = len(a)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"errors":false}`))
	})
	conn := newTestBulkAndConnector(t, stOK, ack, 10, "manual", nil)
	conn.mapper = nil
	conn.batchMapper = func(view *models.Batch) [][]document.ESActionDocument {
		out := make([][]document.ESActionDocument, len(view.Items))
		for i := range view.Items {
			out[i] = []document.ESActionDocument{document.NewIndexAction(view.Items[i].Key, []byte(`{}`), nil)}
		}
		view.Ack()
		view.Commit()
		view.Items[0].CollectionName = "corrupted"
		view.Items = nil
		return out
	}
	bc := models.NewBatchConsumer(models.BatchConfig{MaxEvents: 10, AutoAck: false}, conn.handleBatch)
	bc.SetAcknowledger(ack)
	mut := makeMutationEvent(1, 7, "_default", "k1", `{"v":1}`)
	bc.OnMutation(mut)
	if err := bc.Flush(); err != nil {
		t.Fatal(err)
	}
	ackedSeqs, commits, _ := ack.snapshot()
	if ackedDuringBulk != 0 {
		t.Fatalf("premature view.Ack() inside batchMapper acked %d items before ES flush", ackedDuringBulk)
	}
	if len(ackedSeqs) != 1 || ackedSeqs[0] != 7 || commits != 1 {
		t.Fatalf("expected original batch acked once (seq 7) and committed once, got seqs=%v commits=%d", ackedSeqs, commits)
	}

	// shutdownHookCollector arms drain timer even without caller calling connector.Close().
	cFail := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"boom"}`))
	})
	bHook, err := bulk.NewBulk(&config.Config{
		Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		},
	}, nil, map[string]*client.Client{"": cFail}, nil)
	if err != nil {
		t.Fatal(err)
	}
	hookConn := &connector{
		dcp:                  &stubDcp{},
		bulk:                 bHook,
		esClients:            map[string]*client.Client{"": cFail},
		shutdownDrainTimeout: 30 * time.Millisecond,
	}
	hc := &shutdownHookCollector{onClose: hookConn.beginShutdown}
	hc.Close()
	if !bHook.IsStopping() {
		t.Fatal("expected beginShutdown to set stopping=true before stream stop")
	}
	time.Sleep(80 * time.Millisecond)
	if !bHook.IsClosed() {
		t.Fatal("expected armed drainTimer to cancel bulk after timeout")
	}
	hookConn.stopShutdownDrainTimer()
	bHook.Close()

	// connector.Start() re-panics a latched fatal async error after dcp.Start() returns (finite mode).
	cFail2 := newTestESServer(t, func(_ string, w http.ResponseWriter) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"finite-boom"}`))
	})
	bFin, err := bulk.NewBulk(&config.Config{
		Elasticsearch: config.Elasticsearch{
			BatchSizeLimit:         10,
			BatchByteSizeLimit:     "10mb",
			BatchTickerDuration:    time.Hour,
			ConcurrentRequest:      2,
			MaxRetries:             1,
			CollectionIndexMapping: map[string]string{"_default": "idx"},
		},
	}, nil, map[string]*client.Client{"": cFail2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bFin.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
		return time.Now(), "_default", []document.ESActionDocument{document.NewIndexAction([]byte("f1"), []byte(`{}`), nil)}
	}, nil, nil)
	(&DcpEventHandler{bulk: bFin}).BeforeStreamStop()
	finReady := make(chan struct{})
	close(finReady)
	finConn := &connector{
		dcp:       &stubDcp{ready: finReady},
		bulk:      bFin,
		esClients: map[string]*client.Client{"": cFail2},
	}
	finPanicked := false
	func() {
		defer func() {
			if recover() != nil {
				finPanicked = true
			}
		}()
		finConn.Start()
	}()
	if !finPanicked {
		t.Fatal("expected connector.Start() to re-panic latched fatal bulk error on normal exit")
	}

	// BeforeStreamStart must NOT clear stopping/forceCommit once shutdown has begun.
	var shutting atomic.Bool
	shutting.Store(true)
	bShut, err := bulk.NewBulk(&config.Config{}, nil, map[string]*client.Client{"": stOK}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer bShut.Close()
	bShut.MarkShuttingDown()
	ehShut := &DcpEventHandler{bulk: bShut, isShuttingDown: shutting.Load}
	ehShut.BeforeStreamStart()
	ehShut.AfterRebalanceEnd()
	if !bShut.IsStopping() || !bShut.IsShuttingDown() {
		t.Fatal("lifecycle hooks cleared shutdown/stopping flag while connector shutdown was active")
	}
}

type staticRoundTripper func(*http.Request) (*http.Response, error)

func (f staticRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestConnector_RePanicsNonShutdownContextCanceledFatal(t *testing.T) {
	cancelClient, err := client.NewClient(client.Config{
		Addresses:    []string{"http://es.local:9200"},
		DisableRetry: true,
		Transport: staticRoundTripper(func(_ *http.Request) (*http.Response, error) {
			return nil, context.Canceled
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cancelClient.Close()

	mkBulk := func() *bulk.Bulk {
		b, bErr := bulk.NewBulk(&config.Config{
			Elasticsearch: config.Elasticsearch{
				BatchSizeLimit:         10,
				BatchByteSizeLimit:     "10mb",
				BatchTickerDuration:    time.Hour,
				ConcurrentRequest:      2,
				MaxRetries:             1,
				CollectionIndexMapping: map[string]string{"_default": "idx"},
			},
		}, nil, map[string]*client.Client{"": cancelClient}, nil)
		if bErr != nil {
			t.Fatal(bErr)
		}
		b.ProcessBatch(1, func(int) (time.Time, string, []document.ESActionDocument) {
			return time.Now(), "_default", []document.ESActionDocument{
				document.NewIndexAction([]byte("c1"), []byte(`{}`), nil),
			}
		}, nil, nil)
		return b
	}

	// connector.Start() must NOT swallow a latched non-shutdown context.Canceled fatal error.
	bStart := mkBulk()
	if fatal := bStart.DrainErr(); fatal == nil {
		t.Fatal("expected non-shutdown context.Canceled latched in pipeline fatalErr")
	}
	ready := make(chan struct{})
	close(ready)
	conn := &connector{
		dcp:       &stubDcp{ready: ready},
		bulk:      bStart,
		esClients: map[string]*client.Client{"": cancelClient},
	}
	var startPanic any
	func() {
		defer func() { startPanic = recover() }()
		conn.Start()
	}()
	if pErr, ok := startPanic.(error); !ok || !errors.Is(pErr, context.Canceled) {
		t.Fatalf("expected connector.Start() to re-panic non-shutdown context.Canceled, got %v", startPanic)
	}

	// Rebalance hook while active must also re-panic latched non-shutdown context.Canceled.
	bReb := mkBulk()
	defer bReb.Close()
	if fatal := bReb.DrainErr(); fatal == nil {
		t.Fatal("expected non-shutdown context.Canceled latched before rebalance")
	}
	var rebPanic any
	func() {
		defer func() { rebPanic = recover() }()
		(&DcpEventHandler{bulk: bReb}).BeforeRebalanceStart()
	}()
	if pErr, ok := rebPanic.(error); !ok || !errors.Is(pErr, context.Canceled) {
		t.Fatalf("expected BeforeRebalanceStart() to re-panic non-shutdown context.Canceled, got %v", rebPanic)
	}
}

func TestMapper_ScopeNameDeletionValueAndCheckpointValidation(t *testing.T) {
	if got := DefaultMapper(couchbase.Event{Key: []byte("zero")}); got != nil {
		t.Fatalf("expected nil for zero-value Event, got %+v", got)
	}

	var captured couchbase.Event
	conn := &connector{
		mapper: func(e couchbase.Event) []document.ESActionDocument {
			captured = e
			return nil
		},
	}
	conn.mapBatchItem(&models.BatchItem{
		Kind:           models.BatchEventDeletion,
		Key:            []byte("del-1"),
		Value:          []byte(`{"tombstone":true}`),
		ScopeName:      "shop",
		CollectionName: "orders",
	})
	if captured.ScopeName != "shop" || string(captured.Value) != `{"tombstone":true}` || !captured.IsDeleted {
		t.Fatalf("unexpected mapped delete event: %+v", captured)
	}

	if _, err := validateCheckpointType("bogus"); err == nil {
		t.Fatal("expected error for invalid checkpoint.type")
	}

	var logBuf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	defer logger.Set(slog.Default())

	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"", "auto"},
		{"  ", "auto"},
		{"auto", "auto"},
		{" AUTO ", "auto"},
		{"manual", "manual"},
		{" Manual ", "manual"},
	} {
		got, err := validateCheckpointType(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("validateCheckpointType(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
	}
	if logBuf.Len() != 0 {
		t.Fatalf("expected no warning logged for auto/manual checkpoint.type, got %s", logBuf.String())
	}
}
