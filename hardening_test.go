package dcpelasticsearch

import (
	"bytes"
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

func TestYAMLConfig_ASTEnvExpansionHardening(t *testing.T) {
	t.Setenv("ES_SIZE", "250")
	t.Setenv("ES_COMP", "true")
	t.Setenv("ES_TICK", "2s")
	t.Setenv("ES_PASS_INJECT", "p@ss: \"quote\"\nmaxRetries: 999 # comment")
	t.Setenv("ES_NULL_STR", "null")
	t.Setenv("ES_CHAIN_1", "${ES_CHAIN_2}")
	t.Setenv("ES_CHAIN_2", "SECOND_ORDER_SECRET")
	t.Setenv("ES_COMMENT_INJECT", "ignored\nusername: evil")
	t.Setenv("ES_CLUSTER_KEY", "analytics")

	yamlPath := filepath.Join(t.TempDir(), "config.yml")
	content := `
# comment with ${ES_COMMENT_INJECT}
elasticsearch:
  urls:
    - "http://localhost:9200"
  username: "${ES_CHAIN_1}"
  password: "${ES_PASS_INJECT}"
  typeName: ${ES_NULL_STR}
  batchSizeLimit: ${ES_SIZE}
  compressionEnabled: ${ES_COMP}
  batchTickerDuration: ${ES_TICK}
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
	if cfg.Elasticsearch.BatchSizeLimit != 250 || !cfg.Elasticsearch.CompressionEnabled || cfg.Elasticsearch.BatchTickerDuration != 2*time.Second {
		t.Fatalf("typed env vars failed to decode: size=%d comp=%t tick=%v",
			cfg.Elasticsearch.BatchSizeLimit, cfg.Elasticsearch.CompressionEnabled, cfg.Elasticsearch.BatchTickerDuration)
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
	tick := 10 * time.Millisecond
	cfg := &config.Config{Elasticsearch: config.Elasticsearch{BatchCommitTickerDuration: &tick}}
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

	if err := validateCheckpointType("bogus"); err == nil {
		t.Fatal("expected error for invalid checkpoint.type")
	}
	if err := validateCheckpointType("auto"); err != nil {
		t.Fatalf("unexpected error for auto checkpoint.type: %v", err)
	}
}
