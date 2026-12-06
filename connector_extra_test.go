package dcpelasticsearch

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/bulk"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	dcpCouchbase "github.com/Trendyol/go-dcp/couchbase"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/Trendyol/go-dcp/metadata"
	"github.com/Trendyol/go-dcp/models"
	"github.com/prometheus/client_golang/prometheus"
)

type stubDcp struct {
	ready   chan struct{}
	started atomic.Int32
	closed  atomic.Int32
	commits atomic.Int32
}

func (s *stubDcp) WaitUntilReady() chan struct{}                     { return s.ready }
func (s *stubDcp) Start()                                            { s.started.Add(1); <-s.ready }
func (s *stubDcp) Close()                                            { s.closed.Add(1) }
func (s *stubDcp) Commit()                                           { s.commits.Add(1) }
func (s *stubDcp) GetClient() dcpCouchbase.Client                    { return nil }
func (s *stubDcp) GetConfig() *dcpConfig.Dcp                         { return &dcpConfig.Dcp{} }
func (s *stubDcp) GetVersion() *dcpCouchbase.Version                 { return nil }
func (s *stubDcp) SetMetadata(_ metadata.Metadata)                   {}
func (s *stubDcp) SetMetricCollectors(_ ...prometheus.Collector)     {}
func (s *stubDcp) SetEventHandler(_ models.EventHandler)             {}
func (s *stubDcp) SetSystemEventHandler(_ models.SystemEventHandler) {}

func TestNewConfig_VariantsAndEnvSubstitution(t *testing.T) {
	ptr := &config.Config{Elasticsearch: config.Elasticsearch{Username: "u1", Urls: []string{"http://localhost:9200"}}}
	got, err := newConfig(ptr)
	if err != nil || got == ptr || got.Elasticsearch.Username != "u1" {
		t.Fatalf("pointer config clone mismatch: (%v, %v)", got, err)
	}
	got.Elasticsearch.Urls[0] = "http://mutated:9200"
	if ptr.Elasticsearch.Urls[0] != "http://localhost:9200" {
		t.Fatal("mutating cloned config must not affect caller pointer")
	}
	var nilPtr *config.Config
	if _, err := newConfig(nilPtr); err == nil {
		t.Fatal("expected error for typed nil *config.Config")
	}

	got, err = newConfig(config.Config{Elasticsearch: config.Elasticsearch{Username: "u2"}})
	if err != nil || got.Elasticsearch.Username != "u2" {
		t.Fatalf("value config mismatch: (%v, %v)", got, err)
	}

	if _, err := newConfig(12345); err == nil {
		t.Fatal("expected error for unsupported config type")
	}

	if _, err := newConfig(filepath.Join(t.TempDir(), "missing.yml")); err == nil {
		t.Fatal("expected error for missing file")
	}

	badYAML := filepath.Join(t.TempDir(), "bad.yml")
	if err := os.WriteFile(badYAML, []byte("elasticsearch: [unterminated"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := newConfig(badYAML); err == nil {
		t.Fatal("expected error for invalid YAML")
	}

	t.Setenv("TEST_ES_PASS", "s3cr3t")
	t.Setenv("TEST_ES_URL", "http://es.internal:9200")
	goodYAML := filepath.Join(t.TempDir(), "config.yml")
	yamlContent := `
elasticsearch:
  urls:
    - "${TEST_ES_URL}"
  password: "${TEST_ES_PASS}"
  username: "${UNSET_TEST_USER}"
`
	if err := os.WriteFile(goodYAML, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = newConfig(goodYAML)
	if err != nil {
		t.Fatalf("unexpected error reading YAML: %v", err)
	}
	if got.Elasticsearch.Password != "s3cr3t" ||
		len(got.Elasticsearch.Urls) != 1 || got.Elasticsearch.Urls[0] != "http://es.internal:9200" ||
		got.Elasticsearch.Username != "${UNSET_TEST_USER}" {
		t.Fatalf("unexpected parsed YAML config: %+v", got.Elasticsearch)
	}
}

func TestBuilder_SettersValidationAndClients(t *testing.T) {
	customLog := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	sink := &recordingSinkHandler{}
	col := prometheus.NewCounter(prometheus.CounterOpts{Name: "test_custom_col", Help: "h"})

	b := NewConnectorBuilder(123).
		SetLogger(customLog).
		SetMetricCollectors(col).
		SetSinkResponseHandler(sink)
	if !b.loggerSet || b.customLogger != customLog || len(b.metricCollectors) != 1 || b.sinkResponseHandler != sink {
		t.Fatal("builder setters did not store options")
	}
	if _, err := b.Build(); err == nil {
		t.Fatal("expected invalid config error")
	}

	// Reserved cluster name rejected before DCP init.
	reserved := config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:     []string{"http://localhost:9200"},
			Clusters: map[string]config.Elasticsearch{"default": {Urls: []string{"http://localhost:9201"}}},
		},
	}
	if _, err := NewConnectorBuilder(reserved).Build(); err == nil || !strings.Contains(err.Error(), "reserved") {
		t.Fatalf("expected reserved cluster error, got %v", err)
	}

	// newDcpClient paths (with and without custom logger) fail fast on invalid DCP config.
	badDcpCfg := config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls: []string{"http://localhost:9200"},
		},
		Dcp: dcpConfig.Dcp{
			ConnectionTimeout: 10 * time.Millisecond,
			Metadata:          dcpConfig.Metadata{Type: "unsupported"},
		},
	}
	if _, err := NewConnectorBuilder(badDcpCfg).Build(); err == nil {
		t.Fatal("expected DCP validation error for invalid metadata type")
	}
	defer logger.Set(slog.Default())
	if _, err := NewConnectorBuilder(badDcpCfg).SetLogger(customLog).Build(); err == nil {
		t.Fatal("expected DCP validation error with custom logger")
	}

	// buildElasticsearchClients: success across default + named cluster, then close.
	disc := time.Hour
	okCfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                        []string{"http://127.0.0.1:9200"},
			DisableDiscoverNodesOnStart: true,
			DiscoverNodesInterval:       &disc,
			Clusters: map[string]config.Elasticsearch{
				"analytics": {
					Urls:                        []string{"http://127.0.0.1:9201"},
					DisableDiscoverNodesOnStart: true,
					DiscoverNodesInterval:       &disc,
				},
			},
		},
	}
	clients, err := buildElasticsearchClients(okCfg)
	if err != nil || len(clients) != 2 {
		t.Fatalf("expected 2 clients, got (%v, %v)", clients, err)
	}
	closeElasticsearchClients(clients)

	// Default cluster failure.
	if _, err := buildElasticsearchClients(&config.Config{}); err == nil {
		t.Fatal("expected error for empty default cluster URLs")
	}

	// Named cluster failure closes already-created default client.
	badNamed := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                        []string{"http://127.0.0.1:9200"},
			DisableDiscoverNodesOnStart: true,
			DiscoverNodesInterval:       &disc,
			Clusters: map[string]config.Elasticsearch{
				"broken": {Urls: nil},
			},
		},
	}
	if _, err := buildElasticsearchClients(badNamed); err == nil {
		t.Fatal("expected error for broken named cluster")
	}

	// printElasticsearchConfiguration logs both default and named clusters with redaction.
	var logBuf bytes.Buffer
	logger.Set(slog.New(slog.NewJSONHandler(&logBuf, nil)))
	okCfg.Elasticsearch.Password = "topsecret1"
	analytics := okCfg.Elasticsearch.Clusters["analytics"]
	analytics.Password = "topsecret2"
	okCfg.Elasticsearch.Clusters["analytics"] = analytics
	printElasticsearchConfiguration(okCfg)
	out := logBuf.String()
	if strings.Contains(out, "topsecret1") || strings.Contains(out, "topsecret2") || !strings.Contains(out, `"analytics"`) {
		t.Fatalf("unexpected configuration log: %s", out)
	}
}

func TestConnector_StartCloseGetDcpClientAndEdgeCases(t *testing.T) {
	sd := &stubDcp{ready: make(chan struct{})}
	close(sd.ready)

	es, err := client.NewClient(client.Config{Addresses: []string{"http://127.0.0.1:9200"}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	tick := 10 * time.Millisecond
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			BatchTickerDuration:       time.Hour,
			BatchCommitTickerDuration: &tick,
		},
	}
	b, err := bulk.NewBulk(cfg, sd.Commit, map[string]*client.Client{"": es}, nil)
	if err != nil {
		t.Fatal(err)
	}

	conn := &connector{
		dcp:       sd,
		config:    cfg,
		bulk:      b,
		esClient:  es,
		esClients: map[string]*client.Client{"": es},
		mapper:    DefaultMapper,
	}

	if conn.GetDcpClient() != nil {
		t.Fatal("expected nil GetDcpClient from stub")
	}
	conn.Start()
	conn.Close()
	if sd.started.Load() != 1 || sd.closed.Load() != 1 {
		t.Fatalf("expected Start=1 Close=1, got %d/%d", sd.started.Load(), sd.closed.Load())
	}

	// Nil and empty batches are no-ops.
	if err := conn.handleBatch(nil); err != nil {
		t.Fatalf("unexpected error for nil batch: %v", err)
	}
	if err := conn.handleBatch(&models.Batch{}); err != nil {
		t.Fatalf("unexpected error for empty batch: %v", err)
	}

	// Unknown BatchEventKind returns empty tuple.
	et, col, actions := conn.mapBatchItem(&models.BatchItem{Kind: models.BatchEventKind(255)})
	if !et.IsZero() || col != "" || actions != nil {
		t.Fatalf("unexpected unknown kind result: (%v, %q, %v)", et, col, actions)
	}

	// Exercise DcpEventHandler no-op lifecycle hooks.
	eh := &DcpEventHandler{bulk: b}
	eh.AfterRebalanceStart()
	eh.BeforeRebalanceEnd()
	eh.AfterRebalanceEnd()
	eh.AfterStreamStart()
	eh.AfterStreamStop()
}
