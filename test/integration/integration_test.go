package integration

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/models"
)

func TestElasticsearch_TravelSampleBackfillDiscoveryAndAuth(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	major, fullVersion := esServerMajorVersion(t, es)
	t.Logf("Connected to Elasticsearch %s (major=%d)", fullVersion, major)
	if env.expectedESMajor != 0 && major != env.expectedESMajor {
		t.Fatalf("expected Elasticsearch major %d, got %d (%s)", env.expectedESMajor, major, fullVersion)
	}

	// Verify /_nodes/http auto-discovery works against ES 7.x / 8.x / 9.x.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := es.DiscoverNodes(ctx); err != nil {
		t.Fatalf("DiscoverNodes failed on ES %s: %v", fullVersion, err)
	}
	if len(es.URLs()) == 0 {
		t.Fatal("expected at least 1 discovered node URL")
	}

	// Verify URL userinfo authentication (http://user:pass@host:9200).
	urlAuthClient, err := client.NewClient(client.Config{
		Addresses: []string{urlWithCredentials(t, env.esURL, env.esUser, env.esPass)},
	})
	if err != nil {
		t.Fatalf("url auth client: %v", err)
	}
	defer urlAuthClient.Close()
	if st, _ := esDo(t, urlAuthClient, http.MethodGet, "/_cluster/health", "", ""); st != http.StatusOK {
		t.Fatalf("URL userinfo auth failed with status %d", st)
	}

	const targetIndex = "test-travel-sample"
	const expectedDocs int64 = 31591
	esCreateIndex(t, es, targetIndex, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, targetIndex) })
	cbFlushBucket(t, env, "checkpoint")

	t.Setenv("CB_HOST", env.cbHost)
	t.Setenv("CB_USERNAME", env.cbUser)
	t.Setenv("CB_PASSWORD", env.cbPass)
	t.Setenv("ES_URL", env.esURL)
	t.Setenv("ES_USERNAME", env.esUser)
	t.Setenv("ES_PASSWORD", env.esPass)

	apiPort := pickFreePort(t)
	rawCfg, err := os.ReadFile("config.yml")
	if err != nil {
		t.Fatalf("read config.yml: %v", err)
	}
	cfgPath := filepath.Join(t.TempDir(), "config.yml")
	updatedCfg := strings.Replace(string(rawCfg), "port: 18080", "port: "+strconv.Itoa(apiPort), 1)
	if updatedCfg == string(rawCfg) {
		t.Fatal("failed to substitute api.port in temp config.yml")
	}
	if err := os.WriteFile(cfgPath, []byte(updatedCfg), 0o600); err != nil {
		t.Fatalf("write temp config.yml: %v", err)
	}

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		trace := event.ListenerTrace.CreateChildTrace("integration-map", nil)
		defer trace.Finish()
		if event.IsMutated {
			return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
		}
		return nil
	}

	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfgPath).SetMapper(mapper))
	waitFor(t, 2*time.Minute, fmt.Sprintf("%d travel-sample docs indexed", expectedDocs), func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, targetIndex)
		return esCount(t, es, targetIndex) == expectedDocs
	})

	var metrics string
	waitFor(t, 15*time.Second, "action counter >= 31591", func() bool {
		requireNotPanicked(t, rc)
		m, scrapeErr := tryScrapeMetrics(apiPort)
		if scrapeErr != nil {
			return false
		}
		metrics = m
		got, ok := metricValue(
			metrics,
			"cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-travel-sample"`, `result="success"`,
		)
		return ok && int64(got) >= expectedDocs
	})
	requiredMetrics := []struct {
		name   string
		labels []string
	}{
		{name: "cbgo_elasticsearch_connector_latency_seconds_count"},
		{name: "cbgo_elasticsearch_connector_bulk_request_duration_seconds_count"},
		{name: "cbgo_elasticsearch_connector_bulk_request_total", labels: []string{`cluster="default"`, `result="success"`}},
		{name: "cbgo_elasticsearch_connector_bulk_retry_total", labels: []string{`reason="transport"`}},
		{name: "cbgo_elasticsearch_connector_bulk_in_flight_current"},
		{name: "cbgo_elasticsearch_connector_action_skipped_total"},
	}
	for _, req := range requiredMetrics {
		if _, found := metricValue(metrics, req.name, req.labels...); !found {
			t.Fatalf("missing expected metric %q (%v) in /metrics", req.name, req.labels)
		}
	}
	rc.stop(t)

	// On ES 7.x, also verify legacy typeName ("_doc") remains supported.
	if major == 7 {
		t.Run("es7_legacy_type_name", func(t *testing.T) {
			const legacyIdx = "test-es7-type"
			esCreateIndex(t, es, legacyIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
			t.Cleanup(func() { esDeleteIndex(t, es, legacyIdx) })
			cbFlushBucket(t, env, "live-test")
			cbFlushBucket(t, env, "checkpoint")

			cb := newCBAgent(t, env, "live-test")
			cb.upsert(t, "_default", "_default", "t1", []byte(`{"legacy":true}`), 0)

			cfg := baseLiveConfig(env, "grp-es7-type", 0, config.Elasticsearch{
				Username:               env.esUser,
				Password:               env.esPass,
				TypeName:               "_doc",
				CollectionIndexMapping: map[string]string{"_default": legacyIdx},
			})
			rc7 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg))
			waitFor(t, 30*time.Second, "es7 typed doc indexed", func() bool {
				requireNotPanicked(t, rc7)
				esRefresh(t, es, legacyIdx)
				return esCount(t, es, legacyIdx) == 1
			})
		})

		t.Run("es7_legacy_type_name_external", func(t *testing.T) {
			const legacyExtIdx = "test-es7-type-ext"
			esCreateIndex(t, es, legacyExtIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0,"index.gc_deletes":"5m"}}`)
			t.Cleanup(func() { esDeleteIndex(t, es, legacyExtIdx) })
			cbFlushBucket(t, env, "live-test")
			cbFlushBucket(t, env, "checkpoint")

			events := newOCCEventLog()
			recorder := newOCCRecordingHandler()
			cfg := baseLiveConfig(env, "grp-es7-type-ext", 0, config.Elasticsearch{
				Username:               env.esUser,
				Password:               env.esPass,
				TypeName:               "_doc",
				BatchSizeLimit:         25,
				BatchTickerDuration:    50 * time.Millisecond,
				CollectionIndexMapping: map[string]string{"_default": legacyExtIdx},
			})
			rc7Ext := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
				SetMapper(newExternalCASMapper(legacyExtIdx, events)).
				SetSinkResponseHandler(recorder))
			cb := newCBAgent(t, env, "live-test")

			const t2Payload = `{"step":1}`
			cb.upsert(t, "_default", "_default", "t2", []byte(t2Payload), 0)
			var cas1 int64
			waitFor(t, 30*time.Second, "es7 typed external index t2", func() bool {
				requireNotPanicked(t, rc7Ext)
				observed, ok := events.casForPayload(t2Payload)
				if !ok {
					return false
				}
				cas1 = observed
				version, source, found := tryGetDocVersionAndSource(t, es, legacyExtIdx, "t2")
				return found && version == cas1 && source["step"] == float64(1)
			})

			cb.remove(t, "_default", "_default", "t2")
			var deleteCAS int64
			waitFor(t, 30*time.Second, "es7 typed external delete t2", func() bool {
				requireNotPanicked(t, rc7Ext)
				observed, ok := events.deleteCASFor("t2")
				if !ok || observed <= cas1 {
					return false
				}
				deleteCAS = observed
				return recorder.successFor(document.Delete, "t2", deleteCAS) == 1
			})
			if st, _ := esGetDoc(t, es, legacyExtIdx, "t2", ""); st != http.StatusNotFound {
				t.Fatalf("expected 404 after typed external delete, got status %d", st)
			}
			for _, wire := range []string{
				recorder.wireFor(document.Index, "t2", cas1),
				recorder.wireFor(document.Delete, "t2", deleteCAS),
			} {
				if !strings.Contains(wire, `"_type":"_doc"`) || !strings.Contains(wire, `"version_type":"external"`) {
					t.Fatalf("expected ES 7 wire item to carry _type and external version_type, got %q", wire)
				}
			}
			// Probing at deleteCAS (>> cas1+1) proves ES recorded an external tombstone
			// at >= deleteCAS rather than incrementing internal _version via an unconditional delete.
			requireExternalVersionConflict(t, es, legacyExtIdx, "t2", "", deleteCAS)
			requireNoOCCErrors(t, recorder)
		})
	}
}

func TestElasticsearch_CRUDUpdatesDeletesExpiryRoutingAndSpecialIDs(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const idx = "test-crud-ops"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	routingVal := "tenant-42"

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		id := string(event.Key)
		if !event.IsMutated {
			return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
		}
		switch id {
		case "doc-partial":
			return []document.ESActionDocument{document.NewDocUpdateAction(event.Key, event.Value, nil, "profile")}
		case "doc-script":
			script := []byte(
				`{"source":"ctx._source.counter = (ctx._source.counter != null ? ctx._source.counter : 0) + params.inc",` +
					`"lang":"painless","params":{"inc":1}}`,
			)
			return []document.ESActionDocument{document.NewScriptUpdateAction(event.Key, script, nil)}
		case "doc-routed":
			return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, &routingVal)}
		default:
			return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
		}
	}

	cfg := baseLiveConfig(env, "grp-crud", 0, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         5,
		ConcurrentRequest:      4,
		CollectionIndexMapping: map[string]string{"_default": idx},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetMapper(mapper))

	specialIDs := []string{`doc"quote`, `org/user/1`, `id with space`, `unicode-üñîçødé`}
	for _, id := range specialIDs {
		cb.upsert(t, "_default", "_default", id, []byte(`{"ok":true}`), 0)
	}
	cb.upsert(t, "_default", "_default", "doc-partial", []byte(`{"name":"ada"}`), 0)
	cb.upsert(t, "_default", "_default", "doc-script", []byte(`{"trigger":1}`), 0)
	cb.upsert(t, "_default", "_default", "doc-routed", []byte(`{"routed":true}`), 0)
	cb.upsert(t, "_default", "_default", "doc-del", []byte(`{"temp":1}`), 0)

	waitFor(t, 30*time.Second, "initial CRUD docs indexed", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		return esCount(t, es, idx) == int64(len(specialIDs)+4)
	})

	for _, id := range specialIDs {
		if st, _ := esGetDoc(t, es, idx, id, ""); st != http.StatusOK {
			t.Fatalf("expected special ID %q indexed, got status %d", id, st)
		}
	}

	st, partial := esGetDoc(t, es, idx, "doc-partial", "")
	if st != http.StatusOK {
		t.Fatalf("doc-partial status=%d", st)
	}
	src, ok := partial["_source"].(map[string]any)
	if !ok {
		t.Fatalf("expected map _source for doc-partial, got %T (%+v)", partial["_source"], partial)
	}
	if prof, ok := src["profile"].(map[string]any); !ok || prof["name"] != "ada" {
		t.Fatalf("unexpected doc-partial source: %+v", src)
	}

	st, routed := esGetDoc(t, es, idx, "doc-routed", routingVal)
	if st != http.StatusOK || routed["_routing"] != routingVal {
		t.Fatalf("unexpected routed doc: status=%d doc=%+v", st, routed)
	}

	// Second script update increments counter to 2.
	cb.upsert(t, "_default", "_default", "doc-script", []byte(`{"trigger":2}`), 0)
	waitFor(t, 30*time.Second, "script counter == 2", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		s, doc := esGetDoc(t, es, idx, "doc-script", "")
		if s != http.StatusOK {
			return false
		}
		docSrc, ok := doc["_source"].(map[string]any)
		if !ok {
			return false
		}
		v, _ := docSrc["counter"].(float64)
		return v == 2
	})

	// Rapid same-key updates under concurrentRequest=4 verify per-key ordering barrier.
	for i := 1; i <= 20; i++ {
		cb.upsert(t, "_default", "_default", "hot-key", []byte(fmt.Sprintf(`{"v":%d}`, i)), 0)
	}
	waitFor(t, 30*time.Second, "hot-key reaches v=20", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		s, doc := esGetDoc(t, es, idx, "hot-key", "")
		if s != http.StatusOK {
			return false
		}
		docSrc, ok := doc["_source"].(map[string]any)
		if !ok {
			return false
		}
		v, _ := docSrc["v"].(float64)
		return v == 20
	})
	// Confirm no stale in-flight write overwrites hot-key after reaching v=20.
	time.Sleep(300 * time.Millisecond)
	esRefresh(t, es, idx)
	if s, doc := esGetDoc(t, es, idx, "hot-key", ""); s != http.StatusOK {
		t.Fatalf("hot-key vanished after reaching v=20: status=%d", s)
	} else if docSrc, ok := doc["_source"].(map[string]any); !ok || docSrc["v"] != float64(20) {
		t.Fatalf("stale write overwrote hot-key: got %+v", doc["_source"])
	}

	// Explicit deletion removes doc from ES.
	cb.remove(t, "_default", "_default", "doc-del")
	waitFor(t, 30*time.Second, "doc-del deleted in ES", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		s, _ := esGetDoc(t, es, idx, "doc-del", "")
		return s == http.StatusNotFound
	})

	// TTL expiration: insert once stream is live, confirm indexed, then trigger Couchbase lazy expiry.
	const ttlSec = 5
	expiryAt := time.Now().Add(time.Duration(ttlSec)*time.Second + 500*time.Millisecond)
	cb.upsert(t, "_default", "_default", "doc-exp", []byte(`{"ttl":1}`), ttlSec)
	waitFor(t, 15*time.Second, "doc-exp indexed in ES before expiry", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		s, _ := esGetDoc(t, es, idx, "doc-exp", "")
		return s == http.StatusOK
	})
	if wait := time.Until(expiryAt); wait > 0 {
		time.Sleep(wait)
	}
	cb.touchLazyExpiry("_default", "_default", "doc-exp")
	waitFor(t, 30*time.Second, "doc-exp expired and deleted in ES", func() bool {
		requireNotPanicked(t, rc)
		cb.touchLazyExpiry("_default", "_default", "doc-exp")
		esRefresh(t, es, idx)
		s, _ := esGetDoc(t, es, idx, "doc-exp", "")
		return s == http.StatusNotFound
	})
}

func TestElasticsearch_BatchMapperAndMarkSkipped(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const idx = "test-batch-skip"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	port := pickFreePort(t)
	handler := newRecordingHandler("skip-1", "skip-only")
	cfg := baseLiveConfig(env, "grp-batch-skip", port, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         10,
		BatchTickerDuration:    100 * time.Millisecond,
		ConcurrentRequest:      2,
		CollectionIndexMapping: map[string]string{"_default": idx},
	})

	batchMapper := func(batch *models.Batch) [][]document.ESActionDocument {
		out := make([][]document.ESActionDocument, len(batch.Items))
		for i := range batch.Items {
			it := &batch.Items[i]
			if it.Kind == models.BatchEventMutation {
				out[i] = []document.ESActionDocument{document.NewIndexAction(it.Key, it.Value, nil)}
			}
		}
		return out
	}

	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetBatchMapper(batchMapper).
		SetSinkResponseHandler(handler))

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "keep-1", []byte(`{"ok":1}`), 0)
	cb.upsert(t, "_default", "_default", "skip-1", []byte(`{"ok":2}`), 0)

	waitFor(t, 30*time.Second, "keep-1 indexed and skip-1 skipped", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		m, scrapeErr := tryScrapeMetrics(port)
		if scrapeErr != nil {
			return false
		}
		skipped, _ := metricValue(m, "cbgo_elasticsearch_connector_action_skipped_total")
		return esCount(t, es, idx) == 1 && skipped >= 1
	})

	// All-skipped batch must NOT send an empty /_bulk (which ES rejects with 400).
	cb.upsert(t, "_default", "_default", "skip-only", []byte(`{"ok":3}`), 0)
	waitFor(t, 30*time.Second, "all-skipped batch counted without errors", func() bool {
		requireNotPanicked(t, rc)
		m, scrapeErr := tryScrapeMetrics(port)
		if scrapeErr != nil {
			return false
		}
		skipped, _ := metricValue(m, "cbgo_elasticsearch_connector_action_skipped_total")
		return skipped >= 2
	})

	_, errCount := handler.counts()
	if errCount != 0 {
		t.Fatalf("expected 0 errors for skipped batches, got %d", errCount)
	}
	esRefresh(t, es, idx)
	if esCount(t, es, idx) != 1 {
		t.Fatalf("expected only keep-1 in index, got count=%d", esCount(t, es, idx))
	}
}

func TestElasticsearch_MultiClusterAndCheckpointResume(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const primaryIdx = "test-mc-primary"
	const analyticsIdx = "test-mc-analytics"
	esCreateIndex(t, es, primaryIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	esCreateIndex(t, es, analyticsIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() {
		esDeleteIndex(t, es, primaryIdx)
		esDeleteIndex(t, es, analyticsIdx)
	})
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	for i := range 3 {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("def-%d", i), []byte(`{"src":"default"}`), 0)
		cb.upsert(t, "shop", "orders", fmt.Sprintf("ord-%d", i), []byte(`{"src":"orders"}`), 0)
	}

	makeCfg := func(port int) config.Config {
		cfg := baseLiveConfig(env, "grp-mc-resume", port, config.Elasticsearch{
			Username:               env.esUser,
			Password:               env.esPass,
			CollectionIndexMapping: map[string]string{"_default": primaryIdx},
			Clusters: map[string]config.Elasticsearch{
				"analytics": {
					Urls:                        []string{env.esURL},
					Username:                    env.esUser,
					Password:                    env.esPass,
					DisableDiscoverNodesOnStart: true,
					CollectionIndexMapping:      map[string]string{"orders": analyticsIdx},
				},
			},
		})
		cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
			{Name: "_default", Collections: []string{"_default"}},
			{Name: "shop", Collections: []string{"orders"}},
		}
		return cfg
	}

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		act := document.NewIndexAction(event.Key, event.Value, nil)
		if event.CollectionName == "orders" {
			act.ClusterKey = "analytics"
		}
		return []document.ESActionDocument{act}
	}

	port1 := pickFreePort(t)
	rc1 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeCfg(port1)).SetMapper(mapper))
	waitFor(t, 30*time.Second, "phase 1 multi-cluster docs indexed", func() bool {
		requireNotPanicked(t, rc1)
		esRefresh(t, es, primaryIdx)
		esRefresh(t, es, analyticsIdx)
		return esCount(t, es, primaryIdx) == 3 && esCount(t, es, analyticsIdx) == 3
	})

	waitFor(t, 15*time.Second, "phase 1 multi-cluster metrics finalized", func() bool {
		requireNotPanicked(t, rc1)
		m1, scrapeErr := tryScrapeMetrics(port1)
		if scrapeErr != nil {
			return false
		}
		defReq, ok1 := metricValue(m1, "cbgo_elasticsearch_connector_bulk_request_total", `cluster="default"`, `result="success"`)
		anaReq, ok2 := metricValue(m1, "cbgo_elasticsearch_connector_bulk_request_total", `cluster="analytics"`, `result="success"`)
		defAct, _ := metricValue(
			m1, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-mc-primary"`, `result="success"`,
		)
		ordAct, _ := metricValue(
			m1, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-mc-analytics"`, `result="success"`,
		)
		return ok1 && defReq >= 1 && ok2 && anaReq >= 1 && int(defAct) == 3 && int(ordAct) == 3
	})
	rc1.stop(t)

	// Insert 2 new documents while stopped, then restart with the same group name.
	cb.upsert(t, "_default", "_default", "def-after", []byte(`{"src":"after"}`), 0)
	cb.upsert(t, "shop", "orders", "ord-after", []byte(`{"src":"after"}`), 0)

	port2 := pickFreePort(t)
	rc2 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeCfg(port2)).SetMapper(mapper))
	waitFor(t, 30*time.Second, "phase 2 resumed docs indexed", func() bool {
		requireNotPanicked(t, rc2)
		esRefresh(t, es, primaryIdx)
		esRefresh(t, es, analyticsIdx)
		return esCount(t, es, primaryIdx) == 4 && esCount(t, es, analyticsIdx) == 4
	})

	// Verify checkpoints prevented replaying the original 6 docs (wait for finalizeProcess).
	var defReplayed, ordReplayed float64
	waitFor(t, 15*time.Second, "phase 2 metrics finalized", func() bool {
		requireNotPanicked(t, rc2)
		m2, scrapeErr := tryScrapeMetrics(port2)
		if scrapeErr != nil {
			return false
		}
		var ok1, ok2 bool
		defReplayed, ok1 = metricValue(
			m2, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-mc-primary"`, `result="success"`,
		)
		ordReplayed, ok2 = metricValue(
			m2, "cbgo_elasticsearch_connector_action_total_current",
			`action_type="index"`, `index_name="test-mc-analytics"`, `result="success"`,
		)
		return ok1 && ok2 && defReplayed >= 1 && ordReplayed >= 1
	})
	if int(defReplayed) != 1 || int(ordReplayed) != 1 {
		t.Fatalf("expected checkpoint resume to index only 1+1 new docs, got primary=%v analytics=%v", defReplayed, ordReplayed)
	}
}
