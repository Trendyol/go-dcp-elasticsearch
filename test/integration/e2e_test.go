package integration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	dcpElasticsearch "github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/couchbase/gocbcore/v10"
)

func TestElasticsearch_E2E_NDJSONSafetyAndPrettyJSON(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		primaryIdx = "test-e2e-ndjson-primary"
		euIdx      = "test-e2e-ndjson-eu"
	)
	esCreateIndex(t, es, primaryIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	esCreateIndex(t, es, euIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() {
		esDeleteIndex(t, es, primaryIdx)
		esDeleteIndex(t, es, euIdx)
	})
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	// Seed a victim doc first so any NDJSON action injection attempt would delete it.
	if st, body := esDo(t, es, http.MethodPut, "/"+primaryIdx+"/_doc/victim", "refresh=true", `{"alive":true}`); st != http.StatusCreated && st != http.StatusOK {
		t.Fatalf("seed victim failed (%d): %s", st, body)
	}

	specialField := "nested\"key\nwith\\slash"
	routingA := "r1"
	handler := newRecordingHandler()
	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		id := string(event.Key)
		switch id {
		case "eu-cluster-doc":
			act := document.NewIndexActionWithIndexName(euIdx, []byte("1"), event.Value, nil)
			act.ClusterKey = "eu"
			return []document.ESActionDocument{act}
		case "eu::1":
			// Same raw concatenation ("eu::1:...") as ClusterKey="eu", ID="1" before length-prefix fix.
			return []document.ESActionDocument{document.NewIndexActionWithIndexName(primaryIdx, event.Key, event.Value, nil)}
		case "routed-pair":
			return []document.ESActionDocument{
				document.NewIndexActionWithIndexName(primaryIdx, []byte("a:"+primaryIdx), []byte(`{"which":"unrouted"}`), nil),
				document.NewIndexActionWithIndexName(primaryIdx, []byte("a"), []byte(`{"which":"routed"}`), &routingA),
			}
		case "doc-update-special":
			return []document.ESActionDocument{document.NewDocUpdateAction(event.Key, event.Value, nil, specialField)}
		case "doc-update-empty":
			return []document.ESActionDocument{document.NewDocUpdateAction(event.Key, nil, nil, "nullable")}
		default:
			return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
		}
	}

	cfg := baseLiveConfig(env, "grp-e2e-ndjson", 0, config.Elasticsearch{
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         50,
		BatchTickerDuration:    150 * time.Millisecond,
		ConcurrentRequest:      2,
		CollectionIndexMapping: map[string]string{"_default": primaryIdx},
		Clusters: map[string]config.Elasticsearch{
			"eu": {
				Urls:                        []string{env.esURL},
				Username:                    env.esUser,
				Password:                    env.esPass,
				DisableDiscoverNodesOnStart: true,
				MaxRetries:                  1,
				CollectionIndexMapping:      map[string]string{"_default": euIdx},
			},
		},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(mapper).
		SetSinkResponseHandler(handler))

	cb := newCBAgent(t, env, "live-test")

	dangerousIDs := []string{
		`key-trail\`,
		`x\"quote-slash`,
		"nl\n{\"delete\":{\"_index\":\"" + primaryIdx + "\",\"_id\":\"victim\"}}",
		"cr\rkey",
		"tab\tkey",
	}
	for _, id := range dangerousIDs {
		cb.upsert(t, "_default", "_default", id, []byte(`{"safe":true}`), 0)
	}
	prettyDoc := []byte("{\n  \"title\": \"multi\\nline\",\n  \"nested\": {\n    \"count\": 42\n  }\n}\n")
	cb.upsert(t, "_default", "_default", "pretty-doc", prettyDoc, 0)
	cb.upsert(t, "_default", "_default", "eu-cluster-doc", []byte(`{"cluster":"eu"}`), 0)
	cb.upsert(t, "_default", "_default", "eu::1", []byte(`{"cluster":"default"}`), 0)
	cb.upsert(t, "_default", "_default", "routed-pair", []byte(`{"pair":true}`), 0)
	cb.upsert(t, "_default", "_default", "doc-update-special", []byte(`{"v":7}`), 0)
	cb.upsert(t, "_default", "_default", "doc-update-empty", []byte(`{}`), 0)
	// Invalid JSON containing a literal newline injection payload must NOT affect sibling docs or delete victim.
	badNewlinePayload := []byte("{broken\n{\"delete\":{\"_index\":\"" + primaryIdx + "\",\"_id\":\"victim\"}}\n")
	cb.upsert(t, "_default", "_default", "bad-nl-doc", badNewlinePayload, 0)

	// primaryIdx expects: 1 victim + len(dangerousIDs) + pretty-doc + eu::1 + 2 routed-pair + doc-update-special + doc-update-empty
	wantPrimary := int64(1 + len(dangerousIDs) + 6)
	waitFor(t, 45*time.Second, "all valid NDJSON-hardened docs indexed and bad-nl-doc rejected", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, primaryIdx)
		esRefresh(t, es, euIdx)
		_, errs := handler.snapshot()
		return esCount(t, es, primaryIdx) == wantPrimary &&
			esCount(t, es, euIdx) == 1 &&
			errs["bad-nl-doc"] != ""
	})

	// Victim must still exist untouched.
	if st, _ := esGetDoc(t, es, primaryIdx, "victim", ""); st != http.StatusOK {
		t.Fatalf("victim document was affected by NDJSON injection attempt: status=%d", st)
	}
	// Verify pretty-printed JSON doc preserved fields cleanly.
	st, pretty := esGetDoc(t, es, primaryIdx, "pretty-doc", "")
	if st != http.StatusOK {
		t.Fatalf("pretty-doc status=%d", st)
	}
	prettySrc, ok := pretty["_source"].(map[string]any)
	if !ok || prettySrc["title"] != "multi\nline" {
		t.Fatalf("unexpected pretty-doc source: %+v", pretty["_source"])
	}
	// Verify escaped DocUpdate field name and empty-source null handling.
	st, upd := esGetDoc(t, es, primaryIdx, "doc-update-special", "")
	if st != http.StatusOK {
		t.Fatalf("doc-update-special status=%d", st)
	}
	updSrc, ok := upd["_source"].(map[string]any)
	if !ok {
		t.Fatalf("doc-update-special _source type: %T", upd["_source"])
	}
	if inner, ok := updSrc[specialField].(map[string]any); !ok || inner["v"] != float64(7) {
		t.Fatalf("unexpected special DocUpdate source: %+v", updSrc)
	}
	st, emptyUpd := esGetDoc(t, es, primaryIdx, "doc-update-empty", "")
	if st != http.StatusOK {
		t.Fatalf("doc-update-empty status=%d", st)
	}
	if emptySrc, ok := emptyUpd["_source"].(map[string]any); !ok || emptySrc["nullable"] != nil {
		t.Fatalf("expected nullable:nil for empty DocUpdate source, got %+v", emptyUpd["_source"])
	}
	// Verify delimiter-collision docs stayed distinct across clusters and routing.
	if st, _ := esGetDoc(t, es, euIdx, "1", ""); st != http.StatusOK {
		t.Fatalf("expected eu cluster doc '1', got status %d", st)
	}
	if st, _ := esGetDoc(t, es, primaryIdx, "eu::1", ""); st != http.StatusOK {
		t.Fatalf("expected default cluster doc 'eu::1', got status %d", st)
	}
	if st, _ := esGetDoc(t, es, primaryIdx, "a", routingA); st != http.StatusOK {
		t.Fatalf("expected routed doc 'a', got status %d", st)
	}
	if st, _ := esGetDoc(t, es, primaryIdx, "a:"+primaryIdx, ""); st != http.StatusOK {
		t.Fatalf("expected unrouted doc 'a:%s', got status %d", primaryIdx, st)
	}
}

func TestElasticsearch_E2E_GzipCompressionByteChunkingAndFanOut(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		idxA = "test-e2e-fanout-a"
		idxB = "test-e2e-fanout-b"
	)
	esCreateIndex(t, es, idxA, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	esCreateIndex(t, es, idxB, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() {
		esDeleteIndex(t, es, idxA)
		esDeleteIndex(t, es, idxB)
	})
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	// Pre-create a doc to be deleted via NewDeleteActionWithIndexName in the fan-out mapper.
	if st, body := esDo(t, es, http.MethodPut, "/"+idxB+"/_doc/obsolete", "refresh=true", `{"old":true}`); st != http.StatusCreated && st != http.StatusOK {
		t.Fatalf("seed obsolete failed (%d): %s", st, body)
	}

	var gzipBulkRequests atomic.Int32
	hc := &http.Client{Timeout: 15 * time.Second}
	gzipSpy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := readAndCloseBody(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if r.URL.Path == "/_bulk" && strings.EqualFold(r.Header.Get("Content-Encoding"), "gzip") {
			gzipBulkRequests.Add(1)
		}
		forwardToES(w, r, hc, env.esURL, raw)
	}))
	t.Cleanup(gzipSpy.Close)

	pad := strings.Repeat("p", 350)
	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		switch string(event.Key) {
		case "fanout-trigger":
			return []document.ESActionDocument{
				document.NewIndexActionWithIndexName(idxA, []byte("fa-1"), []byte(fmt.Sprintf(`{"pad":"%s","i":1}`, pad)), nil),
				document.NewIndexActionWithIndexName(idxA, []byte("fa-2"), []byte(fmt.Sprintf(`{"pad":"%s","i":2}`, pad)), nil),
				document.NewIndexActionWithIndexName(idxA, []byte("fa-3"), []byte(fmt.Sprintf(`{"pad":"%s","i":3}`, pad)), nil),
				document.NewIndexActionWithIndexName(idxA, []byte("fa-4"), []byte(fmt.Sprintf(`{"pad":"%s","i":4}`, pad)), nil),
				document.NewDocUpdateActionWithIndexName([]byte("fb-1"), []byte(`{"tag":"updated"}`), nil, idxB, "meta"),
				document.NewScriptUpdateActionWithIndexName(
					[]byte("fb-2"),
					[]byte(`{"source":"ctx._source.hits = 9","lang":"painless"}`),
					nil,
					idxB,
				),
				document.NewDeleteActionWithIndexName(idxB, []byte("obsolete"), nil),
			}
		case "oversized-single":
			// Single doc larger than BatchByteSizeLimit (1024 B) must still be sent alone and succeed.
			return []document.ESActionDocument{document.NewIndexActionWithIndexName(idxA, event.Key, event.Value, nil)}
		default:
			return nil
		}
	}

	port := pickFreePort(t)
	cfg := baseLiveConfig(env, "grp-e2e-gzip-fanout", port, config.Elasticsearch{
		Urls:                   []string{gzipSpy.URL},
		Username:               env.esUser,
		Password:               env.esPass,
		BatchSizeLimit:         10,
		BatchByteSizeLimit:     "1kb",
		BatchTickerDuration:    100 * time.Millisecond,
		ConcurrentRequest:      2,
		CompressionEnabled:     true,
		CollectionIndexMapping: map[string]string{"_default": idxA},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetMapper(mapper))

	cb := newCBAgent(t, env, "live-test")
	cb.upsert(t, "_default", "_default", "fanout-trigger", []byte(`{"go":true}`), 0)
	bigPayload := []byte(fmt.Sprintf(`{"blob":"%s"}`, strings.Repeat("Z", 4096)))
	cb.upsert(t, "_default", "_default", "oversized-single", bigPayload, 0)

	waitFor(t, 45*time.Second, "gzip fan-out and oversized doc indexed", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idxA)
		esRefresh(t, es, idxB)
		obsSt, _ := esGetDoc(t, es, idxB, "obsolete", "")
		return esCount(t, es, idxA) == 5 && esCount(t, es, idxB) == 2 && obsSt == http.StatusNotFound
	})

	// Because BatchByteSizeLimit is 1kb and fan-out + oversized exceed 6kb, multiple gzipped bulk calls must occur.
	if got := gzipBulkRequests.Load(); got < 3 {
		t.Fatalf("expected >= 3 gzipped bulk requests from byte-size chunking, got %d", got)
	}
	waitFor(t, 15*time.Second, "fan-out metrics finalized", func() bool {
		m, err := tryScrapeMetrics(port)
		if err != nil {
			return false
		}
		delV, _ := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="delete"`, `index_name="test-e2e-fanout-b"`, `result="success"`)
		idxAV, _ := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="test-e2e-fanout-a"`, `result="success"`)
		return int(delV) == 1 && int(idxAV) == 5
	})
}

type testPKI struct {
	caPEM      []byte
	serverCert tls.Certificate
	clientPEM  []byte
	clientKey  []byte
	caPool     *x509.CertPool
}

func generateLoopbackMTLS(t *testing.T) testPKI {
	t.Helper()
	now := time.Now()

	caPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cbes-it-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(2 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caPriv.PublicKey, caPriv)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	caPool := x509.NewCertPool()
	caPool.AppendCertsFromPEM(caPEM)

	signLeaf := func(serial int64, cn string, eku x509.ExtKeyUsage, ips []net.IP, dns []string) ([]byte, []byte) {
		priv, gErr := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if gErr != nil {
			t.Fatalf("generate leaf key %s: %v", cn, gErr)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(2 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{eku},
			IPAddresses:  ips,
			DNSNames:     dns,
		}
		der, cErr := x509.CreateCertificate(rand.Reader, tmpl, caCert, &priv.PublicKey, caPriv)
		if cErr != nil {
			t.Fatalf("create leaf cert %s: %v", cn, cErr)
		}
		keyBytes, mErr := x509.MarshalPKCS8PrivateKey(priv)
		if mErr != nil {
			t.Fatalf("marshal leaf key %s: %v", cn, mErr)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyBytes})
	}

	srvCertPEM, srvKeyPEM := signLeaf(2, "127.0.0.1", x509.ExtKeyUsageServerAuth, []net.IP{net.ParseIP("127.0.0.1")}, []string{"localhost"})
	srvCert, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("load server keypair: %v", err)
	}
	cliCertPEM, cliKeyPEM := signLeaf(3, "cbes-it-client", x509.ExtKeyUsageClientAuth, nil, nil)
	return testPKI{
		caPEM:      caPEM,
		serverCert: srvCert,
		clientPEM:  cliCertPEM,
		clientKey:  cliKeyPEM,
		caPool:     caPool,
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (lb *lockedBuffer) Write(p []byte) (int, error) {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return lb.buf.Write(p)
}

func (lb *lockedBuffer) String() string {
	lb.mu.Lock()
	defer lb.mu.Unlock()
	return lb.buf.String()
}

func TestElasticsearch_E2E_MTLSFailoverAndLogRedaction(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const idx = "test-e2e-mtls-failover"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	pki := generateLoopbackMTLS(t)
	hc := &http.Client{Timeout: 15 * time.Second}

	var deadHits, liveHits, verifiedMTLS atomic.Int32
	makeMTLSProxy := func(fail503 bool) *httptest.Server {
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.TLS != nil && len(r.TLS.PeerCertificates) > 0 && r.TLS.PeerCertificates[0].Subject.CommonName == "cbes-it-client" {
				verifiedMTLS.Add(1)
			}
			raw, err := readAndCloseBody(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if fail503 {
				deadHits.Add(1)
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"error":"node_down"}`))
				return
			}
			liveHits.Add(1)
			forwardToES(w, r, hc, env.esURL, raw)
		}))
		srv.TLS = &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{pki.serverCert},
			ClientCAs:    pki.caPool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		return srv
	}

	deadProxy := makeMTLSProxy(true)
	liveProxy := makeMTLSProxy(false)

	var logCapture lockedBuffer
	customLogger := slog.New(slog.NewJSONHandler(&logCapture, nil))
	t.Cleanup(func() { logger.Set(slog.Default()) })

	// Embed credentials in URL to confirm startup logs redact userinfo, Password, and TLS private key.
	const fakeURLSecret = "url-secret-must-not-appear"
	deadURLWithCreds := urlWithCredentials(t, deadProxy.URL, env.esUser, fakeURLSecret)
	liveURLWithCreds := urlWithCredentials(t, liveProxy.URL, env.esUser, fakeURLSecret)

	// Enable selective Retry (which sets client DisableRetry=true) to verify dead-node failover on 503.
	cfg := baseLiveConfig(env, "grp-e2e-mtls", 0, config.Elasticsearch{
		Urls:                []string{deadURLWithCreds, liveURLWithCreds},
		Username:            env.esUser,
		Password:            env.esPass,
		BatchSizeLimit:      1,
		BatchTickerDuration: 100 * time.Millisecond,
		ConcurrentRequest:   1,
		TLS: &config.TLS{
			CaCert: pki.caPEM,
			Cert:   pki.clientPEM,
			Key:    pki.clientKey,
		},
		Retry: &config.Retry{
			Enabled:         true,
			MaxRetries:      2,
			RetryOnStatus:   []int{503},
			InitialInterval: 20 * time.Millisecond,
			MaxInterval:     50 * time.Millisecond,
		},
		CollectionIndexMapping: map[string]string{"_default": idx},
	})
	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).SetLogger(customLogger))

	cb := newCBAgent(t, env, "live-test")
	for i := range 5 {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("tls-doc-%d", i), []byte(fmt.Sprintf(`{"n":%d}`, i)), 0)
	}

	waitFor(t, 45*time.Second, "all 5 docs indexed over mTLS with failover", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		return esCount(t, es, idx) == 5
	})

	if verifiedMTLS.Load() == 0 {
		t.Fatal("expected verified mTLS client certificate on proxy")
	}
	// Dead node must be marked dead on its single 503 failure even when DisableRetry=true (selective retry active).
	if dh := deadHits.Load(); dh != 1 {
		t.Fatalf("expected dead node to be tried once and skipped on failover, got hits=%d (live=%d)", dh, liveHits.Load())
	}

	logs := logCapture.String()
	for _, secret := range []string{fakeURLSecret, env.esPass, "BEGIN PRIVATE KEY"} {
		if secret != "" && strings.Contains(logs, secret) {
			t.Fatalf("startup/runtime logs leaked secret %q", secret)
		}
	}
}

func cbEnsureCollection(t *testing.T, env testEnv, bucket, scope, col string) {
	t.Helper()
	hc := &http.Client{Timeout: 15 * time.Second}
	createURL := fmt.Sprintf(
		"http://%s/pools/default/buckets/%s/scopes/%s/collections",
		env.cbHost, url.PathEscape(bucket), url.PathEscape(scope),
	)
	form := url.Values{"name": {col}}.Encode()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, createURL, strings.NewReader(form))
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth(env.cbUser, env.cbPass)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("create collection %s.%s: %v", scope, col, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK && !strings.Contains(string(body), "already exists") {
		t.Fatalf("create collection %s.%s returned %d: %s", scope, col, resp.StatusCode, body)
	}
	t.Cleanup(func() {
		delURL := createURL + "/" + url.PathEscape(col)
		dReq, dErr := http.NewRequestWithContext(context.Background(), http.MethodDelete, delURL, nil)
		if dErr != nil {
			return
		}
		dReq.SetBasicAuth(env.cbUser, env.cbPass)
		if dResp, rErr := hc.Do(dReq); rErr == nil {
			_, _ = io.Copy(io.Discard, dResp.Body)
			_ = dResp.Body.Close()
		}
	})
}

func TestElasticsearch_E2E_GracefulShutdownLongCommitAndMultiScope(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		defOrdersIdx  = "test-e2e-default-orders"
		shopOrdersIdx = "test-e2e-shop-orders"
		phase1PerCol  = 40
	)
	esCreateIndex(t, es, defOrdersIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	esCreateIndex(t, es, shopOrdersIdx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() {
		esDeleteIndex(t, es, defOrdersIdx)
		esDeleteIndex(t, es, shopOrdersIdx)
	})

	// Create _default.orders alongside existing shop.orders to test colliding collection names across scopes.
	cbEnsureCollection(t, env, "live-test", "_default", "orders")
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	cb := newCBAgent(t, env, "live-test")
	waitFor(t, 20*time.Second, "_default.orders collection ready in KV", func() bool {
		errCh := make(chan error, 1)
		_, err := cb.agent.Set(gocbcore.SetOptions{
			Key:            []byte("def-ord-0"),
			Value:          []byte(`{"scope":"_default","i":0}`),
			ScopeName:      "_default",
			CollectionName: "orders",
			Deadline:       time.Now().Add(5 * time.Second),
		}, func(_ *gocbcore.StoreResult, e error) { errCh <- e })
		return err == nil && <-errCh == nil
	})
	for i := 1; i < phase1PerCol; i++ {
		cb.upsert(t, "_default", "orders", fmt.Sprintf("def-ord-%d", i), []byte(fmt.Sprintf(`{"scope":"_default","i":%d}`, i)), 0)
	}
	for i := range phase1PerCol {
		cb.upsert(t, "shop", "orders", fmt.Sprintf("shop-ord-%d", i), []byte(fmt.Sprintf(`{"scope":"shop","i":%d}`, i)), 0)
	}

	mapper := func(event couchbase.Event) []document.ESActionDocument {
		if !event.IsMutated {
			return nil
		}
		target := defOrdersIdx
		if event.ScopeName == "shop" {
			target = shopOrdersIdx
		}
		return []document.ESActionDocument{document.NewIndexActionWithIndexName(target, event.Key, event.Value, nil)}
	}

	// 1h commit ticker ensures periodic commits do NOT fire during the test; graceful stop must persist checkpoints.
	longCommit := time.Hour
	makeCfg := func(port int) config.Config {
		cfg := baseLiveConfig(env, "grp-e2e-long-commit-scope", port, config.Elasticsearch{
			Username:                  env.esUser,
			Password:                  env.esPass,
			BatchSizeLimit:            10,
			BatchTickerDuration:       100 * time.Millisecond,
			BatchCommitTickerDuration: &longCommit,
			ConcurrentRequest:         4,
			CollectionIndexMapping:    map[string]string{"orders": defOrdersIdx},
		})
		cfg.Dcp.Scopes = []dcpConfig.ScopeFilter{
			{Name: "_default", Collections: []string{"orders"}},
			{Name: "shop", Collections: []string{"orders"}},
		}
		return cfg
	}

	port1 := pickFreePort(t)
	rc1 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeCfg(port1)).SetMapper(mapper))
	waitFor(t, 45*time.Second, "phase 1 multi-scope docs indexed and finalized", func() bool {
		requireNotPanicked(t, rc1)
		esRefresh(t, es, defOrdersIdx)
		esRefresh(t, es, shopOrdersIdx)
		if esCount(t, es, defOrdersIdx) != phase1PerCol || esCount(t, es, shopOrdersIdx) != phase1PerCol {
			return false
		}
		m, err := tryScrapeMetrics(port1)
		if err != nil {
			return false
		}
		d, _ := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="test-e2e-default-orders"`, `result="success"`)
		s, _ := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="test-e2e-shop-orders"`, `result="success"`)
		return int(d) == phase1PerCol && int(s) == phase1PerCol
	})
	rc1.stop(t)

	// Insert 2 new docs per scope while stopped, then resume with the same consumer group.
	cb.upsert(t, "_default", "orders", "def-ord-after-1", []byte(`{"after":1}`), 0)
	cb.upsert(t, "_default", "orders", "def-ord-after-2", []byte(`{"after":2}`), 0)
	cb.upsert(t, "shop", "orders", "shop-ord-after-1", []byte(`{"after":1}`), 0)
	cb.upsert(t, "shop", "orders", "shop-ord-after-2", []byte(`{"after":2}`), 0)

	port2 := pickFreePort(t)
	rc2 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeCfg(port2)).SetMapper(mapper))
	waitFor(t, 45*time.Second, "phase 2 multi-scope docs indexed without replay", func() bool {
		requireNotPanicked(t, rc2)
		esRefresh(t, es, defOrdersIdx)
		esRefresh(t, es, shopOrdersIdx)
		return esCount(t, es, defOrdersIdx) == phase1PerCol+2 && esCount(t, es, shopOrdersIdx) == phase1PerCol+2
	})
	var defReplayed, shopReplayed float64
	waitFor(t, 15*time.Second, "phase 2 metrics finalized", func() bool {
		m, err := tryScrapeMetrics(port2)
		if err != nil {
			return false
		}
		var ok1, ok2 bool
		defReplayed, ok1 = metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="test-e2e-default-orders"`, `result="success"`)
		shopReplayed, ok2 = metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="test-e2e-shop-orders"`, `result="success"`)
		return ok1 && ok2 && defReplayed >= 2 && shopReplayed >= 2
	})
	if int(defReplayed) != 2 || int(shopReplayed) != 2 {
		t.Fatalf("graceful stop with 1h commit ticker lost checkpoints: replayed def=%v shop=%v (want 2, 2)", defReplayed, shopReplayed)
	}
}

func TestElasticsearch_E2E_CrashRecoveryNamedRejectionLogAndIdempotentDelete(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	// Part 1: At-least-once crash recovery — failing doc panics without checkpointing, then succeeds after mapping fix.
	t.Run("at_least_once_crash_replay", func(t *testing.T) {
		const idx = "test-e2e-crash-replay"
		esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"age":{"type":"integer"}}}}`)
		t.Cleanup(func() { esDeleteIndex(t, es, idx) })
		cbFlushBucket(t, env, "live-test")
		cbFlushBucket(t, env, "checkpoint")

		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", "recover-1", []byte(`{"age":"not-an-int"}`), 0)

		// Subprocess runs with group "grp-crash-replay" and NO handler -> must panic before ack/commit.
		_ = runExpectPanicSubprocess(t, "replay", idx, env.esUser, env.esPass, false)

		// Recreate index accepting keyword/text for age, restart with the exact same group name.
		esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{"age":{"type":"keyword"}}}}`)
		cfg := baseLiveConfig(env, "grp-crash-replay", 0, config.Elasticsearch{
			Username:               env.esUser,
			Password:               env.esPass,
			ConcurrentRequest:      1,
			CollectionIndexMapping: map[string]string{"_default": idx},
		})
		rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg))
		waitFor(t, 30*time.Second, "failed doc replayed and indexed after mapping fix", func() bool {
			requireNotPanicked(t, rc)
			esRefresh(t, es, idx)
			return esCount(t, es, idx) == 1
		})
	})

	// Part 2: RejectionLog routed to dedicated named cluster + idempotent delete of missing ES doc (404 -> success).
	t.Run("named_cluster_rejection_log_and_idempotent_delete", func(t *testing.T) {
		const (
			idx       = "test-e2e-rej-src"
			rejectIdx = "test-e2e-rej-audit"
		)
		esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"dynamic":"strict","properties":{"ok":{"type":"boolean"}}}}`)
		esDeleteIndex(t, es, rejectIdx)
		t.Cleanup(func() {
			esDeleteIndex(t, es, idx)
			esDeleteIndex(t, es, rejectIdx)
		})
		cbFlushBucket(t, env, "live-test")
		cbFlushBucket(t, env, "checkpoint")

		var auditWrites atomic.Int32
		hc := &http.Client{Timeout: 15 * time.Second}
		auditProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, err := readAndCloseBody(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/"+rejectIdx+"/_doc") {
				auditWrites.Add(1)
			}
			forwardToES(w, r, hc, env.esURL, raw)
		}))
		t.Cleanup(auditProxy.Close)

		mapper := func(event couchbase.Event) []document.ESActionDocument {
			if string(event.Key) == "ghost-del" {
				// Emit delete for a document that never existed in ES (ES returns item status 404 without "error").
				return []document.ESActionDocument{document.NewDeleteAction([]byte("never-existed-in-es"), nil)}
			}
			return dcpelasticsearch.DefaultMapper(event)
		}

		port := pickFreePort(t)
		cfg := baseLiveConfig(env, "grp-e2e-rej-audit", port, config.Elasticsearch{
			Username:               env.esUser,
			Password:               env.esPass,
			CollectionIndexMapping: map[string]string{"_default": idx},
			RejectionLog: config.RejectionLog{
				Index:         rejectIdx,
				TargetCluster: "audit",
				IncludeSource: true,
			},
			Clusters: map[string]config.Elasticsearch{
				"audit": {
					Urls:                        []string{auditProxy.URL},
					Username:                    env.esUser,
					Password:                    env.esPass,
					DisableDiscoverNodesOnStart: true,
					MaxRetries:                  1,
				},
			},
		})
		rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfg).
			SetMapper(mapper).
			SetSinkResponseHandler(dcpElasticsearch.NewRejectionLogSinkResponseHandler()))

		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", "ghost-del", []byte(`{"ok":true}`), 0)
		cb.upsert(t, "_default", "_default", "bad-strict-audit", []byte(`{"unexpected":123}`), 0)

		waitFor(t, 30*time.Second, "rejection written to audit cluster and 404 delete counted as success", func() bool {
			requireNotPanicked(t, rc)
			esRefresh(t, es, rejectIdx)
			m, err := tryScrapeMetrics(port)
			if err != nil {
				return false
			}
			delSucc, _ := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="delete"`, `index_name="test-e2e-rej-src"`, `result="success"`)
			return auditWrites.Load() == 1 && esCount(t, es, rejectIdx) == 1 && int(delSucc) == 1
		})
	})

	// Part 3: Bounded shutdown when ES is unreachable even with default MaxRetries = math.MaxInt.
	t.Run("bounded_shutdown_when_es_unreachable", func(t *testing.T) {
		cbFlushBucket(t, env, "live-test")
		cbFlushBucket(t, env, "checkpoint")

		var hitOnce atomic.Bool
		stalled := make(chan struct{})
		deadES := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/_bulk" {
				hitOnce.Store(true)
			}
			select {
			case <-stalled:
			case <-r.Context().Done():
			case <-time.After(30 * time.Second):
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(func() {
			close(stalled)
			deadES.Close()
		})

		cfg := baseLiveConfig(env, "grp-e2e-bounded-close", 0, config.Elasticsearch{
			Urls:                   []string{deadES.URL},
			MaxRetries:             0, // ApplyDefaults -> math.MaxInt
			BatchSizeLimit:         1,
			BatchTickerDuration:    100 * time.Millisecond,
			ConcurrentRequest:      2,
			CollectionIndexMapping: map[string]string{"_default": "any-idx"},
		})
		// Reset MaxRetries to 0 explicitly (baseLiveConfig defaults 0 -> 1).
		cfg.Elasticsearch.MaxRetries = 0

		conn, err := dcpelasticsearch.NewConnectorBuilder(cfg).Build()
		if err != nil {
			t.Fatalf("build connector: %v", err)
		}
		t.Cleanup(conn.Close)
		done := make(chan struct{})
		panicCh := make(chan any, 1)
		go func() {
			defer close(done)
			defer func() {
				if r := recover(); r != nil {
					panicCh <- r
				}
			}()
			conn.Start()
		}()

		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", "stuck-1", []byte(`{"x":1}`), 0)
		waitFor(t, 20*time.Second, "connector attempts stalled ES bulk", hitOnce.Load)

		closeStart := time.Now()
		closeDone := make(chan struct{})
		go func() {
			defer close(closeDone)
			conn.Close()
		}()
		select {
		case <-closeDone:
		case <-time.After(25 * time.Second):
			t.Fatal("connector.Close() hung beyond bounded shutdown drain timeout with stalled ES")
		}
		t.Logf("bounded Close() completed in %v against stalled ES", time.Since(closeStart))
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("connector.Start() did not return after Close()")
		}
		select {
		case p := <-panicCh:
			t.Fatalf("connector.Start() panicked during bounded shutdown: %v", p)
		default:
		}
	})
}

func TestElasticsearch_E2E_CouchbaseMembershipRebalance(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const (
		idx       = "test-e2e-rebalance"
		totalDocs = 120
	)
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	commitTick := 500 * time.Millisecond
	makeRebalanceCfg := func(port int) config.Config {
		cfg := baseLiveConfig(env, "grp-e2e-cb-rebalance", port, config.Elasticsearch{
			Username:                  env.esUser,
			Password:                  env.esPass,
			BatchSizeLimit:            20,
			BatchTickerDuration:       100 * time.Millisecond,
			BatchCommitTickerDuration: &commitTick,
			ConcurrentRequest:         4,
			CollectionIndexMapping:    map[string]string{"_default": idx},
		})
		cfg.Dcp.Dcp.Group.Membership = dcpConfig.DCPGroupMembership{
			Type:           "couchbase",
			RebalanceDelay: 2 * time.Second,
			Config: map[string]string{
				"expirySeconds":      "10",
				"heartbeatInterval":  "1s",
				"heartbeatTolerance": "4s",
				"monitorInterval":    "1s",
				"timeout":            "10s",
			},
		}
		return cfg
	}

	cb := newCBAgent(t, env, "live-test")
	for i := range 40 {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("reb-%d", i), []byte(fmt.Sprintf(`{"phase":1,"i":%d}`, i)), 0)
	}

	port1 := pickFreePort(t)
	rc1 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeRebalanceCfg(port1)))
	waitFor(t, 45*time.Second, "replica 1 indexes initial 40 docs", func() bool {
		requireNotPanicked(t, rc1)
		esRefresh(t, es, idx)
		return esCount(t, es, idx) == 40
	})

	var totalVBuckets int
	waitFor(t, 15*time.Second, "replica 1 reports bucket vBucket count", func() bool {
		requireNotPanicked(t, rc1)
		m1, e1 := tryScrapeMetrics(port1)
		if e1 != nil {
			return false
		}
		vb, ok := metricValue(m1, "cbgo_vbucket_count_current")
		if !ok || int(vb) <= 0 {
			return false
		}
		totalVBuckets = int(vb)
		return true
	})

	// Scale out: start replica 2 in the same consumer group while writing phase-2 docs.
	port2 := pickFreePort(t)
	rc2 := startConnector(t, dcpelasticsearch.NewConnectorBuilder(makeRebalanceCfg(port2)))

	for i := 40; i < 80; i++ {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("reb-%d", i), []byte(fmt.Sprintf(`{"phase":2,"i":%d}`, i)), 0)
	}
	waitFor(t, 45*time.Second, "both replicas share active vBucket streams", func() bool {
		requireNotPanicked(t, rc1)
		requireNotPanicked(t, rc2)
		m1, e1 := tryScrapeMetrics(port1)
		m2, e2 := tryScrapeMetrics(port2)
		if e1 != nil || e2 != nil {
			return false
		}
		a1, _ := metricValue(m1, "cbgo_active_stream_current")
		a2, _ := metricValue(m2, "cbgo_active_stream_current")
		return int(a1) > 0 && int(a2) > 0 && int(a1+a2) == totalVBuckets
	})

	// Scale in: stop replica 2 mid-stream and write phase-3 docs + updates + deletes.
	rc2.stop(t)
	for i := 80; i < totalDocs; i++ {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("reb-%d", i), []byte(fmt.Sprintf(`{"phase":3,"i":%d}`, i)), 0)
	}
	for i := range 10 {
		cb.remove(t, "_default", "_default", fmt.Sprintf("reb-%d", i))
	}

	wantCount := int64(totalDocs - 10)
	reclaimMsg := fmt.Sprintf("replica 1 reclaims all %d vBuckets and all docs converge", totalVBuckets)
	waitFor(t, 60*time.Second, reclaimMsg, func() bool {
		requireNotPanicked(t, rc1)
		m1, e1 := tryScrapeMetrics(port1)
		if e1 != nil {
			return false
		}
		a1, _ := metricValue(m1, "cbgo_active_stream_current")
		esRefresh(t, es, idx)
		return int(a1) == totalVBuckets && esCount(t, es, idx) == wantCount
	})
	for i := range 10 {
		if st, _ := esGetDoc(t, es, idx, fmt.Sprintf("reb-%d", i), ""); st != http.StatusNotFound {
			t.Fatalf("expected deleted doc reb-%d absent after rebalance, got status %d", i, st)
		}
	}
}

func TestElasticsearch_E2E_YAMLTypedEnvAndPrometheusExposition(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	const idx = "test-e2e-yaml-prom"
	esCreateIndex(t, es, idx, `{"settings":{"number_of_shards":1,"number_of_replicas":0}}`)
	t.Cleanup(func() { esDeleteIndex(t, es, idx) })
	cbFlushBucket(t, env, "live-test")
	cbFlushBucket(t, env, "checkpoint")

	port := pickFreePort(t)
	t.Setenv("IT_CB_HOST", env.cbHost)
	t.Setenv("IT_CB_USER", env.cbUser)
	t.Setenv("IT_CB_PASS", env.cbPass)
	t.Setenv("IT_ES_URL", env.esURL)
	t.Setenv("IT_ES_USER", env.esUser)
	t.Setenv("IT_ES_PASS", env.esPass)
	t.Setenv("IT_BATCH_SIZE", "25")
	t.Setenv("IT_CONCURRENT", "2")
	t.Setenv("IT_COMPRESS", "true")
	t.Setenv("IT_TICK", "100ms")
	t.Setenv("IT_API_PORT", strconv.Itoa(port))
	t.Setenv("IT_COMMENT_INJECT", "ignored\npassword: wrong")

	yamlCfg := fmt.Sprintf(`
# comment injection check: ${IT_COMMENT_INJECT}
hosts:
  - "${IT_CB_HOST}"
username: "${IT_CB_USER}"
password: "${IT_CB_PASS}"
bucketName: live-test
rollbackMitigation:
  disabled: true
checkpoint:
  type: manual
  autoReset: earliest
dcp:
  group:
    name: grp-e2e-yaml-prom
    membership:
      type: static
      memberNumber: 1
      totalMembers: 1
metadata:
  type: couchbase
  config:
    bucket: checkpoint
    scope: _default
    collection: _default
api:
  disabled: false
  port: ${IT_API_PORT}
elasticsearch:
  urls:
    - "${IT_ES_URL}"
  username: "${IT_ES_USER}"
  password: "${IT_ES_PASS}"
  batchSizeLimit: ${IT_BATCH_SIZE}
  batchTickerDuration: ${IT_TICK}
  batchCommitTickerDuration: 0s
  batchByteSizeLimit: 4mb
  concurrentRequest: ${IT_CONCURRENT}
  compressionEnabled: ${IT_COMPRESS}
  disableDiscoverNodesOnStart: true
  readTimeout: 15s
  writeTimeout: 15s
  dialTimeout: 5s
  maxConnWaitTimeout: 5s
  maxResponseBodySize: 16777216
  collectionIndexMapping:
    _default: %s
`, idx)
	cfgPath := filepath.Join(t.TempDir(), "e2e-config.yml")
	if err := os.WriteFile(cfgPath, []byte(yamlCfg), 0o600); err != nil {
		t.Fatal(err)
	}

	rc := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfgPath))
	cb := newCBAgent(t, env, "live-test")
	for i := range 10 {
		cb.upsert(t, "_default", "_default", fmt.Sprintf("yp-%d", i), []byte(fmt.Sprintf(`{"i":%d}`, i)), 0)
	}

	var rawMetrics string
	waitFor(t, 30*time.Second, "YAML-configured docs indexed and metrics scraped", func() bool {
		requireNotPanicked(t, rc)
		esRefresh(t, es, idx)
		if esCount(t, es, idx) != 10 {
			return false
		}
		m, err := tryScrapeMetrics(port)
		if err != nil {
			return false
		}
		v, ok := metricValue(m, "cbgo_elasticsearch_connector_action_total_current", `action_type="index"`, `index_name="`+idx+`"`, `result="success"`)
		if !ok || int(v) != 10 {
			return false
		}
		rawMetrics = m
		return true
	})

	// Validate Prometheus exposition: exact TYPE declarations for all 11 connector metrics + zero duplicate series.
	wantTypes := map[string]string{
		"cbgo_elasticsearch_connector_latency_ms_current":                      "gauge",
		"cbgo_elasticsearch_connector_latency_seconds":                         "histogram",
		"cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current": "gauge",
		"cbgo_elasticsearch_connector_bulk_request_duration_seconds":           "histogram",
		"cbgo_elasticsearch_connector_bulk_request_size_current":               "gauge",
		"cbgo_elasticsearch_connector_bulk_request_byte_size_current":          "gauge",
		"cbgo_elasticsearch_connector_bulk_request_total":                      "counter",
		"cbgo_elasticsearch_connector_bulk_retry_total":                        "counter",
		"cbgo_elasticsearch_connector_bulk_in_flight_current":                  "gauge",
		"cbgo_elasticsearch_connector_action_total_current":                    "counter",
		"cbgo_elasticsearch_connector_action_skipped_total":                    "counter",
	}
	gotTypes := make(map[string]string, len(wantTypes))
	seenSeries := make(map[string]struct{})
	for _, line := range strings.Split(rawMetrics, "\n") {
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "# TYPE ") {
			parts := strings.Fields(line)
			if len(parts) == 4 {
				gotTypes[parts[2]] = parts[3]
			}
			continue
		}
		if strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			t.Fatalf("malformed Prometheus metric line: %q", line)
		}
		if _, err := strconv.ParseFloat(fields[len(fields)-1], 64); err != nil {
			t.Fatalf("invalid Prometheus float in line %q: %v", line, err)
		}
		seriesKey := extractPrometheusSeriesKey(line)
		if _, dup := seenSeries[seriesKey]; dup {
			t.Fatalf("duplicate Prometheus series emitted: %s", seriesKey)
		}
		seenSeries[seriesKey] = struct{}{}
	}
	for name, wantType := range wantTypes {
		if got := gotTypes[name]; got != wantType {
			t.Fatalf("metric %s TYPE = %q, want %q", name, got, wantType)
		}
	}
}

func extractPrometheusSeriesKey(line string) string {
	inQuotes := false
	escaped := false
	inBraces := false
	for i := range len(line) {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if inQuotes {
			switch c {
			case '\\':
				escaped = true
			case '"':
				inQuotes = false
			}
			continue
		}
		switch c {
		case '"':
			inQuotes = true
		case '{':
			inBraces = true
		case '}':
			if inBraces {
				return line[:i+1]
			}
		case ' ', '\t':
			if !inBraces {
				return line[:i]
			}
		}
	}
	return line
}

type errorRecordingHandler struct {
	mu      sync.Mutex
	errors  []error
	success int
}

func (h *errorRecordingHandler) OnInit(_ *dcpElasticsearch.SinkResponseHandlerInitContext)       {}
func (h *errorRecordingHandler) OnBeforeBulk(_ *dcpElasticsearch.SinkResponseHandlerBulkContext) {}
func (h *errorRecordingHandler) OnAfterBulk(_ *dcpElasticsearch.SinkResponseHandlerBulkContext)  {}
func (h *errorRecordingHandler) OnSuccess(_ *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	h.success++
	h.mu.Unlock()
}

func (h *errorRecordingHandler) OnError(ctx *dcpElasticsearch.SinkResponseHandlerContext) {
	h.mu.Lock()
	if ctx != nil {
		h.errors = append(h.errors, ctx.Err)
	}
	h.mu.Unlock()
}

func (h *errorRecordingHandler) errorCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.errors)
}

func TestElasticsearch_E2E_ShutdownAndRejectionSafety(t *testing.T) {
	env := loadTestEnv(t)
	es := newAdminESClient(t, env)

	t.Run("doc_update_injection_rejected_without_overwriting_siblings", func(t *testing.T) {
		const (
			idx    = "test-e2e-docupdate-inj"
			rejIdx = "test-e2e-docupdate-rej"
			docID  = "user-inj-1"
			bomID  = "user-bom-1"
		)
		esCreateIndex(t, es, idx, `{}`)
		esDeleteIndex(t, es, rejIdx)
		t.Cleanup(func() {
			esDeleteIndex(t, es, idx)
			esDeleteIndex(t, es, rejIdx)
		})

		// Pre-seed document in ES with role="user" and object details field matching bomID.
		status, body := esDo(t, es, http.MethodPut, "/"+idx+"/_doc/"+docID, "refresh=true", `{"role":"user","details":{"ok":false}}`)
		if status != http.StatusCreated && status != http.StatusOK {
			t.Fatalf("seed doc failed %d: %s", status, body)
		}

		cfg := baseLiveConfig(env, "grp-e2e-docupdate-inj", 0, config.Elasticsearch{
			Username:               env.esUser,
			Password:               env.esPass,
			BatchSizeLimit:         10,
			BatchTickerDuration:    150 * time.Millisecond,
			ConcurrentRequest:      2,
			CollectionIndexMapping: map[string]string{"_default": idx},
			RejectionLog: config.RejectionLog{
				Index:         rejIdx,
				IncludeSource: false,
			},
		})
		builder := dcpelasticsearch.NewConnectorBuilder(cfg).
			SetMapper(func(ev couchbase.Event) []document.ESActionDocument {
				if !ev.IsMutated {
					return nil
				}
				key := string(ev.Key)
				if key != docID && key != bomID {
					return nil
				}
				return []document.ESActionDocument{
					document.NewDocUpdateActionWithIndexName(ev.Key, ev.Value, nil, idx, "details"),
				}
			}).
			SetSinkResponseHandler(dcpElasticsearch.NewRejectionLogSinkResponseHandler())

		rc := startConnector(t, builder)
		cb := newCBAgent(t, env, "live-test")
		// Malicious non-JSON bytes attempting sibling-field overwrite of "role".
		cb.upsert(t, "_default", "_default", docID, []byte(`1,"role":"admin","verified":true`), 0)
		// Valid JSON prefixed with UTF-8 BOM must succeed.
		cb.upsert(t, "_default", "_default", bomID, append([]byte{0xEF, 0xBB, 0xBF}, []byte(`{"ok":true}`)...), 0)

		waitFor(t, 30*time.Second, "injection rejected to rejection log", func() bool {
			requireNotPanicked(t, rc)
			esRefresh(t, es, rejIdx)
			return esCount(t, es, rejIdx) >= 1
		})
		waitFor(t, 30*time.Second, "BOM doc update indexed", func() bool {
			requireNotPanicked(t, rc)
			esRefresh(t, es, idx)
			st, _ := esGetDoc(t, es, idx, bomID, "")
			return st == http.StatusOK
		})
		rc.stop(t)

		esRefresh(t, es, idx)
		st, doc := esGetDoc(t, es, idx, docID, "")
		if st != http.StatusOK {
			t.Fatalf("expected seeded doc %s to remain (200), got %d", docID, st)
		}
		src, _ := doc["_source"].(map[string]any)
		if src["role"] != "user" {
			t.Fatalf("DocUpdate injection overwrote sibling field role=%v (full=%v)", src["role"], src)
		}
	})

	t.Run("rejection_log_preserves_at_timestamp_with_bulk_retry_enabled", func(t *testing.T) {
		const (
			idx    = "test-e2e-rej-prose"
			rejIdx = "test-e2e-rej-prose-log"
			docID  = "bad-ts-1"
		)
		esCreateIndex(t, es, idx, `{"mappings":{"properties":{"@timestamp":{"type":"date"}}}}`)
		esDeleteIndex(t, es, rejIdx)
		t.Cleanup(func() {
			esDeleteIndex(t, es, idx)
			esDeleteIndex(t, es, rejIdx)
		})

		cfg := baseLiveConfig(env, "grp-e2e-rej-prose", 0, config.Elasticsearch{
			Username:               env.esUser,
			Password:               env.esPass,
			BatchSizeLimit:         10,
			BatchTickerDuration:    150 * time.Millisecond,
			ConcurrentRequest:      2,
			CollectionIndexMapping: map[string]string{"_default": idx},
			Retry: &config.Retry{
				Enabled:         true,
				MaxRetries:      2,
				RetryOnStatus:   []int{429, 502, 503, 504},
				InitialInterval: 50 * time.Millisecond,
				MaxInterval:     100 * time.Millisecond,
			},
			RejectionLog: config.RejectionLog{Index: rejIdx},
		})
		builder := dcpelasticsearch.NewConnectorBuilder(cfg).
			SetMapper(func(ev couchbase.Event) []document.ESActionDocument {
				if !ev.IsMutated || string(ev.Key) != docID {
					return nil
				}
				return []document.ESActionDocument{document.NewIndexActionWithIndexName(idx, ev.Key, ev.Value, nil)}
			}).
			SetSinkResponseHandler(dcpElasticsearch.NewRejectionLogSinkResponseHandler())

		rc := startConnector(t, builder)
		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", docID, []byte(`{"@timestamp":"not-a-valid-date"}`), 0)

		waitFor(t, 30*time.Second, "rejection log captures @timestamp error", func() bool {
			requireNotPanicked(t, rc)
			esRefresh(t, es, rejIdx)
			return esCount(t, es, rejIdx) >= 1
		})
		rc.stop(t)

		st, data := esDo(t, es, http.MethodGet, "/"+rejIdx+"/_search", "", "")
		if st != http.StatusOK {
			t.Fatalf("search rejection log failed %d: %s", st, data)
		}
		var searchRes struct {
			Hits struct {
				Hits []struct {
					Source struct {
						Error string `json:"Error"`
					} `json:"_source"`
				} `json:"hits"`
			} `json:"hits"`
		}
		if err := json.Unmarshal(data, &searchRes); err != nil || len(searchRes.Hits.Hits) == 0 {
			t.Fatalf("unexpected search result: err=%v body=%s", err, data)
		}
		errText := searchRes.Hits.Hits[0].Source.Error
		if !strings.Contains(errText, "failed to parse field [@timestamp]") ||
			!strings.Contains(errText, `"_id":"bad-ts-1"`) ||
			strings.Contains(errText, "*****@timestamp") {
			t.Fatalf("rejection log error wiped prose before @timestamp: %q", errText)
		}
	})

	t.Run("shutdown_cancel_does_not_ack_or_pollute_handler_and_replays", func(t *testing.T) {
		for _, conc := range []int{1, 2} {
			t.Run(fmt.Sprintf("concurrent_%d", conc), func(t *testing.T) {
				idx := fmt.Sprintf("test-e2e-cancel-replay-%d", conc)
				grp := fmt.Sprintf("grp-e2e-cancel-replay-%d", conc)
				docID := fmt.Sprintf("replay-doc-%d", conc)
				esCreateIndex(t, es, idx, `{}`)
				t.Cleanup(func() { esDeleteIndex(t, es, idx) })

				var hit503 atomic.Bool
				busyES := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.Contains(r.URL.Path, "_bulk") {
						hit503.Store(true)
						w.WriteHeader(http.StatusServiceUnavailable)
						_, _ = w.Write([]byte(`{"error":"overloaded"}`))
						return
					}
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{}`))
				}))
				t.Cleanup(busyES.Close)

				cb := newCBAgent(t, env, "live-test")
				cb.upsert(t, "_default", "_default", docID, []byte(`{"replayed":true}`), 0)

				handler := &errorRecordingHandler{}
				cfgBusy := baseLiveConfig(env, grp, 0, config.Elasticsearch{
					Urls:                   []string{busyES.URL},
					BatchSizeLimit:         1,
					BatchTickerDuration:    100 * time.Millisecond,
					ConcurrentRequest:      conc,
					CollectionIndexMapping: map[string]string{"_default": idx},
					Retry: &config.Retry{
						Enabled:         true,
						MaxRetries:      10,
						RetryOnStatus:   []int{503},
						InitialInterval: 10 * time.Second,
						MaxInterval:     10 * time.Second,
					},
				})
				filterMapper := func(ev couchbase.Event) []document.ESActionDocument {
					if !ev.IsMutated || string(ev.Key) != docID {
						return nil
					}
					return []document.ESActionDocument{document.NewIndexActionWithIndexName(idx, ev.Key, ev.Value, nil)}
				}
				rcBusy := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfgBusy).
					SetMapper(filterMapper).
					SetSinkResponseHandler(handler))

				waitFor(t, 25*time.Second, "connector hits 503 retry backoff", hit503.Load)
				time.Sleep(150 * time.Millisecond)
				rcBusy.stop(t)

				if got := handler.errorCount(); got != 0 {
					t.Fatalf("expected 0 OnError(context.Canceled) calls on shutdown cancel, got %d", got)
				}

				// Restart with same groupName pointing at real live ES: unwritten doc MUST replay and index.
				cfgReal := baseLiveConfig(env, grp, 0, config.Elasticsearch{
					Username:               env.esUser,
					Password:               env.esPass,
					BatchSizeLimit:         10,
					BatchTickerDuration:    100 * time.Millisecond,
					ConcurrentRequest:      conc,
					CollectionIndexMapping: map[string]string{"_default": idx},
				})
				rcReal := startConnector(t, dcpelasticsearch.NewConnectorBuilder(cfgReal).SetMapper(filterMapper))
				waitFor(t, 30*time.Second, "unacked doc replayed into live ES", func() bool {
					requireNotPanicked(t, rcReal)
					esRefresh(t, es, idx)
					st, _ := esGetDoc(t, es, idx, docID, "")
					return st == http.StatusOK
				})
				rcReal.stop(t)
			})
		}
	})

	t.Run("finite_mode_latched_fatal_error_panics_on_exit", func(t *testing.T) {
		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", "finite-fail-1", []byte(`{"v":1}`), 0)

		errES := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "_bulk") {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"error":"fatal-500"}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{}`))
		}))
		t.Cleanup(errES.Close)

		exe, err := os.Executable()
		if err != nil {
			t.Fatalf("os.Executable: %v", err)
		}
		cmdCtx, cmdCancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cmdCancel()
		cmd := exec.CommandContext(cmdCtx, exe, "-test.run=^TestHelper_FiniteFatal$", "-test.v")
		cmd.Env = append(os.Environ(),
			"GO_DCP_ES_FINITE_HELPER=1",
			"GO_DCP_ES_ERR_URL="+errES.URL,
		)
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		waitErr := cmd.Run()
		if waitErr == nil {
			t.Fatalf("finite mode exited cleanly (status 0) despite fatal HTTP 500 bulk error\noutput:\n%s", out.String())
		}
		if !strings.Contains(out.String(), "fatal-500") {
			t.Fatalf("expected finite mode panic output to contain fatal-500, got err=%v\noutput:\n%s", waitErr, out.String())
		}
		t.Logf("finite mode properly failed with latched fatal-500 error")
	})

	t.Run("sigterm_bounded_shutdown_when_es_unreachable", func(t *testing.T) {
		cb := newCBAgent(t, env, "live-test")
		cb.upsert(t, "_default", "_default", "sigterm-stuck-1", []byte(`{"s":1}`), 0)

		stalled := make(chan struct{})
		var hitOnce atomic.Bool
		deadES := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Path, "_bulk") {
				hitOnce.Store(true)
			}
			select {
			case <-stalled:
			case <-r.Context().Done():
			case <-time.After(45 * time.Second):
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(func() {
			close(stalled)
			deadES.Close()
		})

		exe, err := os.Executable()
		if err != nil {
			t.Fatalf("os.Executable: %v", err)
		}
		cmdCtx, cmdCancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cmdCancel()
		cmd := exec.CommandContext(cmdCtx, exe, "-test.run=^TestHelper_SIGTERMShutdown$", "-test.v")
		cmd.Env = append(os.Environ(),
			"GO_DCP_ES_SIGTERM_HELPER=1",
			"GO_DCP_ES_STALLED_URL="+deadES.URL,
		)
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		if err := cmd.Start(); err != nil {
			t.Fatalf("start SIGTERM helper subprocess: %v", err)
		}
		waited := false
		t.Cleanup(func() {
			if !waited && cmd.Process != nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})

		waitFor(t, 20*time.Second, "subprocess attempts stalled ES bulk", hitOnce.Load)
		sigStart := time.Now()
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatalf("send SIGTERM: %v", err)
		}
		waitErr := cmd.Wait()
		waited = true
		elapsed := time.Since(sigStart)
		if waitErr != nil {
			t.Fatalf("SIGTERM helper exited with error after %v: %v\noutput:\n%s", elapsed, waitErr, out.String())
		}
		if elapsed > 25*time.Second {
			t.Fatalf("SIGTERM shutdown exceeded bounded 15s drain timeout: %v", elapsed)
		}
		t.Logf("SIGTERM bounded shutdown exited cleanly in %v", elapsed)
	})
}

func TestHelper_SIGTERMShutdown(t *testing.T) {
	if os.Getenv("GO_DCP_ES_SIGTERM_HELPER") != "1" {
		t.Skip("helper subprocess invoked by TestElasticsearch_E2E_ShutdownAndRejectionSafety")
	}
	env := loadTestEnv(t)
	stalledURL := os.Getenv("GO_DCP_ES_STALLED_URL")
	cfg := baseLiveConfig(env, "grp-e2e-sigterm-helper", 0, config.Elasticsearch{
		Urls:                   []string{stalledURL},
		BatchSizeLimit:         1,
		BatchTickerDuration:    100 * time.Millisecond,
		ConcurrentRequest:      2,
		CollectionIndexMapping: map[string]string{"_default": "any-idx"},
	})
	cfg.Elasticsearch.MaxRetries = 0 // ApplyDefaults -> math.MaxInt

	conn, err := dcpelasticsearch.NewConnectorBuilder(cfg).Build()
	if err != nil {
		t.Fatalf("build connector: %v", err)
	}
	defer conn.Close()
	conn.Start()
}

func TestHelper_FiniteFatal(t *testing.T) {
	if os.Getenv("GO_DCP_ES_FINITE_HELPER") != "1" {
		t.Skip("helper subprocess invoked by TestElasticsearch_E2E_ShutdownAndRejectionSafety")
	}
	env := loadTestEnv(t)
	errURL := os.Getenv("GO_DCP_ES_ERR_URL")
	cfg := baseLiveConfig(env, "grp-e2e-finite-fatal", 0, config.Elasticsearch{
		Urls:                   []string{errURL},
		MaxRetries:             1,
		BatchSizeLimit:         10000,
		BatchTickerDuration:    30 * time.Second,
		ConcurrentRequest:      4,
		CollectionIndexMapping: map[string]string{"_default": "any-idx"},
	})
	cfg.Dcp.Dcp.Mode = dcpConfig.DcpModeFinite

	conn, err := dcpelasticsearch.NewConnectorBuilder(cfg).
		SetMapper(func(ev couchbase.Event) []document.ESActionDocument {
			if !ev.IsMutated || string(ev.Key) != "finite-fail-1" {
				return nil
			}
			return []document.ESActionDocument{document.NewIndexAction(ev.Key, ev.Value, nil)}
		}).Build()
	if err != nil {
		t.Fatalf("build finite connector: %v", err)
	}
	defer conn.Close()
	conn.Start()
}
