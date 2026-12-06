package client

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/valyala/fasthttp"
)

func TestClient_SeedValidationAndCredentialRedaction(t *testing.T) {
	if _, err := NewElasticClient(nil); err == nil {
		t.Fatal("expected error for nil *config.Config")
	}
	if _, err := NewElasticClientFromElasticsearch(nil); err == nil {
		t.Fatal("expected error for nil *config.Elasticsearch")
	}

	for _, raw := range []string{
		"https://admin:s3cr3tpass@es.local:badport",
		"https://admin:s3cr3tpass/123@es.local:9200",
		"https://admin:s3cr3tpass?q=1@es.local:9200",
		"https://admin:s3cr3tpass#frag@es.local:9200",
	} {
		_, err := NewClient(Config{Addresses: []string{raw}})
		if err == nil || strings.Contains(err.Error(), "s3cr3tpass") {
			t.Fatalf("expected sanitized parse error for %q, got %v", raw, err)
		}
	}

	// Mixed http:// and https:// seeds must fail closed even when TLS is nil.
	if _, err := NewClient(Config{
		Addresses: []string{"https://es1:9200", "http://es2:9200"},
		Username:  "u",
		Password:  "p",
	}); err == nil {
		t.Fatal("expected error for mixed http and https seed pool")
	}

	// RFC 6874 IPv6 zone ID preserves zone case, re-encodes %25, and enables allowLinkLocal.
	zClient, err := NewClient(Config{
		Addresses:    []string{"http://[fe80::1%25enP1s0]:09200", "http://[fe80::1%25enP1s0]:9200"},
		DisableRetry: true,
	})
	if err != nil {
		t.Fatalf("expected valid IPv6 zone seed URL, got %v", err)
	}
	defer zClient.Close()
	if got := zClient.URLs(); len(got) != 1 || got[0] != "http://[fe80::1%25enP1s0]:9200" {
		t.Fatalf("unexpected normalized IPv6 zone URL: %v", got)
	}
	if !zClient.pool.allowLinkLocal {
		t.Fatal("expected allowLinkLocal=true for link-local IPv6 zone seed")
	}
	// fasthttp lowercases u.host to enp1s0; resolveSeedHostPort must match and restore enP1s0.
	if resolved, ok := zClient.pool.resolveSeedHostPort("[fe80::1%enp1s0]:9200"); !ok || resolved != "[fe80::1%enP1s0]:9200" {
		t.Fatalf("expected restored mixed-case IPv6 zone dial addr, got ok=%t resolved=%q", ok, resolved)
	}
	if _, err := NewClient(Config{Addresses: []string{"http://[fe80::1%25a%25b]:9200"}}); err == nil {
		t.Fatal("expected error for embedded %25 inside IPv6 zone ID")
	}

	// Per-node distinct auth preserved on discovery when seed omits default port or uses non-canonical IPv6.
	authPool, err := newNodePool([]string{
		"https://u1:p1@10.0.0.1",
		"https://u2:p2@[2001:0db8::1]:9200",
	}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if authPool.seedAuths["https://10.0.0.1:443"] != encodeBasicAuth("u1", "p1") {
		t.Fatalf("missing canonical explicit-port auth for default-port seed: %+v", authPool.seedAuths)
	}
	if authPool.seedAuths["https://[2001:db8::1]:9200"] != encodeBasicAuth("u2", "p2") {
		t.Fatalf("missing canonical IPv6 auth for non-canonical seed: %+v", authPool.seedAuths)
	}

	// NewElasticClientFromElasticsearch disables client-level retries only on bulk
	// endpoints when Retry.Enabled=true, keeping retries active for non-bulk calls
	// (such as RejectionLogSinkResponseHandler.Index / OnInit).
	var infoHits atomic.Int32
	srv503 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		infoHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv503.Close()
	retryClient, err := NewElasticClientFromElasticsearch(&config.Elasticsearch{
		Urls:                        []string{srv503.URL},
		MaxRetries:                  2,
		DisableDiscoverNodesOnStart: true,
		Retry:                       &config.Retry{Enabled: true, MaxRetries: 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer retryClient.Close()
	if retryClient.RetryEnabled() {
		t.Fatal("expected bulk client-level retry disabled when selective bulk retry is enabled")
	}
	resp, err := retryClient.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if infoHits.Load() != 3 {
		t.Fatalf("expected non-bulk Info() to retain client retries (3 attempts), got %d", infoHits.Load())
	}

	badAddrs := []string{
		"http://:9200",
		"http://es:",
		"http://es:99999",
		"http://es1:9200,es2:9200",
		"https://admin:1234/secret@es.local:9200",
		"http://es.local:9200/\nfoo",
		"http://es.local:9200?foo=bar",
		"http://es.local:9200#frag",
	}
	for _, addr := range badAddrs {
		if _, err := NewClient(Config{Addresses: []string{addr}}); err == nil {
			t.Fatalf("expected error for invalid seed %q", addr)
		}
	}

	// TLS config with http:// seed must fail.
	if _, err := NewClient(Config{
		Addresses: []string{"http://localhost:9200"},
		TLS:       &config.TLS{SkipVerify: true},
	}); err == nil {
		t.Fatal("expected error for http seed with TLS config")
	}

	// Case-insensitive seed deduplication.
	c, err := NewClient(Config{
		Addresses:    []string{"http://ES.LOCAL:9200", "http://es.local:9200"},
		DisableRetry: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if got := c.URLs(); len(got) != 1 || got[0] != "http://es.local:9200" {
		t.Fatalf("expected deduplicated lowercase URL, got %v", got)
	}

	// Config String() / LogValue() redact password and URL userinfo.
	cfg := Config{
		Addresses: []string{"https://u:urlpw@es:9200?token=tokpw"},
		Username:  "u",
		Password:  "bodypw",
		TLS:       &config.TLS{Key: []byte("PRIVATE-KEY")},
	}
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "cfg", cfg)
	cfgJSON, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{cfg.String(), buf.String(), string(cfgJSON)} {
		for _, secret := range []string{"urlpw", "tokpw", "bodypw", "PRIVATE-KEY"} {
			if strings.Contains(s, secret) {
				t.Fatalf("leaked secret %q in %s", secret, s)
			}
		}
	}
}

func TestClient_TLSMinVersionAndPartialMTLS(t *testing.T) {
	if _, err := buildTLSConfig(nil); err == nil {
		t.Fatal("expected error for nil TLS config")
	}
	if _, err := buildTLSConfig(&config.TLS{Cert: []byte("cert-only")}); err == nil {
		t.Fatal("expected error for cert without key")
	}
	if _, err := buildTLSConfig(&config.TLS{Key: []byte("key-only")}); err == nil {
		t.Fatal("expected error for key without cert")
	}
	tc, err := buildTLSConfig(&config.TLS{SkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	if tc.MinVersion != tls.VersionTLS12 {
		t.Fatalf("expected TLS MinVersion 1.2, got %d", tc.MinVersion)
	}

	// Corrupted trailing PEM block in CaCert must be rejected instead of silently ignored.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	validPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	corruptBundle := append(append([]byte(nil), validPEM...), []byte("\n-----BEGIN CERTIFICATE-----\nnot-valid\n-----END CERTIFICATE-----\n")...)
	if _, err := buildTLSConfig(&config.TLS{CaCert: corruptBundle}); err == nil {
		t.Fatal("expected error for corrupted trailing CA cert block")
	}
	keyBundle := append(append([]byte(nil), validPEM...), []byte("\n-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n")...)
	if _, err := buildTLSConfig(&config.TLS{CaCert: keyBundle}); err == nil {
		t.Fatal("expected error for unexpected PRIVATE KEY block in CaCert")
	}
	// Corrupted leading PEM block before a valid cert must also be rejected (pem.Decode skips it otherwise).
	leadingCorrupt := append([]byte("-----BEGIN CERTIFICATE-----\n!!!bad-base64!!!\n-----END CERTIFICATE-----\n"), validPEM...)
	if _, err := buildTLSConfig(&config.TLS{CaCert: leadingCorrupt}); err == nil {
		t.Fatal("expected error for corrupted leading CA cert block")
	}
	// Leading and trailing # comments around valid certs are accepted.
	commented := append(append([]byte("# Root CA bundle\n"), validPEM...), []byte("\n# End of bundle\n")...)
	if _, err := buildTLSConfig(&config.TLS{CaCert: commented}); err != nil {
		t.Fatalf("expected # comments in CA bundle accepted, got %v", err)
	}
	// Leading malformed PEM marker typos (4 dashes or missing space) must be rejected.
	for name, prefix := range map[string]string{
		"four_dashes":   "----BEGIN CERTIFICATE-----\nAAAA\n----END CERTIFICATE-----\n",
		"missing_space": "-----BEGINCERTIFICATE-----\nAAAA\n-----ENDCERTIFICATE-----\n",
	} {
		bundle := append([]byte(prefix), validPEM...)
		if _, err := buildTLSConfig(&config.TLS{CaCert: bundle}); err == nil {
			t.Fatalf("expected malformed leading PEM prefix %s rejected", name)
		}
	}
	// OpenSSL metadata preamble followed by a #-commented disabled cert must be accepted.
	mixedPreamble := append([]byte("subject=CN = Root CA\n# -----BEGIN CERTIFICATE-----\n# disabled\n# -----END CERTIFICATE-----\n"), validPEM...)
	if _, err := buildTLSConfig(&config.TLS{CaCert: mixedPreamble}); err != nil {
		t.Fatalf("expected OpenSSL preamble + # commented cert accepted, got %v", err)
	}
	// Benign header/divider lines containing "---" and substrings "end"/"begin" must be accepted.
	for name, header := range map[string]string{
		"trendyol_divider": "--- Trendyol Internal CA ---\n",
		"backend_divider":  "--- Backend Root CA ---\n",
		"vendor_divider":   "--- Vendor CA ---\n",
		"extended_subject": "Subject: CN = ACME --- Extended Root CA\n",
	} {
		bundle := append([]byte(header), validPEM...)
		if _, err := buildTLSConfig(&config.TLS{CaCert: bundle}); err != nil {
			t.Fatalf("expected benign preamble %s accepted, got %v", name, err)
		}
	}
	// Loose malformed PEM marker lines remain rejected.
	for name, badHeader := range map[string]string{
		"spaced_begin": "--- BEGIN CERT ---\nAAAA\n--- END CERT ---\n",
		"prefixed_end": "note -----END CERTIFICATE-----\n",
	} {
		bundle := append([]byte(badHeader), validPEM...)
		if _, err := buildTLSConfig(&config.TLS{CaCert: bundle}); err == nil {
			t.Fatalf("expected malformed marker %s rejected", name)
		}
	}
}

func TestDiscovery_PublishAddressValidationAndDeduplication(t *testing.T) {
	bad := []string{
		"",
		"es/10.0.0.1:9200/extra",
		"user:pass@10.0.0.1:9200",
		"10.0.0.1:9200?x=1",
		"10.0.0.1:9200#frag",
		":9200",
		"10.0.0.1:0",
		"10.0.0.1:70000",
		"0.0.0.0:9200",
		"[::]:9200",
		"169.254.169.254:80",
		"[fd00:ec2::254]:80",
		"100.100.100.200:80",
		"0.0.0.1:9200",
		"[fe80::1]:9200",
		"[fe80::1%25eth0]:80",
		"[::ffff:169.254.169.254%25eth0]:80",
		"[::%25eth0]:9200",
		"127.0.0.1:9200",
		"[::1]:9209",
		"[::ffff:127.0.0.1]:9200",
		"224.0.1.1:9200",
		"[ff0e::1]:9200",
		"255.255.255.255:9200",
		"localhost:9200",
		"sub.localhost:9200",
		"metadata.google.internal:80",
		"0xa9fea9fe:80",
		"2852039166:80",
		"127.1:9200",
		"-evil.example.com:9200",
		"10.0.0.1:+9200",
		"10.0.0.1:9200\n",
	}
	for _, raw := range bad {
		if got := parsePublishAddress(raw, false, false); got != "" {
			t.Fatalf("expected %q rejected, got %q", raw, got)
		}
	}
	if got := parsePublishAddress("169.254.169.254:9200", true, false); got != "169.254.169.254:9200" {
		t.Fatalf("expected link-local allowed when seed is link-local, got %q", got)
	}
	// Non-link-local cloud IMDS endpoints must stay blocked even when allowLinkLocal is true.
	for _, imds := range []string{
		"[fd00:ec2::254]:80",
		"100.100.100.200:80",
		"metadata.google.internal:80",
		"metadata.goog:80",
	} {
		if got := parsePublishAddress(imds, true, false); got != "" {
			t.Fatalf("expected cloud metadata %q blocked even with allowLinkLocal=true, got %q", imds, got)
		}
	}
	if got := parsePublishAddress("node1/10.0.0.5:9200", false, false); got != "10.0.0.5:9200" {
		t.Fatalf("unexpected valid IPv4 publish address: %q", got)
	}
	if got := parsePublishAddress("[::1]:9209", false, true); got != "[::1]:9209" {
		t.Fatalf("unexpected valid loopback IPv6 publish address: %q", got)
	}
	if got := parsePublishAddress("es-node-1.prod.svc:9200", false, false); got != "es-node-1.prod.svc:9200" {
		t.Fatalf("unexpected valid hostname publish address: %q", got)
	}

	// jitteredDiscoveryDelay must never wrap negative near math.MaxInt64.
	for _, iv := range []time.Duration{math.MaxInt64, math.MaxInt64 - 1, 8384883669867977915} {
		if d := jitteredDiscoveryDelay(iv); d < iv {
			t.Fatalf("jitteredDiscoveryDelay(%d) overflowed to %d", iv, d)
		}
	}

	// discoverFromNode checks requireHTTPS BEFORE issuing HTTP call with auth header.
	var downgradedCalled atomic.Bool
	httpsClient, err := NewClient(Config{
		Addresses:    []string{"https://seed:9200"},
		Username:     "u",
		Password:     "p",
		DisableRetry: true,
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			downgradedCalled.Store(true)
			return nil, errors.New("should not be called")
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer httpsClient.Close()
	if _, err := httpsClient.discoverFromNode(context.Background(), context.Background(), &node{
		baseURL:    "http://downgrade:9200",
		scheme:     schemeHTTP,
		authHeader: "Basic dTpw",
	}); err == nil || downgradedCalled.Load() {
		t.Fatalf("expected downgrade refused before HTTP call: err=%v called=%t", err, downgradedCalled.Load())
	}

	// DiscoverNodes falls back to immutable initial seed after all discovered nodes rotate away.
	var phase atomic.Int32
	rotClient, err := NewClient(Config{
		Addresses:    []string{"http://seed.es.local:9200"},
		DisableRetry: true,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Host {
			case "seed.es.local:9200":
				if phase.Load() == 0 {
					return &http.Response{
						StatusCode: http.StatusOK,
						Body:       io.NopCloser(strings.NewReader(`{"nodes":{"n1":{"roles":["data"],"http":{"publish_address":"10.0.0.10:9200"}}}}`)),
						Header:     http.Header{},
					}, nil
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Body:       io.NopCloser(strings.NewReader(`{"nodes":{"n2":{"roles":["data"],"http":{"publish_address":"10.0.0.20:9200"}}}}`)),
					Header:     http.Header{},
				}, nil
			default:
				return nil, errors.New("connection refused")
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer rotClient.Close()
	if err := rotClient.DiscoverNodes(context.Background()); err != nil {
		t.Fatalf("initial discovery failed: %v", err)
	}
	phase.Store(1)
	if err := rotClient.DiscoverNodes(context.Background()); err != nil {
		t.Fatalf("seed fallback discovery failed: %v", err)
	}
	if got := rotClient.URLs(); len(got) != 1 || got[0] != "http://10.0.0.20:9200" {
		t.Fatalf("expected pool recovered via seed fallback, got %v", got)
	}

	// DiscoverNodes reserves timeout budget for fallbackSeeds even when active discovered nodes stall.
	stallRelease := make(chan struct{})
	defer close(stallRelease)
	stallSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-stallRelease:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusGatewayTimeout)
	}))
	defer stallSrv.Close()
	stallHost := strings.TrimPrefix(stallSrv.URL, "http://")

	var seedPhase atomic.Int32
	seedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if seedPhase.Load() == 0 {
			_, _ = w.Write([]byte(`{"nodes":{"s":{"roles":["data"],"http":{"publish_address":"` + stallHost + `"}}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"nodes":{"ok":{"roles":["data"],"http":{"publish_address":"10.0.0.99:9200"}}}}`))
	}))
	defer seedSrv.Close()

	fbClient, err := NewClient(Config{Addresses: []string{seedSrv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fbClient.Close()
	if err := fbClient.DiscoverNodes(context.Background()); err != nil {
		t.Fatalf("initial discovery failed: %v", err)
	}
	seedPhase.Store(1)
	discCtx, discCancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	defer discCancel()
	if err := fbClient.DiscoverNodes(discCtx); err != nil {
		t.Fatalf("fallback seed discovery starved by stalling active node: %v", err)
	}
	if got := fbClient.URLs(); len(got) != 1 || got[0] != "http://10.0.0.99:9200" {
		t.Fatalf("expected recovery to 10.0.0.99:9200, got %v", got)
	}

	// Each seed queried at most once when one fails with 403 and error body is truncated.
	var hits atomic.Int32
	bigBody := strings.Repeat("x", 2048)
	c, err := NewClient(Config{
		Addresses: []string{"http://n1:9200", "http://n2:9200"},
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			hits.Add(1)
			return &http.Response{
				StatusCode: http.StatusForbidden,
				Body:       io.NopCloser(strings.NewReader(bigBody)),
				Header:     http.Header{},
			}, nil
		}),
		DisableRetry: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.pool.markFailure(c.pool.nodes[0]) // even with n1 dead, n2 must not be queried twice
	err = c.DiscoverNodes(context.Background())
	if err == nil || hits.Load() != 2 {
		t.Fatalf("expected 2 unique seed attempts and error, got hits=%d err=%v", hits.Load(), err)
	}
	if len(err.Error()) > 700 || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("expected truncated error body, got len=%d: %v", len(err.Error()), err)
	}
}

func TestClient_DeadNodeFailoverOn503WhenRetryDisabled(t *testing.T) {
	var n1Hits, n2Hits atomic.Int32
	c, err := NewClient(Config{
		Addresses:    []string{"http://n1:9200", "http://n2:9200"},
		DisableRetry: true,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "n1:9200" {
				n1Hits.Add(1)
				return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			n2Hits.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	_, _ = c.Info(context.Background()) // hits n1 -> 503 -> must mark n1 dead
	_, _ = c.Info(context.Background()) // hits n2 -> 200
	_, _ = c.Info(context.Background()) // must still hit n2 (skipping dead n1)
	if n1Hits.Load() != 1 || n2Hits.Load() != 2 {
		t.Fatalf("expected n1=1 n2=2 after 503 failover, got n1=%d n2=%d", n1Hits.Load(), n2Hits.Load())
	}

	// ErrNoFreeConns must NOT mark node dead.
	c2, err := NewClient(Config{
		Addresses:    []string{"http://n1:9200"},
		DisableRetry: true,
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return nil, fasthttp.ErrNoFreeConns
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	_, _ = c2.Info(context.Background())
	if c2.pool.nodes[0].failures != 0 {
		t.Fatalf("ErrNoFreeConns must not mark node dead, got failures=%d", c2.pool.nodes[0].failures)
	}
}

func TestClient_MethodPathValidationResponseLimitGzipAndCancel(t *testing.T) {
	if !(&Response{StatusCode: 0}).IsError() || !(&Response{StatusCode: 100}).IsError() {
		t.Fatal("expected status < 200 to be treated as error")
	}

	maxSize := 64
	c, err := NewClient(Config{
		Addresses:           []string{"http://es:9200"},
		DisableRetry:        true,
		MaxResponseBodySize: &maxSize,
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			switch r.URL.Path {
			case "/big":
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(strings.Repeat("a", 128))), Header: http.Header{}}, nil
			case "/gz":
				var gz bytes.Buffer
				w := gzip.NewWriter(&gz)
				_, _ = w.Write([]byte(`{"ok":true}`))
				_ = w.Close()
				h := http.Header{"Content-Encoding": []string{"gzip"}, "Content-Length": []string{"99"}}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(gz.Bytes())), Header: h}, nil
			case "/gz-empty":
				h := http.Header{"Content-Encoding": []string{"gzip"}}
				return &http.Response{StatusCode: http.StatusNoContent, Body: io.NopCloser(strings.NewReader("")), Header: h}, nil
			case "/bad-gz":
				h := http.Header{"Content-Encoding": []string{"gzip"}}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("not-gzip")), Header: h}, nil
			default:
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	if _, err := c.Do(context.Background(), "GET /evil", "/", "", nil, ""); err == nil {
		t.Fatal("expected error for invalid HTTP method")
	}
	if _, err := c.Do(context.Background(), "GET", "/", "", nil, "application/json\x00"); err == nil {
		t.Fatal("expected error for control char in Content-Type")
	}
	if _, err := c.Do(context.Background(), "GET", "/bad path", "", nil, ""); err == nil {
		t.Fatal("expected error for space in request path")
	}
	if _, err := c.Do(context.Background(), "GET", "/bad\r\npath", "", nil, ""); err == nil {
		t.Fatal("expected error for CRLF in request path")
	}
	if _, err := c.Do(context.Background(), "GET", "/", "a=1#frag", nil, ""); err == nil {
		t.Fatal("expected error for '#' in rawQuery")
	}
	if _, err := c.Do(context.Background(), http.MethodHead, "/", "", strings.NewReader("{}"), contentTypeJSON); err == nil {
		t.Fatal("expected error for HEAD with non-empty body")
	}

	// ErrBodyTooLarge / response too large must NOT retry or mark node dead.
	var bigHits atomic.Int32
	cBigRetry, err := NewClient(Config{
		Addresses:           []string{"http://es:9200"},
		MaxRetries:          5,
		MaxResponseBodySize: &maxSize,
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			bigHits.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(strings.Repeat("a", 128))), Header: http.Header{}}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer cBigRetry.Close()
	if _, err := cBigRetry.Info(context.Background()); !errors.Is(err, errResponseTooLarge) {
		t.Fatalf("expected errResponseTooLarge, got %v", err)
	}
	if bigHits.Load() != 1 || cBigRetry.pool.nodes[0].failures != 0 {
		t.Fatalf("oversized response must not retry or poison node: hits=%d failures=%d", bigHits.Load(), cBigRetry.pool.nodes[0].failures)
	}

	// math.MaxInt MaxResponseBodySize rejected cleanly without int64 overflow.
	huge := math.MaxInt
	if _, err := NewClient(Config{Addresses: []string{"http://es:9200"}, MaxResponseBodySize: &huge}); err == nil {
		t.Fatal("expected error for math.MaxInt MaxResponseBodySize")
	}
	if _, err := readBodyWithLimit(strings.NewReader("abc"), math.MaxInt); err == nil {
		t.Fatal("expected error for math.MaxInt limit in readBodyWithLimit")
	}

	// sanitizeError preserves outer error wrappers/siblings and redacts inner proxy URLs.
	sentinel := errors.New("outer-sentinel")
	wrapped := errors.Join(sentinel, fmt.Errorf("wrap: %w", &url.Error{
		Op:  "Post",
		URL: "https://u:innerpw@es:9200/_bulk",
		Err: errors.New("proxyconnect tcp: https://p:proxypw@proxy:3128: EOF"),
	}))
	safe := sanitizeError(wrapped)
	if !errors.Is(safe, sentinel) {
		t.Fatal("sanitizeError dropped sibling sentinel from error chain")
	}
	if strings.Contains(safe.Error(), "innerpw") || strings.Contains(safe.Error(), "proxypw") {
		t.Fatalf("sanitizeError leaked secret: %v", safe)
	}
	for _, badIdx := range []string{"", ".", "..", "a/b", "a\\b", "a?b"} {
		if _, err := c.IndicesExists(context.Background(), badIdx); err == nil {
			t.Fatalf("expected invalid index error for %q", badIdx)
		}
	}
	if _, err := c.Index(context.Background(), "ok", "..", strings.NewReader("{}"), ""); err == nil {
		t.Fatal("expected invalid docID error for '..'")
	}

	if _, err := c.Do(context.Background(), http.MethodGet, "/big", "", nil, ""); err == nil {
		t.Fatal("expected error when response exceeds MaxResponseBodySize")
	}
	gzResp, err := c.Do(context.Background(), http.MethodGet, "/gz", "", nil, "")
	if err != nil || string(gzResp.raw) != `{"ok":true}` || gzResp.Header.Get("Content-Encoding") != "" {
		t.Fatalf("unexpected gzip response: resp=%+v err=%v", gzResp, err)
	}
	if _, err := c.Do(context.Background(), http.MethodGet, "/gz-empty", "", nil, ""); err != nil {
		t.Fatalf("empty gzip response should succeed, got %v", err)
	}
	if _, err := c.Do(context.Background(), http.MethodGet, "/bad-gz", "", nil, ""); err == nil {
		t.Fatal("corrupt gzip response should return error")
	}

	// buildRequestURL merges existing query string cleanly.
	if got := buildRequestURL("http://es:9200", "/_search?a=1#h", "b=2"); got != "http://es:9200/_search?a=1&b=2#h" {
		t.Fatalf("unexpected merged URL: %q", got)
	}

	// Overflow guard check on empty fast path sanity + math.MaxInt maxAttempts.
	cMax := &Client{maxRetries: math.MaxInt}
	if cMax.maxAttempts() != math.MaxInt {
		t.Fatalf("expected MaxInt maxAttempts, got %d", cMax.maxAttempts())
	}

	// fasthttp honors ctx.Done() cancellation without waiting for ReadTimeout.
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer func() {
		close(release)
		srv.Close()
	}()
	rt := 5 * time.Second
	fc, err := NewClient(Config{Addresses: []string{srv.URL}, DisableRetry: true, ReadTimeout: &rt})
	if err != nil {
		t.Fatal(err)
	}
	defer fc.Close()

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(40*time.Millisecond, cancel)
	start := time.Now()
	_, err = fc.Info(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("fasthttp did not honor ctx.Done() promptly: %v", time.Since(start))
	}

	// Real fasthttp path decompresses x-gzip and comma-padded gzip without ErrContentEncodingUnsupported.
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte(`{"ok":"xgzip"}`))
	_ = gw.Close()
	gzPayload := gzBuf.Bytes()
	for _, ce := range []string{"x-gzip", ", gzip"} {
		t.Run("fasthttp_ce_"+ce, func(t *testing.T) {
			gzSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Encoding", ce)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(gzPayload)
			}))
			defer gzSrv.Close()
			gc, err := NewClient(Config{Addresses: []string{gzSrv.URL}, DisableRetry: true})
			if err != nil {
				t.Fatal(err)
			}
			defer gc.Close()
			resp, err := gc.Info(context.Background())
			if err != nil {
				t.Fatalf("fasthttp failed on Content-Encoding %q: %v", ce, err)
			}
			defer resp.Body.Close()
			if string(resp.raw) != `{"ok":"xgzip"}` {
				t.Fatalf("unexpected gunzipped body for %q: %q", ce, resp.raw)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type customAsURLError struct {
	prefix string
	target *url.Error
}

func (e *customAsURLError) Error() string { return e.prefix + ": " + e.target.Error() }

func (e *customAsURLError) As(dst any) bool {
	if p, ok := dst.(**url.Error); ok {
		*p = e.target
		return true
	}
	return false
}

type cyclicWrapError struct {
	next error
}

func (e *cyclicWrapError) Error() string { return "cyclic" }
func (e *cyclicWrapError) Unwrap() error { return e.next }

func TestSanitizeError_StructuredURLErrorOrderingAndEdgeCases(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		secrets []string
	}{
		{
			name: "space_in_path_and_query_token",
			err: &url.Error{
				Op:  "Get",
				URL: "http://user:pw@host:9200/a b?token=secretTok",
				Err: errors.New("fail"),
			},
			secrets: []string{"user:pw", "secretTok"},
		},
		{
			name: "quote_in_path_and_query_token",
			err: &url.Error{
				Op:  "Get",
				URL: `http://user:pw@host:9200/a"b?token=quoteTok`,
				Err: errors.New("fail"),
			},
			secrets: []string{"user:pw", "quoteTok"},
		},
		{
			name: "space_and_at_in_password",
			err: &url.Error{
				Op:  "Get",
				URL: "http://a@b:p w@host:9200",
				Err: errors.New("fail"),
			},
			secrets: []string{"a@b", "p w"},
		},
		{
			name: "prefix_overlapping_joined_url_errors",
			err: errors.Join(
				&url.Error{Op: "Get", URL: "http://u:p@h", Err: errors.New("short")},
				&url.Error{Op: "Get", URL: "http://u:p@h/a b?token=longerSecret", Err: errors.New("long")},
			),
			secrets: []string{"u:p", "longerSecret"},
		},
		{
			name: "custom_as_wrapper_without_unwrap",
			err: &customAsURLError{
				prefix: "wrapped",
				target: &url.Error{
					Op:  "Post",
					URL: "http://u:asPw@host:9200/p q?api_key=asKey",
					Err: errors.New("eof"),
				},
			},
			secrets: []string{"asPw", "asKey"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			safe := sanitizeError(tc.err)
			for _, sec := range tc.secrets {
				if strings.Contains(safe.Error(), sec) {
					t.Fatalf("sanitizeError leaked %q in %q", sec, safe.Error())
				}
			}
		})
	}

	// Typed-nil *url.Error (both direct wrapped and returned via custom As) must not panic.
	nilAs := &customAsURLError{prefix: "nil", target: nil}
	_ = replaceURLErrorStrings("nil: <nil>", nilAs)
	var typedNil *url.Error
	_ = replaceURLErrorStrings("wrapped nil", errors.Join(typedNil, errors.New("other")))

	// Single-pass replacement avoids double-expanding when rawURL is a prefix of cleanURL.
	starErr := &url.Error{Op: "Get", URL: "http://host:9200?token=*", Err: errors.New("fail")}
	if got := sanitizeError(starErr).Error(); got != `Get "http://host:9200?token=*****": fail` {
		t.Fatalf("unexpected single-pass star redaction: %q", got)
	}

	// Custom As wrapper without Unwrap still traverses nested *url.Error in ue.Err.
	nestedAs := &customAsURLError{
		prefix: "outer",
		target: &url.Error{
			Op:  "Post",
			URL: "http://host:9200/ok",
			Err: &url.Error{Op: "Get", URL: "http://u:innerAsPw@proxy:3128/a b?token=innerAsTok", Err: errors.New("eof")},
		},
	}
	nestedSafe := sanitizeError(nestedAs).Error()
	if strings.Contains(nestedSafe, "innerAsPw") || strings.Contains(nestedSafe, "innerAsTok") {
		t.Fatalf("nested *url.Error inside custom As leaked secret: %q", nestedSafe)
	}

	// Cyclic Unwrap() chain must terminate cleanly without stack overflow.
	cyc := &cyclicWrapError{}
	cyc.next = cyc
	if got := sanitizeError(cyc); any(got) != any(cyc) {
		t.Fatalf("expected cyclic error without URLs returned unchanged, got %v", got)
	}
}

func FuzzParsePublishAddress(f *testing.F) {
	for _, seed := range []string{
		"10.0.0.1:9200",
		"node1/10.0.0.5:9200",
		"[::1]:9200",
		"[fe80::1%25eth0]:80",
		"169.254.169.254:80",
		"metadata.google.internal:80",
		"0xa9fea9fe:80",
		"es-0.prod.svc:9200",
		"user:pass@10.0.0.1:9200",
	} {
		f.Add(seed, false, false)
	}
	f.Fuzz(func(t *testing.T, raw string, allowLinkLocal, allowLoopback bool) {
		got := parsePublishAddress(raw, allowLinkLocal, allowLoopback)
		if got == "" {
			return
		}
		if strings.ContainsAny(got, " \t\r\n@?#\\%") {
			t.Fatalf("unsafe characters in parsed publish address %q from %q", got, raw)
		}
	})
}
