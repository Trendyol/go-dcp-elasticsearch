package client

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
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

	_, err := NewClient(Config{Addresses: []string{"https://admin:s3cr3tpass@es.local:badport"}})
	if err == nil || strings.Contains(err.Error(), "s3cr3tpass") {
		t.Fatalf("expected sanitized parse error, got %v", err)
	}

	badAddrs := []string{
		"http://:9200",
		"http://es:",
		"http://es:99999",
		"http://es1:9200,es2:9200",
		"https://admin:1234/secret@es.local:9200",
		"http://es.local:9200/\nfoo",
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
	for _, s := range []string{cfg.String(), buf.String()} {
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
		"[fe80::1]:9200",
		"10.0.0.1:9200\n",
	}
	for _, raw := range bad {
		if got := parsePublishAddress(raw, false); got != "" {
			t.Fatalf("expected %q rejected, got %q", raw, got)
		}
	}
	if got := parsePublishAddress("169.254.169.254:9200", true); got != "169.254.169.254:9200" {
		t.Fatalf("expected link-local allowed when seed is link-local, got %q", got)
	}
	if got := parsePublishAddress("node1/10.0.0.5:9200", false); got != "10.0.0.5:9200" {
		t.Fatalf("unexpected valid IPv4 publish address: %q", got)
	}
	if got := parsePublishAddress("[::1]:9209", false); got != "[::1]:9209" {
		t.Fatalf("unexpected valid IPv6 publish address: %q", got)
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
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
