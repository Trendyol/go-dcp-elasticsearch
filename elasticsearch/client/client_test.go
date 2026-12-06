package client

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp/logger"
)

func TestMain(m *testing.M) {
	logger.InitDefaultLogger("error")
	os.Exit(m.Run())
}

func newTestES(addr string, retry *config.Retry) *config.Elasticsearch {
	interval := time.Minute
	return &config.Elasticsearch{
		Urls:                        []string{addr},
		DisableDiscoverNodesOnStart: true,
		DiscoverNodesInterval:       &interval,
		Retry:                       retry,
	}
}

// TestClientRetryShadowing guards against the client's built-in retry shadowing
// the bulk retry layer. With retry enabled the client must not retry a whole
// response 503 itself; with retry disabled the client retries 502/503/504.
func TestClientRetryShadowing(t *testing.T) {
	serve503 := func(hits *int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			atomic.AddInt32(hits, 1)
			w.Header().Set("Content-Type", contentTypeJSON)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"unavailable"}`))
		}))
	}

	t.Run("retry enabled disables client retry", func(t *testing.T) {
		var hits int32
		srv := serve503(&hits)
		defer srv.Close()

		esClient, err := NewElasticClientFromElasticsearch(
			newTestES(srv.URL, &config.Retry{Enabled: true, MaxRetries: 3}),
		)
		if err != nil {
			t.Fatalf("build client: %v", err)
		}
		defer esClient.Close()

		res, err := esClient.Bulk(strings.NewReader("{}\n"))
		if err != nil {
			t.Fatalf("bulk: %v", err)
		}
		_ = res.Body.Close()

		if got := atomic.LoadInt32(&hits); got != 1 {
			t.Fatalf("client retried a 503 while retry layer is enabled: bulk hits = %d, want 1", got)
		}
	})

	t.Run("retry disabled preserves client retry", func(t *testing.T) {
		var hits int32
		srv := serve503(&hits)
		defer srv.Close()

		// MaxRetries left at 0 -> defaults to 3 retries (4 total attempts).
		esClient, err := NewElasticClientFromElasticsearch(newTestES(srv.URL, nil))
		if err != nil {
			t.Fatalf("build client: %v", err)
		}
		defer esClient.Close()

		res, err := esClient.Bulk(strings.NewReader("{}\n"))
		if err != nil {
			t.Fatalf("bulk: %v", err)
		}
		_ = res.Body.Close()

		if got := atomic.LoadInt32(&hits); got != defaultClientMaxRetries+1 {
			t.Fatalf("client retry attempts = %d, want %d", got, defaultClientMaxRetries+1)
		}
	})
}

func TestNewFastHTTPClient_MaxIdemponentCallAttempts(t *testing.T) {
	t.Run("zero defaults to one", func(t *testing.T) {
		fc, err := newFastHTTPClient(context.Background(), Config{}, defaultMaxResponseBodySize, newConnTracker(), nil)
		if err != nil {
			t.Fatalf("newFastHTTPClient: %v", err)
		}
		if fc.MaxIdemponentCallAttempts != 1 {
			t.Fatalf("expected MaxIdemponentCallAttempts 1, got %d", fc.MaxIdemponentCallAttempts)
		}
	})

	t.Run("explicit value", func(t *testing.T) {
		fc, err := newFastHTTPClient(context.Background(), Config{MaxIdemponentCallAttempts: 3}, defaultMaxResponseBodySize, newConnTracker(), nil)
		if err != nil {
			t.Fatalf("newFastHTTPClient: %v", err)
		}
		if fc.MaxIdemponentCallAttempts != 3 {
			t.Fatalf("expected MaxIdemponentCallAttempts 3, got %d", fc.MaxIdemponentCallAttempts)
		}
	})
}

func TestClient_ElasticsearchVersions7To9Compatibility(t *testing.T) {
	for _, version := range []string{"7.17.24", "8.17.0", "9.0.0"} {
		t.Run("es_"+version, func(t *testing.T) {
			var infoHits int32
			var gotAccept, gotContentType, gotBody string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/" {
					atomic.AddInt32(&infoHits, 1)
					_, _ = fmt.Fprintf(w, `{"version":{"number":%q}}`, version)
					return
				}
				gotAccept = r.Header.Get("Accept")
				gotContentType = r.Header.Get("Content-Type")
				raw, _ := io.ReadAll(r.Body)
				gotBody = string(raw)
				// Deliberately omit X-Elastic-Product header: must still succeed across 7.x–9.x.
				w.Header().Set("Content-Type", contentTypeJSON)
				_, _ = w.Write([]byte(`{"took":1,"errors":false,"items":[{"index":{"_index":"idx","_id":"1","status":201}}]}`))
			}))
			defer srv.Close()

			c, err := NewClient(Config{Addresses: []string{srv.URL}, DisableRetry: true})
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer c.Close()

			ndjson := "{\"index\":{\"_index\":\"idx\",\"_id\":\"1\"}}\n{\"v\":1}\n"
			resp, err := c.Bulk(strings.NewReader(ndjson))
			if err != nil {
				t.Fatalf("Bulk: %v", err)
			}
			defer resp.Body.Close()

			if atomic.LoadInt32(&infoHits) != 0 {
				t.Fatalf("expected zero implicit GET / product checks, got %d", infoHits)
			}
			if strings.Contains(gotAccept, "compatible-with") || gotAccept != contentTypeJSON {
				t.Fatalf("unexpected Accept header: %q", gotAccept)
			}
			if gotContentType != contentTypeNDJSON {
				t.Fatalf("unexpected Content-Type: %q", gotContentType)
			}
			if gotBody != ndjson {
				t.Fatalf("unexpected bulk body: %q", gotBody)
			}
			if resp.IsError() || resp.StatusCode != http.StatusOK {
				t.Fatalf("unexpected status: %s", resp.Status())
			}

			// Explicit Info() still works across all major versions.
			infoResp, err := c.Info(context.Background())
			if err != nil {
				t.Fatalf("Info: %v", err)
			}
			defer infoResp.Body.Close()
			if !strings.Contains(infoResp.String(), version) {
				t.Fatalf("expected version %s in Info response, got %s", version, infoResp.String())
			}
		})
	}
}

func TestClient_GzipCompressionAndBasicAuth(t *testing.T) {
	var gotAuth, gotEncoding, gotDecompressed string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotEncoding = r.Header.Get("Content-Encoding")
		gzr, err := gzip.NewReader(r.Body)
		if err != nil {
			t.Errorf("gzip.NewReader: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		defer gzr.Close()
		raw, _ := io.ReadAll(gzr)
		gotDecompressed = string(raw)
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv.Close()

	c, err := NewClient(Config{
		Addresses:           []string{srv.URL},
		Username:            "elastic",
		Password:            "s3cr3t",
		CompressRequestBody: true,
		DisableRetry:        true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	payload := "{\"index\":{\"_index\":\"orders\",\"_id\":\"42\"}}\n{\"hello\":\"world\"}\n"
	resp, err := c.Bulk(strings.NewReader(payload))
	if err != nil {
		t.Fatalf("Bulk: %v", err)
	}
	_ = resp.Body.Close()

	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("elastic:s3cr3t"))
	if gotAuth != wantAuth {
		t.Fatalf("got auth %q, want %q", gotAuth, wantAuth)
	}
	if gotEncoding != "gzip" {
		t.Fatalf("got Content-Encoding %q, want gzip", gotEncoding)
	}
	if gotDecompressed != payload {
		t.Fatalf("decompressed mismatch: %q", gotDecompressed)
	}

	// Embedded URL userinfo must be extracted into Authorization and stripped from URLs().
	urlWithCreds := strings.Replace(srv.URL, "http://", "http://u1:p1@", 1)
	c2, err := NewClient(Config{Addresses: []string{urlWithCreds}, DisableRetry: true})
	if err != nil {
		t.Fatalf("NewClient with creds: %v", err)
	}
	defer c2.Close()
	if strings.Contains(strings.Join(c2.URLs(), ","), "p1") {
		t.Fatalf("credentials leaked in URLs(): %v", c2.URLs())
	}
}

func TestClient_HelperEndpointsAndResponseString(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		seen = append(seen, r.Method+" "+r.URL.RequestURI()+"|"+string(raw))
		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/my-idx":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPut && r.URL.Path == "/my-idx":
			_, _ = w.Write([]byte(`{"acknowledged":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/my-idx/_doc":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"result":"created"}`))
		case r.Method == http.MethodPut && r.URL.EscapedPath() == "/my-idx/_doc/doc%2F1":
			_, _ = w.Write([]byte(`{"result":"updated"}`))
		case r.URL.Path == "/my-idx/_count":
			_, _ = w.Write([]byte(`{"count":7}`))
		default:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"unexpected"}`))
		}
	}))
	defer srv.Close()

	c, err := NewClient(Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	ctx := context.Background()
	existsResp, err := c.IndicesExists(ctx, "my-idx")
	if err != nil || existsResp.StatusCode != http.StatusNotFound || !existsResp.IsError() {
		t.Fatalf("IndicesExists: resp=%v err=%v", existsResp, err)
	}
	_ = existsResp.Body.Close()

	createResp, err := c.IndicesCreate(ctx, "my-idx", nil)
	if err != nil || createResp.IsError() {
		t.Fatalf("IndicesCreate: resp=%v err=%v", createResp, err)
	}
	_ = createResp.Body.Close()

	idxResp, err := c.Index(ctx, "my-idx", "", strings.NewReader(`{"a":1}`), "false")
	if err != nil || idxResp.StatusCode != http.StatusCreated {
		t.Fatalf("Index POST: resp=%v err=%v", idxResp, err)
	}
	// String() must be repeatable without exhausting Body.
	if s1, s2 := idxResp.String(), idxResp.String(); s1 != s2 || !strings.Contains(s1, "created") {
		t.Fatalf("Response.String not repeatable: %q vs %q", s1, s2)
	}
	_ = idxResp.Body.Close()

	putResp, err := c.Index(ctx, "my-idx", "doc/1", strings.NewReader(`{"a":2}`), "true")
	if err != nil || putResp.IsError() {
		t.Fatalf("Index PUT: resp=%v err=%v", putResp, err)
	}
	_ = putResp.Body.Close()

	cntGet, err := c.Count(ctx, "my-idx", nil)
	if err != nil || !strings.Contains(cntGet.String(), `"count":7`) {
		t.Fatalf("Count GET: resp=%v err=%v", cntGet, err)
	}
	_ = cntGet.Body.Close()

	// GET with body must transparently convert to POST for fasthttp compatibility.
	cntPost, err := c.Count(ctx, "my-idx", strings.NewReader(`{"query":{"match_all":{}}}`))
	if err != nil || cntPost.IsError() {
		t.Fatalf("Count POST: resp=%v err=%v", cntPost, err)
	}
	_ = cntPost.Body.Close()

	if !strings.HasPrefix(seen[4], "GET /my-idx/_count|") {
		t.Fatalf("expected GET count without body, got %q", seen[4])
	}
	if !strings.HasPrefix(seen[5], "POST /my-idx/_count|") {
		t.Fatalf("expected POST count with body, got %q", seen[5])
	}
}

func TestClient_NodeDiscoveryRolesAndFallback(t *testing.T) {
	var failDiscovery atomic.Bool
	node2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer node2.Close()
	node2Addr := strings.TrimPrefix(node2.URL, "http://")

	var seedURL string
	seed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != discoveryPath {
			_, _ = w.Write([]byte(`{"errors":false}`))
			return
		}
		if failDiscovery.Load() {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"error":"forbidden"}`))
			return
		}
		seedAddr := strings.TrimPrefix(seedURL, "http://")
		_, _ = fmt.Fprintf(w, `{
			"nodes": {
				"n-data":   {"roles":["data_content","data_hot","ingest"],"http":{"publish_address":"es-1.local/%s"}},
				"n-coord":  {"roles":[],"http":{"publish_address":%q}},
				"n-master": {"roles":["master"],"http":{"publish_address":"10.0.0.10:9200"}},
				"n-voting": {"roles":["master","voting_only"],"http":{"publish_address":"10.0.0.11:9200"}},
				"n-ml":     {"roles":["ml"],"http":{"publish_address":"10.0.0.12:9200"}},
				"n-frozen": {"roles":["data_frozen"],"http":{"publish_address":"10.0.0.13:9200"}},
				"n-nohttp": {"roles":["data"],"http":{}},
				"n-ipv6":   {"roles":["data","master"],"http":{"publish_address":"host6/[::1]:9209"}}
			}
		}`, seedAddr, node2Addr)
	}))
	seedURL = seed.URL
	defer seed.Close()

	c, err := NewClient(Config{
		Addresses:             []string{seed.URL},
		DiscoverNodesOnStart:  true,
		DiscoverNodesInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	got := c.URLs()
	want := []string{seed.URL, node2.URL, "http://[::1]:9209"}
	if len(got) != len(want) {
		t.Fatalf("discovered URLs = %v, want set %v", got, want)
	}
	gotMap := map[string]bool{}
	for _, u := range got {
		gotMap[u] = true
	}
	for _, u := range want {
		if !gotMap[u] {
			t.Fatalf("missing expected discovered URL %q in %v", u, got)
		}
	}

	// Failed discovery must preserve existing active nodes.
	failDiscovery.Store(true)
	if err := c.DiscoverNodes(context.Background()); err == nil {
		t.Fatal("expected discovery error on 403")
	}
	if !reflect.DeepEqual(c.URLs(), got) {
		t.Fatalf("active nodes mutated after failed discovery: %v vs %v", c.URLs(), got)
	}
}

func TestClient_RoundRobinAndFailover(t *testing.T) {
	var hits1, hits2 int32
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits1, 1)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":"busy"}`))
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits2, 1)
		_, _ = w.Write([]byte(`{"errors":false}`))
	}))
	defer srv2.Close()

	c, err := NewClient(Config{
		Addresses:  []string{srv1.URL, srv2.URL},
		MaxRetries: 2,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	// Request 1 hits srv1 (503 -> marked dead), immediately fails over to srv2 (200).
	resp, err := c.Bulk(strings.NewReader("{}\n"))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("failover failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Request 2 skips dead srv1 and routes directly to healthy srv2.
	resp2, err := c.Bulk(strings.NewReader("{}\n"))
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("second bulk failed: resp=%v err=%v", resp2, err)
	}
	_ = resp2.Body.Close()

	if atomic.LoadInt32(&hits1) != 1 || atomic.LoadInt32(&hits2) != 2 {
		t.Fatalf("expected srv1=1 srv2=2, got srv1=%d srv2=%d", hits1, hits2)
	}
}

func TestClient_InvalidAddressesAndDiscoveryFailover(t *testing.T) {
	for _, addrs := range [][]string{nil, {""}, {"ftp://es:9200"}, {"http://"}} {
		if _, err := NewClient(Config{Addresses: addrs}); err == nil {
			t.Fatalf("expected error for addresses %v", addrs)
		}
	}

	// Dead first seed falls over to healthy second seed during initial discovery.
	dead := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	deadURL := dead.URL
	dead.Close()

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"nodes":{"a":{"roles":["data"],"http":{"publish_address":"10.0.0.5:9200"}}}}`))
	}))
	defer healthy.Close()

	c, err := NewClient(Config{
		Addresses:            []string{deadURL, healthy.URL},
		DiscoverNodesOnStart: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	if !reflect.DeepEqual(c.URLs(), []string{"http://10.0.0.5:9200"}) {
		t.Fatalf("expected failover discovery result, got %v", c.URLs())
	}
}

func TestClient_BulkSlicesAndFilterPath(t *testing.T) {
	var gotQuery, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		raw, _ := io.ReadAll(r.Body)
		gotBody = string(raw)
		_, _ = w.Write([]byte(`{"errors":false,"items":[{"index":{"_index":"i","_id":"1","status":201}}]}`))
	}))
	defer srv.Close()

	c, err := NewClient(Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close()

	part1 := []byte("{\"index\":{\"_index\":\"i\",\"_id\":\"1\"}}\n{\"a\":1}\n")
	part2 := []byte("{\"index\":{\"_index\":\"i\",\"_id\":\"2\"}}\n{\"a\":2}\n")
	resp, err := c.BulkSlices(context.Background(), [][]byte{part1, part2})
	if err != nil {
		t.Fatalf("BulkSlices: %v", err)
	}
	defer resp.Body.Close()

	if gotQuery != bulkFilterPathQuery {
		t.Fatalf("got query %q, want %q", gotQuery, bulkFilterPathQuery)
	}
	if gotBody != string(part1)+string(part2) {
		t.Fatalf("unexpected concatenated body: %q", gotBody)
	}
	b, err := resp.Bytes()
	if err != nil || !strings.Contains(string(b), `"errors":false`) {
		t.Fatalf("unexpected Bytes(): %q err=%v", string(b), err)
	}
}
