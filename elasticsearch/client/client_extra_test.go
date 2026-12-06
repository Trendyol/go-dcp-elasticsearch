package client

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
)

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("read failure") }
func (errReader) Close() error             { return nil }

type rtFunc func(*http.Request) (*http.Response, error)

func (f rtFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestResponse_EdgeCases(t *testing.T) {
	var nilResp *Response
	if _, err := nilResp.Bytes(); err == nil {
		t.Fatal("expected error for nil Response.Bytes")
	}
	if nilResp.Status() != "" || !nilResp.IsError() || nilResp.String() != "<nil>" {
		t.Fatalf("unexpected nil Response helpers: status=%q err=%v str=%q", nilResp.Status(), nilResp.IsError(), nilResp.String())
	}

	emptyBody := &Response{StatusCode: 599}
	if emptyBody.Status() != "599" || emptyBody.String() != "[599]" {
		t.Fatalf("unexpected unknown status formatting: status=%q str=%q", emptyBody.Status(), emptyBody.String())
	}

	unread := &Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("hello"))}
	b1, err := unread.Bytes()
	if err != nil || string(b1) != "hello" {
		t.Fatalf("unexpected unread Bytes: (%q, %v)", b1, err)
	}
	b2, err := unread.Bytes()
	if err != nil || string(b2) != "hello" || unread.String() != "[200 OK] hello" {
		t.Fatalf("unexpected cached Bytes/String: (%q, %v, %q)", b2, err, unread.String())
	}

	broken := &Response{StatusCode: 200, Body: errReader{}}
	if _, err := broken.Bytes(); err == nil {
		t.Fatal("expected read failure error")
	}
}

func TestClient_DoRoundTripperGzipAuthFailoverAndCancel(t *testing.T) {
	var calls atomic.Int32
	c, err := NewClient(Config{
		Addresses:           []string{"http://n1.local:9200", "http://n2.local:9200"},
		Username:            "elastic",
		Password:            "secret",
		CompressRequestBody: true,
		MaxRetries:          2,
		Transport: rtFunc(func(r *http.Request) (*http.Response, error) {
			n := calls.Add(1)
			if r.Header.Get("Authorization") == "" {
				t.Error("expected Authorization header")
			}
			if r.Method == http.MethodPost && r.Header.Get("Content-Encoding") == "gzip" {
				gr, err := gzip.NewReader(r.Body)
				if err != nil {
					t.Errorf("gzip reader: %v", err)
				} else {
					raw, _ := io.ReadAll(gr)
					_ = gr.Close()
					if string(raw) != `{"a":1}` {
						t.Errorf("unexpected uncompressed body: %q", raw)
					}
				}
			}
			if n == 1 {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Body:       io.NopCloser(strings.NewReader("busy")),
					Header:     http.Header{},
				}, nil
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"errors":false}`)),
				Header:     http.Header{"X-Node": {"ok"}},
			}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	// nil ctx defaults to context.Background() and retries across 503 onto second node.
	var nilCtx context.Context
	resp, err := c.BulkSlices(nilCtx, [][]byte{[]byte(`{"a":1}`)})
	if err != nil || resp.StatusCode != http.StatusOK || calls.Load() != 2 {
		t.Fatalf("unexpected failover result: resp=%v err=%v calls=%d", resp, err, calls.Load())
	}
	_ = resp.Body.Close()

	// IndicesCreate with explicit JSON body and empty body.
	resp, err = c.IndicesCreate(context.Background(), "my-idx", strings.NewReader(`{"settings":{}}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("IndicesCreate failed: resp=%v err=%v", resp, err)
	}
	_ = resp.Body.Close()

	// Canceled context short-circuits before hitting transport.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Do(canceled, http.MethodGet, "_cluster/health", "", nil, ""); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	// Transport body-read failure surfaces cleanly.
	badBodyClient, err := NewClient(Config{
		Addresses:    []string{"http://n1.local:9200"},
		DisableRetry: true,
		Transport: rtFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Body: errReader{}, Header: http.Header{}}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer badBodyClient.Close()
	if _, err := badBodyClient.Do(nilCtx, http.MethodGet, "ping", "", nil, ""); err == nil {
		t.Fatal("expected body read error")
	}

	// Nil httpResp.Body is accepted cleanly.
	nilBodyClient, err := NewClient(Config{
		Addresses:    []string{"http://n1.local:9200"},
		DisableRetry: true,
		Transport: rtFunc(func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusNoContent, Body: nil, Header: http.Header{}}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nilBodyClient.Close()
	r204, err := nilBodyClient.Do(context.Background(), http.MethodHead, "idx", "", nil, "")
	if err != nil || r204.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected 204 resp: (%v, %v)", r204, err)
	}
	_ = r204.Body.Close()
}

func TestClient_NewElasticClientUninitializedAndHelpers(t *testing.T) {
	maxConns := 32
	idle := 5 * time.Second
	disc := time.Hour
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			Urls:                        []string{"https://localhost:9200"},
			DisableDiscoverNodesOnStart: true,
			DiscoverNodesInterval:       &disc,
			MaxConnsPerHost:             &maxConns,
			MaxIdleConnDuration:         &idle,
			MaxIdemponentCallAttempts:   3,
			Retry:                       &config.Retry{Enabled: true},
			TLS:                         &config.TLS{SkipVerify: true},
		},
	}
	c, err := NewElasticClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if !c.disableBulkRetry || c.disableRetry {
		t.Fatalf("expected only bulk retry disabled when selective retry is enabled (disableBulkRetry=%t disableRetry=%t)", c.disableBulkRetry, c.disableRetry)
	}
	if urls := c.URLs(); len(urls) != 1 || urls[0] != "https://localhost:9200" {
		t.Fatalf("unexpected URLs: %v", urls)
	}
	c.Close()
	c.Close() // idempotent

	var nilClient *Client
	nilClient.Close()
	if urls := nilClient.URLs(); urls != nil {
		t.Fatalf("expected nil URLs on nil client, got %v", urls)
	}
	if _, err := nilClient.BulkSlices(context.Background(), nil); err == nil {
		t.Fatal("expected error on nil BulkSlices")
	}
	if _, err := (&Client{}).Do(context.Background(), http.MethodGet, "/", "", nil, ""); err == nil {
		t.Fatal("expected error on uninitialized Do")
	}
	if err := nilClient.DiscoverNodes(context.Background()); err == nil {
		t.Fatal("expected error on nil DiscoverNodes")
	}

	if got := buildRequestURL("http://es:9200", "idx/_doc/1", "refresh=false"); got != "http://es:9200/idx/_doc/1?refresh=false" {
		t.Fatalf("unexpected buildRequestURL: %q", got)
	}
	releaseBodyBuf(nil)
	releaseBodyBuf(bytes.NewBuffer(make([]byte, 0, maxPooledBufferCap+1)))

	// Discovery pool markFailure backoff cap, markSuccess reset, and empty replace guard.
	pool, err := newNodePool([]string{"http://n1:9200"}, "", false)
	if err != nil {
		t.Fatal(err)
	}
	n := pool.pick()
	for range 10 {
		pool.markFailure(n)
	}
	pool.markSuccess(n)
	pool.replace(nil)
	if len(pool.urls()) != 1 {
		t.Fatalf("empty replace must keep existing nodes, got %v", pool.urls())
	}
}
