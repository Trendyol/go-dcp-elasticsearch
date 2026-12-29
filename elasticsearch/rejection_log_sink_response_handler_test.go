package elasticsearch

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/client"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func newMockESClient(t *testing.T, fn roundTripFunc) *client.Client {
	t.Helper()
	c, err := client.NewClient(client.Config{
		Addresses:    []string{"http://mock.local:9200"},
		Transport:    fn,
		DisableRetry: true,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func assertPanics(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic")
		}
	}()
	fn()
}

func TestBatchItem_MarkSkipped(t *testing.T) {
	item := &BatchItem{}
	if item.IsSkipped {
		t.Fatal("expected IsSkipped=false initially")
	}
	item.MarkSkipped()
	if !item.IsSkipped {
		t.Fatal("expected IsSkipped=true after MarkSkipped")
	}
	var nilItem *BatchItem
	nilItem.MarkSkipped()
}

func TestRejectionLogSinkResponseHandler_LifecycleAndNamedCluster(t *testing.T) {
	var (
		mu       sync.Mutex
		requests []string
		indexed  []RejectionLog
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		requests = append(requests, r.Method+" "+r.URL.RequestURI())
		if r.Method == http.MethodPost {
			var doc RejectionLog
			_ = json.Unmarshal(body, &doc)
			indexed = append(indexed, doc)
		}
		mu.Unlock()

		switch r.Method {
		case http.MethodHead:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPut:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"acknowledged":true}`))
		case http.MethodPost:
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"result":"created"}`))
		}
	}))
	defer srv.Close()

	auditClient, err := client.NewClient(client.Config{Addresses: []string{srv.URL}, DisableRetry: true})
	if err != nil {
		t.Fatal(err)
	}
	defer auditClient.Close()

	defaultClient := newMockESClient(t, func(_ *http.Request) (*http.Response, error) {
		t.Fatal("default client must not be used when targetCluster points to audit")
		return nil, nil
	})

	h := NewRejectionLogSinkResponseHandler()
	cfg := &config.Config{
		Elasticsearch: config.Elasticsearch{
			RejectionLog: config.RejectionLog{
				TargetCluster: " audit ",
				IncludeSource: true,
			},
		},
	}
	h.OnInit(&SinkResponseHandlerInitContext{
		Config:              cfg,
		ElasticsearchClient: defaultClient,
		ElasticsearchClients: map[string]*client.Client{
			"":      defaultClient,
			"audit": auditClient,
		},
	})

	h.OnBeforeBulk(&SinkResponseHandlerBulkContext{})
	h.OnSuccess(&SinkResponseHandlerContext{})
	h.OnError(&SinkResponseHandlerContext{
		Action: &document.ESActionDocument{
			IndexName: "orders",
			ID:        []byte("doc-1"),
			Type:      document.Index,
			Source:    []byte(`{"bad":1}`),
		},
		Err: errors.New("mapper_parsing_exception"),
	})
	h.OnAfterBulk(&SinkResponseHandlerBulkContext{})

	mu.Lock()
	defer mu.Unlock()
	if len(requests) != 3 ||
		requests[0] != "HEAD /cbes-rejects" ||
		requests[1] != "PUT /cbes-rejects" ||
		requests[2] != "POST /cbes-rejects/_doc?refresh=false" {
		t.Fatalf("unexpected requests: %v", requests)
	}
	if len(indexed) != 1 || indexed[0].Index != "orders" || string(indexed[0].DocumentID) != "doc-1" ||
		indexed[0].Action != string(document.Index) || indexed[0].Source != `{"bad":1}` ||
		!strings.Contains(indexed[0].Error, "mapper_parsing_exception") {
		t.Fatalf("unexpected rejection log doc: %+v", indexed)
	}
}

func TestRejectionLogSinkResponseHandler_ExistingIndexCustomNameAndFallback(t *testing.T) {
	var created bool
	var gotSource string
	c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
		switch r.Method {
		case http.MethodHead:
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
		case http.MethodPut:
			created = true
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		default:
			raw, _ := io.ReadAll(r.Body)
			var doc RejectionLog
			_ = json.Unmarshal(raw, &doc)
			gotSource = doc.Source
			return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		}
	})

	h := NewRejectionLogSinkResponseHandler()
	h.OnInit(&SinkResponseHandlerInitContext{
		Config: &config.Config{Elasticsearch: config.Elasticsearch{
			RejectionLog: config.RejectionLog{Index: "my-rejects", TargetCluster: "missing", IncludeSource: false},
		}},
		ElasticsearchClient: c,
	})
	if created {
		t.Fatal("must not create index when HEAD returns 200")
	}
	h.OnError(&SinkResponseHandlerContext{
		Action: &document.ESActionDocument{IndexName: "orders", ID: []byte("2"), Type: document.Delete, Source: []byte(`{"secret":1}`)},
		Err:    errors.New("err"),
	})
	if gotSource != "" {
		t.Fatalf("expected empty source when IncludeSource=false, got %q", gotSource)
	}
}

func TestRejectionLogSinkResponseHandler_ErrorPanics(t *testing.T) {
	t.Run("exists_error_panics", func(t *testing.T) {
		c := newMockESClient(t, func(_ *http.Request) (*http.Response, error) {
			return nil, errors.New("dial failed")
		})
		h := NewRejectionLogSinkResponseHandler()
		assertPanics(t, func() {
			h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		})
	})

	t.Run("exists_http_500_panics", func(t *testing.T) {
		c := newMockESClient(t, func(_ *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		assertPanics(t, func() {
			h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		})
	})

	t.Run("create_error_panics", func(t *testing.T) {
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			return nil, errors.New("create failed")
		})
		h := NewRejectionLogSinkResponseHandler()
		assertPanics(t, func() {
			h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		})
	})

	t.Run("create_http_error_panics", func(t *testing.T) {
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader(`{"error":"denied"}`)), Header: http.Header{}}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		assertPanics(t, func() {
			h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		})
	})

	t.Run("create_already_exists_is_benign", func(t *testing.T) {
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			return &http.Response{
				StatusCode: http.StatusBadRequest,
				Body:       io.NopCloser(strings.NewReader(`{"error":{"type":"resource_already_exists_exception"}}`)),
				Header:     http.Header{},
			}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
	})

	t.Run("index_write_error_panics", func(t *testing.T) {
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			return nil, errors.New("write failed")
		})
		h := NewRejectionLogSinkResponseHandler()
		h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		assertPanics(t, func() {
			h.OnError(&SinkResponseHandlerContext{
				Action: &document.ESActionDocument{IndexName: "idx", ID: []byte("1"), Type: document.Index},
				Err:    errors.New("boom"),
			})
		})
	})

	t.Run("index_write_http_error_panics", func(t *testing.T) {
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader(`{"error":"forbidden"}`)), Header: http.Header{}}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		assertPanics(t, func() {
			h.OnError(&SinkResponseHandlerContext{
				Action: &document.ESActionDocument{IndexName: "idx", ID: []byte("1"), Type: document.Index},
				Err:    errors.New("boom"),
			})
		})
	})

	t.Run("nil_guards_truncation_and_redaction", func(t *testing.T) {
		var nilH *RejectionLogSinkResponseHandler
		nilH.OnInit(nil)
		assertPanics(t, func() {
			NewRejectionLogSinkResponseHandler().OnInit(nil)
		})
		assertPanics(t, func() {
			NewRejectionLogSinkResponseHandler().OnError(&SinkResponseHandlerContext{})
		})

		var stored RejectionLog
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &stored)
			return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		h.OnInit(&SinkResponseHandlerInitContext{
			Config:              &config.Config{Elasticsearch: config.Elasticsearch{RejectionLog: config.RejectionLog{IncludeSource: true}}},
			ElasticsearchClient: c,
		})
		h.OnError(nil) // skipped safely
		h.OnError(&SinkResponseHandlerContext{
			Action: &document.ESActionDocument{
				IndexName: "idx",
				ID:        []byte("1"),
				Type:      document.Index,
				Source:    []byte(strings.Repeat("a", maxRejectionLogSourceBytes+100)),
			},
			Err: errors.New("https://admin:topsecretpw@es.local:9200/_bulk"),
		})
		if strings.Contains(stored.Error, "topsecretpw") {
			t.Fatalf("expected URL credentials redacted in rejection error, got %q", stored.Error)
		}
		if !strings.HasSuffix(stored.Source, rejectionTruncatedIndicator) {
			t.Fatalf("expected oversized source truncated, got len=%d", len(stored.Source))
		}

		// Normal ES rejection prose containing '@' and '?' must NOT be wiped.
		proseErr := `mapper_parsing_exception: failed to parse field [@timestamp] for 'alice@example.com'? auth_type=foo`
		h.OnError(&SinkResponseHandlerContext{
			Action: &document.ESActionDocument{IndexName: "idx", ID: []byte("2"), Type: document.Index},
			Err:    errors.New(proseErr),
		})
		if stored.Error != proseErr {
			t.Fatalf("rejection log corrupted normal prose:\ngot:  %q\nwant: %q", stored.Error, proseErr)
		}

		// Canceled ctx.Context aborts OnError immediately without waiting 30s.
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		assertPanics(t, func() {
			h.OnError(&SinkResponseHandlerContext{
				Context: cancelCtx,
				Action:  &document.ESActionDocument{IndexName: "idx", ID: []byte("3"), Type: document.Index},
				Err:     errors.New("err"),
			})
		})
	})

	t.Run("index_write_retries_429", func(t *testing.T) {
		var postCalls int
		c := newMockESClient(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodHead {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
			}
			postCalls++
			if postCalls == 1 {
				return &http.Response{StatusCode: http.StatusTooManyRequests, Body: io.NopCloser(strings.NewReader(`{"error":"busy"}`)), Header: http.Header{}}, nil
			}
			return &http.Response{StatusCode: http.StatusCreated, Body: io.NopCloser(strings.NewReader("{}")), Header: http.Header{}}, nil
		})
		h := NewRejectionLogSinkResponseHandler()
		h.OnInit(&SinkResponseHandlerInitContext{Config: &config.Config{}, ElasticsearchClient: c})
		h.OnError(&SinkResponseHandlerContext{
			Action: &document.ESActionDocument{IndexName: "idx", ID: []byte("1"), Type: document.Index},
			Err:    errors.New("bad"),
		})
		if postCalls != 2 {
			t.Fatalf("expected 429 retry to succeed on 2nd attempt, got %d calls", postCalls)
		}
	})
}

func TestVersionConflictError(t *testing.T) {
	var nilErr *VersionConflictError
	if nilErr.Error() != "" {
		t.Fatalf("expected empty string for nil VersionConflictError, got %q", nilErr.Error())
	}
	noReason := &VersionConflictError{Status: 409, Type: "version_conflict_engine_exception"}
	if got := noReason.Error(); got != "elasticsearch version conflict (409 version_conflict_engine_exception)" {
		t.Fatalf("unexpected Error() without reason: %q", got)
	}
	withReason := &VersionConflictError{Status: 409, Type: "version_conflict_engine_exception", Reason: "current [5] > [4]"}
	if got := withReason.Error(); !strings.Contains(got, "current [5] > [4]") {
		t.Fatalf("unexpected Error() with reason: %q", got)
	}
}
