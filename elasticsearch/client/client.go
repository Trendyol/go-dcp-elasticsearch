package client

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/logger"
	"github.com/valyala/fasthttp"
)

const (
	defaultClientMaxRetries    = 3
	defaultReadTimeout         = 30 * time.Second
	defaultWriteTimeout        = 30 * time.Second
	defaultDialTimeout         = 5 * time.Second
	defaultMaxConnWaitTimeout  = 5 * time.Second
	defaultMaxResponseBodySize = 64 * 1024 * 1024 // 64 MiB
	defaultClientRetryInitial  = 50 * time.Millisecond
	defaultClientRetryMax      = 5 * time.Second
	maxErrorBodyPreview        = 512
	maxPooledBufferCap         = 16 * 1024 * 1024
	contentTypeJSON            = "application/json"
	contentTypeNDJSON          = "application/x-ndjson"
	nilResponseText            = "<nil>"
	bulkFilterPathQuery        = "filter_path=errors,items.*.status,items.*.error,items.*._id,items.*._index"
)

var errResponseTooLarge = errors.New("elasticsearch client: response body exceeds maximum size")

var bodyBufPool = sync.Pool{
	New: func() any {
		return new(bytes.Buffer)
	},
}

// Config configures a lightweight Elasticsearch HTTP client compatible with
// Elasticsearch 7.x, 8.x, and 9.x clusters over fasthttp.
type Config struct {
	Transport                 http.RoundTripper `json:"-"` // Optional; when nil, uses fasthttp directly.
	TLS                       *config.TLS
	MaxConnsPerHost           *int
	MaxIdleConnDuration       *time.Duration
	ReadTimeout               *time.Duration
	WriteTimeout              *time.Duration
	DialTimeout               *time.Duration
	MaxConnWaitTimeout        *time.Duration
	MaxResponseBodySize       *int
	Username                  string
	Password                  string `json:"-"`
	Addresses                 []string
	DiscoverNodesInterval     time.Duration
	MaxRetries                int
	MaxIdemponentCallAttempts int
	CompressRequestBody       bool
	DiscoverNodesOnStart      bool
	DisableRetry              bool
}

// MarshalJSON serializes Config with embedded URL credentials redacted
// (Password, Transport, and TLS key material are tagged json:"-").
func (cfg Config) MarshalJSON() ([]byte, error) {
	type configJSON Config
	cp := cfg
	if len(cp.Addresses) > 0 {
		cp.Addresses = config.SanitizeURLs(cp.Addresses)
	}
	return json.Marshal(configJSON(cp))
}

// String formats Config with credentials and TLS key material redacted.
func (cfg Config) String() string {
	pw := ""
	if cfg.Password != "" {
		pw = "*****"
	}
	return fmt.Sprintf(
		"client.Config{addresses:%v username:%q password:%q maxRetries:%d disableRetry:%t compress:%t}",
		config.SanitizeURLs(cfg.Addresses), cfg.Username, pw, cfg.MaxRetries, cfg.DisableRetry, cfg.CompressRequestBody,
	)
}

// LogValue implements slog.LogValuer with credentials and TLS key material redacted.
func (cfg Config) LogValue() slog.Value {
	pw := ""
	if cfg.Password != "" {
		pw = "*****"
	}
	attrs := []slog.Attr{
		slog.Any("addresses", config.SanitizeURLs(cfg.Addresses)),
		slog.String("username", cfg.Username),
		slog.String("password", pw),
		slog.Int("maxRetries", cfg.MaxRetries),
		slog.Bool("disableRetry", cfg.DisableRetry),
		slog.Bool("compressRequestBody", cfg.CompressRequestBody),
	}
	if cfg.TLS != nil {
		attrs = append(attrs, slog.Any("tls", *cfg.TLS))
	}
	return slog.GroupValue(attrs...)
}

// Response represents an HTTP response from Elasticsearch.
type Response struct {
	Header     http.Header
	Body       io.ReadCloser
	raw        []byte
	maxBytes   int
	StatusCode int
	hasRaw     bool
}

// Bytes returns the full response body bytes without extra copying when buffered
// by Client, falling back to reading and caching Body (bounded by max response size).
func (r *Response) Bytes() ([]byte, error) {
	if r == nil {
		return nil, errors.New("elasticsearch response is nil")
	}
	if r.hasRaw {
		return r.raw, nil
	}
	if r.Body == nil {
		r.hasRaw = true
		return nil, nil
	}
	limit := r.maxBytes
	if limit <= 0 {
		limit = defaultMaxResponseBodySize
	}
	data, err := readBodyWithLimit(r.Body, limit)
	_ = r.Body.Close()
	if err != nil {
		return nil, err
	}
	r.raw = data
	r.hasRaw = true
	r.Body = io.NopCloser(bytes.NewReader(data))
	return data, nil
}

// Status returns the standard HTTP status string (e.g. "200 OK").
func (r *Response) Status() string {
	if r == nil {
		return ""
	}
	text := http.StatusText(r.StatusCode)
	if text == "" {
		return strconv.Itoa(r.StatusCode)
	}
	return fmt.Sprintf("%d %s", r.StatusCode, text)
}

// IsError reports whether the response has a non-2xx status code.
func (r *Response) IsError() bool {
	return r == nil || r.StatusCode < 200 || r.StatusCode > 299
}

// String formats the status line and response body (preserving Body for further reads).
func (r *Response) String() string {
	if r == nil {
		return nilResponseText
	}
	bodyBytes, err := r.Bytes()
	if err != nil {
		return fmt.Sprintf("[%s] <read error: %v>", r.Status(), err)
	}
	if len(bodyBytes) == 0 {
		return fmt.Sprintf("[%s]", r.Status())
	}
	return fmt.Sprintf("[%s] %s", r.Status(), string(bodyBytes))
}

// Preview formats the status line and up to maxBytes of the response body
// (truncated cleanly on a UTF-8 rune boundary) so error logs and panics stay bounded.
func (r *Response) Preview(maxBytes int) string {
	if r == nil {
		return nilResponseText
	}
	bodyBytes, err := r.Bytes()
	if err != nil {
		return fmt.Sprintf("[%s] <read error: %v>", r.Status(), err)
	}
	if len(bodyBytes) == 0 {
		return fmt.Sprintf("[%s]", r.Status())
	}
	if maxBytes > 0 && len(bodyBytes) > maxBytes {
		cut := maxBytes
		for cut > 0 && (bodyBytes[cut]&0xc0) == 0x80 {
			cut--
		}
		return fmt.Sprintf("[%s] %s...(truncated, %d bytes)", r.Status(), string(bodyBytes[:cut]), len(bodyBytes))
	}
	return fmt.Sprintf("[%s] %s", r.Status(), string(bodyBytes))
}

func formatResponsePreview(r *Response) string {
	return r.Preview(maxErrorBodyPreview)
}

type connTracker struct {
	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

func newConnTracker() *connTracker {
	return &connTracker{conns: make(map[net.Conn]struct{})}
}

func (ct *connTracker) track(c net.Conn) (net.Conn, error) {
	ct.mu.Lock()
	if ct.closed {
		ct.mu.Unlock()
		_ = c.Close()
		return nil, context.Canceled
	}
	tc := &trackedConn{Conn: c, tracker: ct}
	ct.conns[tc] = struct{}{}
	ct.mu.Unlock()
	return tc, nil
}

func (ct *connTracker) untrack(c net.Conn) {
	ct.mu.Lock()
	delete(ct.conns, c)
	ct.mu.Unlock()
}

func (ct *connTracker) closeAll() {
	ct.mu.Lock()
	ct.closed = true
	snapshot := make([]net.Conn, 0, len(ct.conns))
	for c := range ct.conns {
		snapshot = append(snapshot, c)
	}
	clear(ct.conns)
	ct.mu.Unlock()
	for _, c := range snapshot {
		_ = c.Close()
	}
}

type trackedConn struct {
	net.Conn
	tracker *connTracker
	once    sync.Once
}

func (tc *trackedConn) Close() error {
	var err error
	tc.once.Do(func() {
		tc.tracker.untrack(tc)
		err = tc.Conn.Close()
	})
	return err
}

// Client is a lightweight, fasthttp-backed Elasticsearch REST client supporting
// round-robin multi-node pooling, dead-node failover, /_nodes/http discovery,
// gzip request compression, TLS/mTLS, and Elasticsearch 7.x–9.x.
type Client struct {
	transport           http.RoundTripper
	fastClient          *fasthttp.Client
	conns               *connTracker
	pool                *nodePool
	stopCtx             context.Context
	stopCancel          context.CancelFunc
	stopCh              chan struct{}
	discoveryDone       chan struct{}
	discoveryCancel     context.CancelFunc
	defaultAuth         string
	maxRetries          int
	maxResponseBodySize int
	compressRequestBody bool
	disableRetry        bool
	disableBulkRetry    bool
	hasDiscoveryLoop    bool
	closeOnce           sync.Once
}

// NewElasticClient builds a Client from the default cluster block of cfg.
func NewElasticClient(cfg *config.Config) (*Client, error) {
	if cfg == nil {
		return nil, errors.New("elasticsearch client: config cannot be nil")
	}
	return NewElasticClientFromElasticsearch(&cfg.Elasticsearch)
}

// NewElasticClientFromElasticsearch builds a Client from a single cluster block.
func NewElasticClientFromElasticsearch(es *config.Elasticsearch) (*Client, error) {
	if es == nil {
		return nil, errors.New("elasticsearch client: elasticsearch config cannot be nil")
	}
	var discoverInterval time.Duration
	if es.DiscoverNodesInterval != nil {
		discoverInterval = *es.DiscoverNodesInterval
	}

	cfg := Config{
		Addresses:                 es.Urls,
		Username:                  es.Username,
		Password:                  es.Password,
		MaxRetries:                es.MaxRetries,
		MaxConnsPerHost:           es.MaxConnsPerHost,
		MaxIdleConnDuration:       es.MaxIdleConnDuration,
		ReadTimeout:               es.ReadTimeout,
		WriteTimeout:              es.WriteTimeout,
		DialTimeout:               es.DialTimeout,
		MaxConnWaitTimeout:        es.MaxConnWaitTimeout,
		MaxResponseBodySize:       es.MaxResponseBodySize,
		MaxIdemponentCallAttempts: es.MaxIdemponentCallAttempts,
		CompressRequestBody:       es.CompressionEnabled,
		DiscoverNodesOnStart:      !es.DisableDiscoverNodesOnStart,
		DiscoverNodesInterval:     discoverInterval,
		TLS:                       es.TLS,
	}

	// When selective bulk retries are enabled, disable client-level retries only on
	// bulk endpoints (Bulk/BulkWithContext/BulkSlices) so non-bulk callers sharing
	// this Client (such as RejectionLogSinkResponseHandler or Mapper lookups) retain
	// client retry and failover semantics.
	c, err := NewClient(cfg)
	if err != nil {
		return nil, err
	}
	if es.Retry != nil && es.Retry.Enabled {
		c.disableBulkRetry = true
	}
	return c, nil
}

// NewClient constructs a Client from cfg.
func NewClient(cfg Config) (*Client, error) {
	requireTLS := !isZeroTLS(cfg.TLS)
	defaultAuth := encodeBasicAuth(cfg.Username, cfg.Password)
	pool, err := newNodePool(cfg.Addresses, defaultAuth, requireTLS)
	if err != nil {
		return nil, err
	}

	maxRespSize := defaultMaxResponseBodySize
	if cfg.MaxResponseBodySize != nil {
		if *cfg.MaxResponseBodySize <= 0 || *cfg.MaxResponseBodySize == math.MaxInt {
			return nil, fmt.Errorf(
				"elasticsearch client: maxResponseBodySize must be between 1 and math.MaxInt-1 (got %d)",
				*cfg.MaxResponseBodySize,
			)
		}
		maxRespSize = *cfg.MaxResponseBodySize
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())

	var (
		fastClient *fasthttp.Client
		tracker    *connTracker
	)
	if cfg.Transport == nil {
		tracker = newConnTracker()
		fastClient, err = newFastHTTPClient(stopCtx, cfg, maxRespSize, tracker, pool)
		if err != nil {
			stopCancel()
			return nil, err
		}
	}

	maxRetries := cfg.MaxRetries
	if !cfg.DisableRetry && maxRetries <= 0 {
		maxRetries = defaultClientMaxRetries
	}

	c := &Client{
		transport:           cfg.Transport,
		fastClient:          fastClient,
		conns:               tracker,
		pool:                pool,
		stopCtx:             stopCtx,
		stopCancel:          stopCancel,
		stopCh:              make(chan struct{}),
		discoveryDone:       make(chan struct{}),
		defaultAuth:         defaultAuth,
		maxRetries:          maxRetries,
		maxResponseBodySize: maxRespSize,
		compressRequestBody: cfg.CompressRequestBody,
		disableRetry:        cfg.DisableRetry,
	}

	if cfg.DiscoverNodesOnStart {
		if err := c.DiscoverNodes(context.Background()); err != nil {
			logger.Log.Warn("elasticsearch initial node discovery failed; using configured URLs", "error", sanitizeError(err))
		}
	}

	if cfg.DiscoverNodesInterval > 0 {
		c.hasDiscoveryLoop = true
		c.startDiscoveryLoop(cfg.DiscoverNodesInterval)
	}

	return c, nil
}

func resolvePositiveDuration(name string, opt *time.Duration, def time.Duration) (time.Duration, error) {
	if opt == nil {
		return def, nil
	}
	if *opt <= 0 {
		return 0, fmt.Errorf("elasticsearch client: %s must be positive (got %v)", name, *opt)
	}
	return *opt, nil
}

func newFastHTTPClient(
	stopCtx context.Context,
	cfg Config,
	maxRespSize int,
	tracker *connTracker,
	pool *nodePool,
) (*fasthttp.Client, error) {
	maxAttempts := max(cfg.MaxIdemponentCallAttempts, 1)

	dialTimeout, err := resolvePositiveDuration("dialTimeout", cfg.DialTimeout, defaultDialTimeout)
	if err != nil {
		return nil, err
	}
	readTimeout, err := resolvePositiveDuration("readTimeout", cfg.ReadTimeout, defaultReadTimeout)
	if err != nil {
		return nil, err
	}
	writeTimeout, err := resolvePositiveDuration("writeTimeout", cfg.WriteTimeout, defaultWriteTimeout)
	if err != nil {
		return nil, err
	}
	maxConnWait, err := resolvePositiveDuration("maxConnWaitTimeout", cfg.MaxConnWaitTimeout, defaultMaxConnWaitTimeout)
	if err != nil {
		return nil, err
	}
	maxIdleConn, err := resolvePositiveDuration("maxIdleConnDuration", cfg.MaxIdleConnDuration, fasthttp.DefaultMaxIdleConnDuration)
	if err != nil {
		return nil, err
	}

	fc := &fasthttp.Client{
		MaxConnsPerHost:           fasthttp.DefaultMaxConnsPerHost,
		MaxIdleConnDuration:       maxIdleConn,
		MaxIdemponentCallAttempts: maxAttempts,
		ReadTimeout:               readTimeout,
		WriteTimeout:              writeTimeout,
		MaxConnWaitTimeout:        maxConnWait,
		MaxResponseBodySize:       maxRespSize,
		DialDualStack:             true,
		DisablePathNormalizing:    true,
		DialTimeout:               makeDialTimeoutFunc(stopCtx, dialTimeout, tracker, pool),
		ConfigureClient: func(hc *fasthttp.HostClient) error {
			hc.SecureErrorLogMessage = true
			return nil
		},
	}

	if cfg.MaxConnsPerHost != nil {
		if *cfg.MaxConnsPerHost <= 0 {
			return nil, fmt.Errorf("elasticsearch client: maxConnsPerHost must be positive (got %d)", *cfg.MaxConnsPerHost)
		}
		fc.MaxConnsPerHost = *cfg.MaxConnsPerHost
	}
	if !isZeroTLS(cfg.TLS) {
		tlsConfig, err := buildTLSConfig(cfg.TLS)
		if err != nil {
			return nil, err
		}
		fc.TLSConfig = tlsConfig
	}

	return fc, nil
}

func makeDialTimeoutFunc(
	stopCtx context.Context,
	dialTimeout time.Duration,
	tracker *connTracker,
	pool *nodePool,
) fasthttp.DialFuncWithTimeout {
	return func(addr string, timeout time.Duration) (net.Conn, error) {
		effective := dialTimeout
		if timeout > 0 && timeout < effective {
			effective = timeout
		}
		dialCtx, cancel := context.WithTimeout(stopCtx, effective)
		defer cancel()
		dialer := &net.Dialer{}
		dialAddr := addr
		if pool != nil {
			if seedAddr, isSeed := pool.resolveSeedHostPort(addr); isSeed {
				// Restore original case-sensitive IPv6 zone ID (fasthttp lowercases u.host).
				dialAddr = seedAddr
			} else {
				dialer.Control = pool.discoveredDialControl
			}
		}
		conn, err := dialer.DialContext(dialCtx, "tcp", dialAddr)
		if err != nil {
			return nil, err
		}
		return tracker.track(conn)
	}
}

// Close stops background node discovery, interrupts active connections, and unblocks pending retries.
// Safe to call repeatedly.
func (c *Client) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.discoveryCancel != nil {
			c.discoveryCancel()
		}
		if c.stopCancel != nil {
			c.stopCancel()
		}
		if c.stopCh != nil {
			close(c.stopCh)
		}
		if c.conns != nil {
			c.conns.closeAll()
		}
		if c.hasDiscoveryLoop && c.discoveryDone != nil {
			<-c.discoveryDone
		}
		if c.fastClient != nil {
			c.fastClient.CloseIdleConnections()
		}
	})
}

// URLs returns a snapshot of active node base URLs with credentials and tokens redacted.
func (c *Client) URLs() []string {
	if c == nil || c.pool == nil {
		return nil
	}
	return c.pool.urls()
}

// Bulk submits an NDJSON payload to POST /_bulk (compatible with ES 7.x–9.x).
func (c *Client) Bulk(body io.Reader) (*Response, error) {
	return c.BulkWithContext(context.Background(), body)
}

// BulkWithContext submits an NDJSON payload to POST /_bulk with ctx.
func (c *Client) BulkWithContext(ctx context.Context, body io.Reader) (*Response, error) {
	return c.doRequest(ctx, http.MethodPost, "/_bulk", bulkFilterPathQuery, body, contentTypeNDJSON, c != nil && c.disableBulkRetry)
}

// RetryEnabled reports whether this client performs client-level retries on
// bulk transport errors and retryable HTTP statuses (502/503/504).
func (c *Client) RetryEnabled() bool {
	return c != nil && !c.disableRetry && !c.disableBulkRetry && c.maxRetries > 0
}

// BulkSlices submits pre-encoded NDJSON action slices directly to POST /_bulk using a
// single pre-sized pooled buffer, avoiding per-slice io.Reader overhead and trimming
// unused response metadata via filter_path (compatible with ES 7.x–9.x).
func (c *Client) BulkSlices(ctx context.Context, slices [][]byte) (*Response, error) {
	return c.bulkSlices(ctx, slices, c != nil && c.disableBulkRetry)
}

// BulkSlicesOnce executes a single HTTP attempt of POST /_bulk without client-level
// retries (still updating dead-node health). Used by the selective bulk retry layer
// so non-bulk callers sharing the Client retain client-level retries.
func (c *Client) BulkSlicesOnce(ctx context.Context, slices [][]byte) (*Response, error) {
	return c.bulkSlices(ctx, slices, true)
}

func (c *Client) bulkSlices(ctx context.Context, slices [][]byte, singleAttempt bool) (*Response, error) {
	if c == nil || c.pool == nil {
		return nil, errors.New("elasticsearch client: uninitialized client")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	payload, compressed, release, err := c.prepareSlicesPayload(slices)
	if err != nil {
		return nil, err
	}
	lease := newPayloadLease(release)
	defer lease.release()

	return c.executePayload(
		ctx, http.MethodPost, "/_bulk", bulkFilterPathQuery,
		payload, contentTypeNDJSON, compressed, lease, singleAttempt,
	)
}

// Index writes a document to /<index>/_doc (or /<index>/_doc/<docID> when docID is non-empty).
func (c *Client) Index(ctx context.Context, index, docID string, body io.Reader, refresh string) (*Response, error) {
	if err := validateIndexName(index); err != nil {
		return nil, err
	}
	escapedIndex := url.PathEscape(index)
	method := http.MethodPost
	path := "/" + escapedIndex + "/_doc"
	if docID != "" {
		if err := validateDocID(docID); err != nil {
			return nil, err
		}
		method = http.MethodPut
		path += "/" + url.PathEscape(docID)
	}
	rawQuery := ""
	if refresh != "" {
		rawQuery = "refresh=" + url.QueryEscape(refresh)
	}
	return c.Do(ctx, method, path, rawQuery, body, contentTypeJSON)
}

// IndicesExists sends HEAD /<index> to check whether an index exists.
func (c *Client) IndicesExists(ctx context.Context, index string) (*Response, error) {
	if err := validateIndexName(index); err != nil {
		return nil, err
	}
	return c.Do(ctx, http.MethodHead, "/"+url.PathEscape(index), "", nil, "")
}

// IndicesCreate sends PUT /<index> to create an index with an optional JSON settings/mappings body.
func (c *Client) IndicesCreate(ctx context.Context, index string, body io.Reader) (*Response, error) {
	if err := validateIndexName(index); err != nil {
		return nil, err
	}
	ct := ""
	if body != nil {
		ct = contentTypeJSON
	}
	return c.Do(ctx, http.MethodPut, "/"+url.PathEscape(index), "", body, ct)
}

// Count sends GET (or POST when body != nil) to /<index>/_count (or /_count when index is empty).
func (c *Client) Count(ctx context.Context, index string, body io.Reader) (*Response, error) {
	path := "/_count"
	if index != "" {
		if err := validateIndexName(index); err != nil {
			return nil, err
		}
		path = "/" + url.PathEscape(index) + "/_count"
	}
	ct := ""
	if body != nil {
		ct = contentTypeJSON
	}
	return c.Do(ctx, http.MethodGet, path, "", body, ct)
}

// Info sends GET / to retrieve cluster metadata and version info.
func (c *Client) Info(ctx context.Context) (*Response, error) {
	return c.Do(ctx, http.MethodGet, "/", "", nil, "")
}

func (c *Client) maxAttempts() int {
	if c.disableRetry || c.maxRetries <= 0 {
		return 1
	}
	if c.maxRetries == math.MaxInt {
		return c.maxRetries
	}
	return c.maxRetries + 1
}

// Do executes an arbitrary Elasticsearch REST request with pooling, optional gzip compression,
// and client-level retry/failover (unless DisableRetry is set).
func (c *Client) Do(
	ctx context.Context,
	method, path, rawQuery string,
	body io.Reader,
	contentType string,
) (*Response, error) {
	return c.doRequest(ctx, method, path, rawQuery, body, contentType, false)
}

func (c *Client) doRequest(
	ctx context.Context,
	method, path, rawQuery string,
	body io.Reader,
	contentType string,
	singleAttempt bool,
) (*Response, error) {
	if c == nil || c.pool == nil {
		return nil, errors.New("elasticsearch client: uninitialized client")
	}
	if !isValidHTTPMethod(method) {
		return nil, fmt.Errorf("elasticsearch client: invalid HTTP method %q", method)
	}
	if !isValidHeaderValue(contentType) {
		return nil, errors.New("elasticsearch client: invalid Content-Type header")
	}
	if hasControlChar(path) || strings.ContainsRune(path, ' ') {
		return nil, errors.New("elasticsearch client: invalid request path")
	}
	if hasControlChar(rawQuery) || strings.ContainsAny(rawQuery, " #") {
		return nil, errors.New("elasticsearch client: invalid request query")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	payload, compressed, release, err := c.preparePayload(body)
	if err != nil {
		return nil, err
	}
	lease := newPayloadLease(release)
	defer lease.release()

	if method == http.MethodHead && len(payload) > 0 {
		return nil, errors.New("elasticsearch client: HEAD request cannot have a body")
	}
	if method == http.MethodGet && len(payload) > 0 {
		method = http.MethodPost
	}
	if len(payload) == 0 && (method == http.MethodGet || method == http.MethodHead) {
		contentType = ""
	}
	return c.executePayload(ctx, method, path, rawQuery, payload, contentType, compressed, lease, singleAttempt)
}

func isNonRetryableResponseError(err error) bool {
	return errors.Is(err, fasthttp.ErrBodyTooLarge) || errors.Is(err, errResponseTooLarge)
}

func (c *Client) executePayload(
	ctx context.Context,
	method, path, rawQuery string,
	payload []byte,
	contentType string,
	compressed bool,
	lease *payloadLease,
	singleAttempt bool,
) (*Response, error) {
	maxAttempts := c.maxAttempts()
	if singleAttempt {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := range maxAttempts {
		if err := c.checkCanceled(ctx); err != nil {
			return nil, err
		}
		target := c.pool.pick()
		resp, err := c.doWithNodeLease(ctx, target, method, path, rawQuery, payload, contentType, compressed, lease)
		if err != nil {
			safeErr := sanitizeError(err)
			if cancelErr := c.checkCanceled(ctx); cancelErr != nil {
				return nil, cancelErr
			}
			if isNonRetryableResponseError(err) {
				logger.Log.Error("elasticsearch error", "error", safeErr)
				return nil, safeErr
			}
			if !errors.Is(err, fasthttp.ErrNoFreeConns) {
				c.pool.markFailure(target)
			}
			logger.Log.Error("elasticsearch error", "error", safeErr)
			lastErr = safeErr
			if attempt+1 < maxAttempts {
				poolCount := max(c.pool.count(), 1)
				if waitErr := c.waitRetryBackoff(ctx, attempt, poolCount); waitErr != nil {
					return nil, waitErr
				}
			}
			continue
		}
		if isClientRetryableStatus(resp.StatusCode) {
			c.pool.markFailure(target)
			if attempt+1 < maxAttempts {
				closeResponse(resp)
				poolCount := max(c.pool.count(), 1)
				if waitErr := c.waitRetryBackoff(ctx, attempt, poolCount); waitErr != nil {
					return nil, waitErr
				}
				continue
			}
			return resp, nil
		}
		c.pool.markSuccess(target)
		return resp, nil
	}
	return nil, lastErr
}

// waitRetryBackoff sleeps with exponential backoff + full jitter once an entire
// round of pool nodes has been attempted, so failing over to a healthy sibling
// node is immediate while outages never tight-spin CPU/sockets/logs.
func (c *Client) waitRetryBackoff(ctx context.Context, attempt, poolCount int) error {
	if attempt+1 < poolCount {
		return nil
	}
	round := (attempt + 1) / poolCount
	backoff := defaultClientRetryInitial
	for i := 1; i < round; i++ {
		if backoff > defaultClientRetryMax/2 {
			backoff = defaultClientRetryMax
			break
		}
		backoff *= 2
	}
	if backoff > defaultClientRetryMax {
		backoff = defaultClientRetryMax
	}
	delay := randomDurationUpTo(backoff)
	if delay <= 0 {
		return c.checkCanceled(ctx)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.stopCh:
		return context.Canceled
	case <-timer.C:
		return nil
	}
}

func randomDurationUpTo(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return limit / 2
	}
	return time.Duration(binary.LittleEndian.Uint64(buf[:]) % (uint64(limit) + 1))
}

func (c *Client) checkCanceled(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.stopCh != nil {
		select {
		case <-c.stopCh:
			return context.Canceled
		default:
		}
	}
	return nil
}

func (c *Client) preparePayload(body io.Reader) (payload []byte, compressed bool, release func(), err error) {
	noop := func() {}
	if body == nil {
		return nil, false, noop, nil
	}

	rawBuf := acquireBodyBuf()
	if _, err := rawBuf.ReadFrom(body); err != nil {
		releaseBodyBuf(rawBuf)
		return nil, false, noop, err
	}
	return c.maybeCompressBuffer(rawBuf)
}

func (c *Client) prepareSlicesPayload(slices [][]byte) (payload []byte, compressed bool, release func(), err error) {
	noop := func() {}
	total := 0
	for _, s := range slices {
		if len(s) > math.MaxInt-total {
			return nil, false, noop, errors.New("elasticsearch client: bulk payload size overflows int")
		}
		total += len(s)
	}
	if total == 0 {
		return nil, false, noop, nil
	}
	rawBuf := acquireBodyBuf()
	rawBuf.Grow(total)
	for _, s := range slices {
		_, _ = rawBuf.Write(s)
	}
	return c.maybeCompressBuffer(rawBuf)
}

func (c *Client) maybeCompressBuffer(rawBuf *bytes.Buffer) (payload []byte, compressed bool, release func(), err error) {
	noop := func() {}
	raw := rawBuf.Bytes()
	if c.compressRequestBody && len(raw) > 0 {
		gzBuf := acquireBodyBuf()
		_, gzErr := fasthttp.WriteGzip(gzBuf, raw)
		releaseBodyBuf(rawBuf)
		if gzErr != nil {
			releaseBodyBuf(gzBuf)
			return nil, false, noop, gzErr
		}
		return gzBuf.Bytes(), true, func() { releaseBodyBuf(gzBuf) }, nil
	}
	return raw, false, func() { releaseBodyBuf(rawBuf) }, nil
}

// payloadLease reference-counts pooled request buffers so an async canceled
// fasthttp call never accesses a buffer recycled back into bodyBufPool.
type payloadLease struct {
	fn   func()
	refs atomic.Int32
}

func newPayloadLease(fn func()) *payloadLease {
	l := &payloadLease{fn: fn}
	l.refs.Store(1)
	return l
}

func (l *payloadLease) retain() {
	if l != nil {
		l.refs.Add(1)
	}
}

func (l *payloadLease) release() {
	if l == nil {
		return
	}
	if l.refs.Add(-1) == 0 && l.fn != nil {
		l.fn()
	}
}

func (c *Client) doWithNode(
	ctx context.Context,
	target *node,
	method, path, rawQuery string,
	payload []byte,
	contentType string,
	compressed bool,
) (*Response, error) {
	return c.doWithNodeLease(ctx, target, method, path, rawQuery, payload, contentType, compressed, nil)
}

func (c *Client) doWithNodeLease(
	ctx context.Context,
	target *node,
	method, path, rawQuery string,
	payload []byte,
	contentType string,
	compressed bool,
	lease *payloadLease,
) (*Response, error) {
	if target == nil {
		return nil, errors.New("elasticsearch client: no available nodes")
	}
	reqURL := buildRequestURL(target.baseURL, path, rawQuery)
	if c.transport != nil {
		return c.doRoundTripper(ctx, target, method, reqURL, payload, contentType, compressed)
	}
	return c.doFastHTTP(ctx, target, method, reqURL, payload, contentType, compressed, lease)
}

func (c *Client) doFastHTTPOnce(
	ctx context.Context,
	target *node,
	method, reqURL string,
	payload []byte,
	contentType string,
	compressed bool,
) (*Response, error) {
	freq := fasthttp.AcquireRequest()
	defer fasthttp.ReleaseRequest(freq)
	fres := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseResponse(fres)

	freq.SetRequestURI(reqURL)
	freq.URI().DisablePathNormalizing = true
	freq.Header.SetMethod(method)
	freq.Header.Set("Accept", contentTypeJSON)
	if contentType != "" {
		freq.Header.SetContentType(contentType)
	}
	if compressed {
		freq.Header.Set("Content-Encoding", "gzip")
	}
	if target.authHeader != "" {
		freq.Header.Set("Authorization", target.authHeader)
	}
	if len(payload) > 0 {
		freq.SetBodyRaw(payload)
	}

	var err error
	if deadline, ok := ctx.Deadline(); ok {
		err = c.fastClient.DoDeadline(freq, fres, deadline)
	} else {
		err = c.fastClient.Do(freq, fres)
	}
	if err != nil {
		return nil, err
	}

	headers := make(http.Header, fres.Header.Len())
	for k, v := range fres.Header.All() {
		headers.Add(string(k), string(v))
	}

	limit := c.maxResponseBodySize
	if limit <= 0 {
		limit = defaultMaxResponseBodySize
	}

	respBody := fres.Body()
	if hasSingleGzipEncoding(headers) && len(respBody) > 0 {
		// Use BodyGunzipWithLimit (not BodyUncompressedWithLimit) so both "gzip" and
		// RFC 9110 alias "x-gzip" / comma-padded values decompress while enforcing limit.
		uncompressed, gunzipErr := fres.BodyGunzipWithLimit(limit)
		if gunzipErr != nil {
			return nil, fmt.Errorf("elasticsearch client: decompress gzip response: %w", gunzipErr)
		}
		respBody = uncompressed
		headers.Del("Content-Encoding")
		headers.Del("Content-Length")
	}
	// Copy response bytes before fasthttp.ReleaseResponse recycles fres.
	copied := append([]byte(nil), respBody...)

	return &Response{
		StatusCode: fres.StatusCode(),
		Header:     headers,
		Body:       io.NopCloser(bytes.NewReader(copied)),
		raw:        copied,
		maxBytes:   limit,
		hasRaw:     true,
	}, nil
}

type fastHTTPResult struct {
	resp *Response
	err  error
}

func (c *Client) doFastHTTP(
	ctx context.Context,
	target *node,
	method, reqURL string,
	payload []byte,
	contentType string,
	compressed bool,
	lease *payloadLease,
) (*Response, error) {
	if ctx.Done() == nil && c.stopCh == nil {
		return c.doFastHTTPOnce(ctx, target, method, reqURL, payload, contentType, compressed)
	}
	if err := c.checkCanceled(ctx); err != nil {
		return nil, err
	}

	ch := make(chan fastHTTPResult, 1)
	lease.retain()
	go func() {
		defer lease.release()
		resp, err := c.doFastHTTPOnce(ctx, target, method, reqURL, payload, contentType, compressed)
		ch <- fastHTTPResult{resp: resp, err: err}
	}()

	select {
	case res := <-ch:
		return res.resp, res.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.stopCh:
		return nil, context.Canceled
	}
}

func (c *Client) doRoundTripper(
	ctx context.Context,
	target *node,
	method, reqURL string,
	payload []byte,
	contentType string,
	compressed bool,
) (*Response, error) {
	var bodyReader io.Reader
	if len(payload) > 0 {
		bodyReader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, reqURL, bodyReader)
	if err != nil {
		return nil, sanitizeError(err)
	}
	req.Header.Set("Accept", contentTypeJSON)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if compressed {
		req.Header.Set("Content-Encoding", "gzip")
	}
	if target.authHeader != "" {
		req.Header.Set("Authorization", target.authHeader)
	}

	httpResp, err := c.transport.RoundTrip(req)
	if err != nil {
		return nil, sanitizeError(err)
	}
	if httpResp == nil {
		return nil, errors.New("elasticsearch client: transport returned nil response")
	}

	limit := c.maxResponseBodySize
	if limit <= 0 {
		limit = defaultMaxResponseBodySize
	}
	headers := httpResp.Header.Clone()
	var data []byte
	if httpResp.Body != nil {
		defer httpResp.Body.Close()
		rawData, readErr := readBodyWithLimit(httpResp.Body, limit)
		if readErr != nil {
			return nil, readErr
		}
		isGzip := hasSingleGzipEncoding(headers) && len(rawData) > 0
		if isGzip {
			gzReader, gzErr := gzip.NewReader(bytes.NewReader(rawData))
			if gzErr != nil {
				return nil, fmt.Errorf("elasticsearch client: decompress gzip response: %w", gzErr)
			}
			data, err = readBodyWithLimit(gzReader, limit)
			_ = gzReader.Close()
			if err != nil {
				return nil, err
			}
			headers.Del("Content-Encoding")
			headers.Del("Content-Length")
		} else {
			data = rawData
		}
	}
	return &Response{
		StatusCode: httpResp.StatusCode,
		Header:     headers,
		Body:       io.NopCloser(bytes.NewReader(data)),
		raw:        data,
		maxBytes:   limit,
		hasRaw:     true,
	}, nil
}

func hasSingleGzipEncoding(headers http.Header) bool {
	if len(headers) == 0 {
		return false
	}
	vals := headers.Values("Content-Encoding")
	if len(vals) == 0 {
		return false
	}
	var coding string
	for _, raw := range vals {
		for part := range strings.SplitSeq(raw, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				continue
			}
			if coding != "" {
				return false // stacked encodings: do not strip or partially decode
			}
			coding = trimmed
		}
	}
	return strings.EqualFold(coding, "gzip") || strings.EqualFold(coding, "x-gzip")
}

func readBodyWithLimit(r io.Reader, limit int) ([]byte, error) {
	if limit <= 0 || int64(limit) == math.MaxInt64 {
		return nil, fmt.Errorf("elasticsearch client: invalid response body size limit %d", limit)
	}
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, fmt.Errorf("%w (%d bytes)", errResponseTooLarge, limit)
	}
	return data, nil
}

type sanitizedError struct {
	msg   string
	cause error
}

func (e *sanitizedError) Error() string { return e.msg }
func (e *sanitizedError) Unwrap() error { return e.cause }

const (
	maxURLErrorWalkDepth = 64
	maxURLErrorWalkNodes = 256
)

func recordURLErrorURL(ue *url.Error, seen map[string]struct{}, out *[]string) {
	if ue == nil || ue.URL == "" {
		return
	}
	if _, exists := seen[ue.URL]; exists {
		return
	}
	seen[ue.URL] = struct{}{}
	*out = append(*out, ue.URL)
}

func collectURLErrorStrings(err error, depth int, remaining *int, seen map[string]struct{}, out *[]string) {
	if err == nil || depth >= maxURLErrorWalkDepth || *remaining <= 0 {
		return
	}
	*remaining--
	var asNested error
	if ue, ok := any(err).(*url.Error); ok {
		if ue == nil {
			return
		}
		recordURLErrorURL(ue, seen, out)
	}
	if asErr, ok := any(err).(interface{ As(any) bool }); ok {
		var ue *url.Error
		if asErr.As(&ue) && ue != nil {
			recordURLErrorURL(ue, seen, out)
			asNested = ue.Err
		}
	}
	if inner := errors.Unwrap(err); inner != nil {
		collectURLErrorStrings(inner, depth+1, remaining, seen, out)
		return
	}
	if multi, ok := any(err).(interface{ Unwrap() []error }); ok {
		for _, child := range multi.Unwrap() {
			if *remaining <= 0 {
				break
			}
			collectURLErrorStrings(child, depth+1, remaining, seen, out)
		}
		return
	}
	if asNested != nil {
		collectURLErrorStrings(asNested, depth+1, remaining, seen, out)
	}
}

type urlReplacement struct {
	orig  string
	clean string
}

func replaceURLErrorStrings(clean string, err error) string {
	var urls []string
	seen := make(map[string]struct{})
	remaining := maxURLErrorWalkNodes
	collectURLErrorStrings(err, 0, &remaining, seen, &urls)
	if len(urls) == 0 {
		return clean
	}
	items := make([]urlReplacement, 0, len(urls)*2)
	for _, rawURL := range urls {
		cleanURL := dcpConfig.SanitizeURLCredentials(rawURL)
		if cleanURL == rawURL {
			continue
		}
		items = append(items,
			urlReplacement{orig: strconv.Quote(rawURL), clean: strconv.Quote(cleanURL)},
			urlReplacement{orig: rawURL, clean: cleanURL},
		)
	}
	if len(items) == 0 {
		return clean
	}
	// Single-pass longest-first replacement prevents prefix interference and double-expansion.
	slices.SortFunc(items, func(a, b urlReplacement) int {
		return cmp.Compare(len(b.orig), len(a.orig))
	})
	pairs := make([]string, 0, len(items)*2)
	for _, it := range items {
		pairs = append(pairs, it.orig, it.clean)
	}
	return strings.NewReplacer(pairs...).Replace(clean)
}

func sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	orig := err.Error()
	// Replace structured *url.Error URLs before free-text scanning so URLs with spaces
	// or escaped quotes redact their full userinfo/query before partial rewriting.
	clean := replaceURLErrorStrings(orig, err)
	clean = config.SanitizeURLCredentialsInText(clean)
	if clean != orig {
		return &sanitizedError{msg: clean, cause: err}
	}
	return err
}

func validateIndexName(index string) error {
	if index == "" {
		return errors.New("elasticsearch client: index name cannot be empty")
	}
	if index == "." || index == ".." {
		return fmt.Errorf("elasticsearch client: invalid index name %q", index)
	}
	if hasControlChar(index) || strings.ContainsAny(index, `/\?#`) {
		return fmt.Errorf("elasticsearch client: invalid index name %q", index)
	}
	return nil
}

func validateDocID(docID string) error {
	if docID == "." || docID == ".." || hasControlChar(docID) {
		return errors.New("elasticsearch client: invalid document ID")
	}
	return nil
}

// isValidHTTPMethod checks RFC 9110 HTTP token syntax (tchar).
func isValidHTTPMethod(method string) bool {
	if method == "" {
		return false
	}
	for i := range len(method) {
		c := method[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			continue
		}
		switch c {
		case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		default:
			return false
		}
	}
	return true
}

func isValidHeaderValue(v string) bool {
	for i := range len(v) {
		c := v[i]
		if (c < 0x20 && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

func buildRequestURL(baseURL, path, rawQuery string) string {
	if path != "" && !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	if rawQuery == "" {
		return baseURL + path
	}
	fragment := ""
	if hashIdx := strings.IndexByte(path, '#'); hashIdx >= 0 {
		fragment = path[hashIdx:]
		path = path[:hashIdx]
	}
	sep := "?"
	if strings.ContainsRune(path, '?') {
		sep = "&"
	}
	return baseURL + path + sep + rawQuery + fragment
}

func isClientRetryableStatus(status int) bool {
	return status == http.StatusBadGateway ||
		status == http.StatusServiceUnavailable ||
		status == http.StatusGatewayTimeout
}

func closeResponse(r *Response) {
	if r != nil && r.Body != nil {
		_ = r.Body.Close()
	}
}

func acquireBodyBuf() *bytes.Buffer {
	buf, _ := bodyBufPool.Get().(*bytes.Buffer)
	if buf == nil {
		return new(bytes.Buffer)
	}
	buf.Reset()
	return buf
}

func releaseBodyBuf(buf *bytes.Buffer) {
	if buf == nil || buf.Cap() > maxPooledBufferCap {
		return
	}
	buf.Reset()
	bodyBufPool.Put(buf)
}
