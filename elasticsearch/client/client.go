package client

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/url"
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

func formatResponsePreview(r *Response) string {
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
	if len(bodyBytes) > maxErrorBodyPreview {
		return fmt.Sprintf("[%s] %s...(truncated, %d bytes)", r.Status(), string(bodyBytes[:maxErrorBodyPreview]), len(bodyBytes))
	}
	return fmt.Sprintf("[%s] %s", r.Status(), string(bodyBytes))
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
	stopCh              chan struct{}
	discoveryDone       chan struct{}
	discoveryCancel     context.CancelFunc
	defaultAuth         string
	maxRetries          int
	maxResponseBodySize int
	compressRequestBody bool
	disableRetry        bool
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

	// When the selective bulk retry layer is enabled, disable the client's own
	// retry loop so all retry/backoff logic lives in one place.
	if es.Retry != nil && es.Retry.Enabled {
		cfg.DisableRetry = true
	}

	return NewClient(cfg)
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
		if *cfg.MaxResponseBodySize <= 0 {
			return nil, fmt.Errorf("elasticsearch client: maxResponseBodySize must be positive (got %d)", *cfg.MaxResponseBodySize)
		}
		maxRespSize = *cfg.MaxResponseBodySize
	}

	var (
		fastClient *fasthttp.Client
		tracker    *connTracker
	)
	if cfg.Transport == nil {
		tracker = newConnTracker()
		fastClient, err = newFastHTTPClient(cfg, maxRespSize, tracker)
		if err != nil {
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

func newFastHTTPClient(cfg Config, maxRespSize int, tracker *connTracker) (*fasthttp.Client, error) {
	maxAttempts := cfg.MaxIdemponentCallAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	dialTimeout := defaultDialTimeout
	if cfg.DialTimeout != nil {
		if *cfg.DialTimeout <= 0 {
			return nil, fmt.Errorf("elasticsearch client: dialTimeout must be positive (got %v)", *cfg.DialTimeout)
		}
		dialTimeout = *cfg.DialTimeout
	}

	readTimeout := defaultReadTimeout
	if cfg.ReadTimeout != nil {
		if *cfg.ReadTimeout <= 0 {
			return nil, fmt.Errorf("elasticsearch client: readTimeout must be positive (got %v)", *cfg.ReadTimeout)
		}
		readTimeout = *cfg.ReadTimeout
	}

	writeTimeout := defaultWriteTimeout
	if cfg.WriteTimeout != nil {
		if *cfg.WriteTimeout <= 0 {
			return nil, fmt.Errorf("elasticsearch client: writeTimeout must be positive (got %v)", *cfg.WriteTimeout)
		}
		writeTimeout = *cfg.WriteTimeout
	}

	maxConnWait := defaultMaxConnWaitTimeout
	if cfg.MaxConnWaitTimeout != nil {
		if *cfg.MaxConnWaitTimeout <= 0 {
			return nil, fmt.Errorf("elasticsearch client: maxConnWaitTimeout must be positive (got %v)", *cfg.MaxConnWaitTimeout)
		}
		maxConnWait = *cfg.MaxConnWaitTimeout
	}

	fc := &fasthttp.Client{
		MaxConnsPerHost:           fasthttp.DefaultMaxConnsPerHost,
		MaxIdleConnDuration:       fasthttp.DefaultMaxIdleConnDuration,
		MaxIdemponentCallAttempts: maxAttempts,
		ReadTimeout:               readTimeout,
		WriteTimeout:              writeTimeout,
		MaxConnWaitTimeout:        maxConnWait,
		MaxResponseBodySize:       maxRespSize,
		DialDualStack:             true,
		DisablePathNormalizing:    true,
		Dial: func(addr string) (net.Conn, error) {
			conn, err := fasthttp.DialDualStackTimeout(addr, dialTimeout)
			if err != nil {
				return nil, err
			}
			return tracker.track(conn)
		},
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
	if cfg.MaxIdleConnDuration != nil {
		if *cfg.MaxIdleConnDuration <= 0 {
			return nil, fmt.Errorf("elasticsearch client: maxIdleConnDuration must be positive (got %v)", *cfg.MaxIdleConnDuration)
		}
		fc.MaxIdleConnDuration = *cfg.MaxIdleConnDuration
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
	return c.Do(ctx, http.MethodPost, "/_bulk", bulkFilterPathQuery, body, contentTypeNDJSON)
}

// BulkSlices submits pre-encoded NDJSON action slices directly to POST /_bulk using a
// single pre-sized pooled buffer, avoiding per-slice io.Reader overhead and trimming
// unused response metadata via filter_path (compatible with ES 7.x–9.x).
func (c *Client) BulkSlices(ctx context.Context, slices [][]byte) (*Response, error) {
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

	return c.executePayload(ctx, http.MethodPost, "/_bulk", bulkFilterPathQuery, payload, contentTypeNDJSON, compressed, lease)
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
	if c == nil || c.pool == nil {
		return nil, errors.New("elasticsearch client: uninitialized client")
	}
	if !isValidHTTPMethod(method) {
		return nil, fmt.Errorf("elasticsearch client: invalid HTTP method %q", method)
	}
	if !isValidHeaderValue(contentType) {
		return nil, errors.New("elasticsearch client: invalid Content-Type header")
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

	if method == http.MethodGet && len(payload) > 0 {
		method = http.MethodPost
	}
	if len(payload) == 0 && (method == http.MethodGet || method == http.MethodHead) {
		contentType = ""
	}
	return c.executePayload(ctx, method, path, rawQuery, payload, contentType, compressed, lease)
}

func (c *Client) executePayload(
	ctx context.Context,
	method, path, rawQuery string,
	payload []byte,
	contentType string,
	compressed bool,
	lease *payloadLease,
) (*Response, error) {
	maxAttempts := c.maxAttempts()
	poolCount := max(c.pool.count(), 1)
	var lastResp *Response
	var lastErr error
	for attempt := range maxAttempts {
		if err := c.checkCanceled(ctx); err != nil {
			closeResponse(lastResp)
			return nil, err
		}
		target := c.pool.pick()
		resp, err := c.doWithNodeLease(ctx, target, method, path, rawQuery, payload, contentType, compressed, lease)
		if err != nil {
			safeErr := sanitizeError(err)
			if c.checkCanceled(ctx) != nil {
				closeResponse(lastResp)
				return nil, c.checkCanceled(ctx)
			}
			if !errors.Is(err, fasthttp.ErrNoFreeConns) {
				c.pool.markFailure(target)
			}
			logger.Log.Error("elasticsearch error", "error", safeErr)
			closeResponse(lastResp)
			lastResp, lastErr = nil, safeErr
			if attempt+1 < maxAttempts {
				if waitErr := c.waitRetryBackoff(ctx, attempt, poolCount); waitErr != nil {
					return nil, waitErr
				}
			}
			continue
		}
		if isClientRetryableStatus(resp.StatusCode) {
			c.pool.markFailure(target)
			if !c.disableRetry && attempt+1 < maxAttempts {
				closeResponse(lastResp)
				lastResp, lastErr = resp, nil
				if waitErr := c.waitRetryBackoff(ctx, attempt, poolCount); waitErr != nil {
					closeResponse(lastResp)
					return nil, waitErr
				}
				continue
			}
			closeResponse(lastResp)
			return resp, nil
		}
		c.pool.markSuccess(target)
		closeResponse(lastResp)
		return resp, nil
	}
	if lastResp != nil {
		return lastResp, nil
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
	if strings.EqualFold(string(fres.Header.Peek("Content-Encoding")), "gzip") && len(respBody) > 0 {
		uncompressed, gunzipErr := fres.BodyUncompressedWithLimit(limit)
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
		isGzip := headers != nil && strings.EqualFold(headers.Get("Content-Encoding"), "gzip") && len(rawData) > 0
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

func readBodyWithLimit(r io.Reader, limit int) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, fmt.Errorf("elasticsearch client: response body exceeds maximum size of %d bytes", limit)
	}
	return data, nil
}

func sanitizeError(err error) error {
	if err == nil {
		return nil
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr.URL != "" {
		sanitized := dcpConfig.SanitizeURLCredentials(urlErr.URL)
		if sanitized != urlErr.URL {
			cp := *urlErr
			cp.URL = sanitized
			return &cp
		}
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
