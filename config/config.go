package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Trendyol/go-dcp/config"
	"github.com/Trendyol/go-dcp/helpers"
)

const (
	maxBatchSizeLimit     = 1_000_000
	maxBatchByteSizeLimit = 1 << 30 // 1 GiB (matches go-dcp)
	maxConcurrentRequest  = 1024
	redactedSecret        = "*****"
)

func NormalizeClusterKey(clusterKey string) string {
	s := strings.TrimSpace(clusterKey)
	if strings.EqualFold(s, "default") {
		return ""
	}
	return s
}

type Elasticsearch struct {
	BatchByteSizeLimit          any                      `yaml:"batchByteSizeLimit"`
	BatchCommitTickerDuration   *time.Duration           `yaml:"batchCommitTickerDuration"`
	CollectionIndexMapping      map[string]string        `yaml:"collectionIndexMapping"`
	MaxConnsPerHost             *int                     `yaml:"maxConnsPerHost"`
	MaxIdleConnDuration         *time.Duration           `yaml:"maxIdleConnDuration"`
	ReadTimeout                 *time.Duration           `yaml:"readTimeout"`
	WriteTimeout                *time.Duration           `yaml:"writeTimeout"`
	DialTimeout                 *time.Duration           `yaml:"dialTimeout"`
	MaxConnWaitTimeout          *time.Duration           `yaml:"maxConnWaitTimeout"`
	MaxResponseBodySize         *int                     `yaml:"maxResponseBodySize"`
	DiscoverNodesInterval       *time.Duration           `yaml:"discoverNodesInterval"`
	Retry                       *Retry                   `yaml:"retry"`
	TLS                         *TLS                     `yaml:"tls"`
	Clusters                    map[string]Elasticsearch `yaml:"clusters"`
	RejectionLog                RejectionLog             `yaml:"rejectionLog"`
	Username                    string                   `yaml:"username"`
	Password                    string                   `yaml:"password"`
	TypeName                    string                   `yaml:"typeName"`
	Urls                        []string                 `yaml:"urls"`
	BatchSizeLimit              int                      `yaml:"batchSizeLimit"`
	BatchTickerDuration         time.Duration            `yaml:"batchTickerDuration"`
	ConcurrentRequest           int                      `yaml:"concurrentRequest"`
	MaxRetries                  int                      `yaml:"maxRetries"`
	MaxIdemponentCallAttempts   int                      `yaml:"maxIdemponentCallAttempts"`
	CompressionEnabled          bool                     `yaml:"compressionEnabled"`
	DisableDiscoverNodesOnStart bool                     `yaml:"disableDiscoverNodesOnStart"`
}

// Retry configures an optional layer that re-submits only the retryable items
// of a failed bulk request (transient statuses / connection errors) with
// exponential backoff before falling through to OnError / panic. Disabled by
// default. Each cluster may define its own block; named clusters that omit it
// inherit the default cluster's retry settings.
//
// Backoff sleeps run while the batch flush is in flight, so a single flush can
// be delayed by up to MaxInterval*MaxRetries when a cluster is unhealthy; size
// these values with that latency ceiling in mind.
type Retry struct {
	RetryOnStatus   []int         `yaml:"retryOnStatus"`
	MaxRetries      int           `yaml:"maxRetries"`
	InitialInterval time.Duration `yaml:"initialInterval"`
	MaxInterval     time.Duration `yaml:"maxInterval"`
	Enabled         bool          `yaml:"enabled"`
}

type RejectionLog struct {
	Index         string `yaml:"index"`
	TargetCluster string `yaml:"targetCluster"`
	IncludeSource bool   `yaml:"includeSource"`
}

type TLS struct {
	CaCert     []byte `yaml:"-" json:"-"`
	Cert       []byte `yaml:"-" json:"-"`
	Key        []byte `yaml:"-" json:"-"`
	SkipVerify bool   `yaml:"skipVerify" json:"skipVerify"`
}

// String formats TLS configuration without exposing raw certificate or private key bytes.
func (t TLS) String() string {
	return fmt.Sprintf(
		"TLS{skipVerify:%t hasCaCert:%t hasCert:%t hasKey:%t}",
		t.SkipVerify, len(t.CaCert) > 0, len(t.Cert) > 0, len(t.Key) > 0,
	)
}

// LogValue implements slog.LogValuer with raw certificate/key bytes redacted.
func (t TLS) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Bool("skipVerify", t.SkipVerify),
		slog.Bool("hasCaCert", len(t.CaCert) > 0),
		slog.Bool("hasCert", len(t.Cert) > 0),
		slog.Bool("hasKey", len(t.Key) > 0),
	)
}

func (t *TLS) clone() *TLS {
	if t == nil {
		return nil
	}
	return &TLS{
		CaCert:     bytes.Clone(t.CaCert),
		Cert:       bytes.Clone(t.Cert),
		Key:        bytes.Clone(t.Key),
		SkipVerify: t.SkipVerify,
	}
}

func (t *TLS) isZero() bool {
	if t == nil {
		return true
	}
	return !t.SkipVerify && len(t.CaCert) == 0 && len(t.Cert) == 0 && len(t.Key) == 0
}

func (r *Retry) clone() *Retry {
	if r == nil {
		return nil
	}
	cp := *r
	cp.RetryOnStatus = slices.Clone(r.RetryOnStatus)
	return &cp
}

func cloneDurationPtr(p *time.Duration) *time.Duration {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIntPtr(p *int) *int {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// SanitizeURLs returns a copy of urls with embedded credentials/tokens redacted.
func SanitizeURLs(urls []string) []string {
	if len(urls) == 0 {
		return nil
	}
	out := make([]string, len(urls))
	for i, u := range urls {
		out[i] = config.SanitizeURLCredentials(u)
	}
	return out
}

// String formats Elasticsearch config with credentials and TLS key material redacted.
func (es Elasticsearch) String() string {
	pw := ""
	if es.Password != "" {
		pw = redactedSecret
	}
	clusterNames := make([]string, 0, len(es.Clusters))
	for k := range es.Clusters {
		clusterNames = append(clusterNames, k)
	}
	slices.Sort(clusterNames)
	return fmt.Sprintf(
		"Elasticsearch{urls:%v username:%q password:%q batchSizeLimit:%d concurrentRequest:%d clusters:%v}",
		SanitizeURLs(es.Urls), es.Username, pw, es.BatchSizeLimit, es.ConcurrentRequest, clusterNames,
	)
}

// LogValue implements slog.LogValuer with credentials and TLS key material redacted.
func (es Elasticsearch) LogValue() slog.Value {
	pw := ""
	if es.Password != "" {
		pw = redactedSecret
	}
	attrs := []slog.Attr{
		slog.Any("urls", SanitizeURLs(es.Urls)),
		slog.String("username", es.Username),
		slog.String("password", pw),
		slog.Int("batchSizeLimit", es.BatchSizeLimit),
		slog.Duration("batchTickerDuration", es.BatchTickerDuration),
		slog.Int("concurrentRequest", es.ConcurrentRequest),
		slog.Bool("compressionEnabled", es.CompressionEnabled),
	}
	if es.TLS != nil {
		attrs = append(attrs, slog.Any("tls", *es.TLS))
	}
	return slog.GroupValue(attrs...)
}

// Clone returns a deep copy of Elasticsearch so callers and connector internals share no mutable state.
func (es Elasticsearch) Clone() Elasticsearch {
	cp := es
	cp.BatchCommitTickerDuration = cloneDurationPtr(es.BatchCommitTickerDuration)
	cp.MaxConnsPerHost = cloneIntPtr(es.MaxConnsPerHost)
	cp.MaxIdleConnDuration = cloneDurationPtr(es.MaxIdleConnDuration)
	cp.ReadTimeout = cloneDurationPtr(es.ReadTimeout)
	cp.WriteTimeout = cloneDurationPtr(es.WriteTimeout)
	cp.DialTimeout = cloneDurationPtr(es.DialTimeout)
	cp.MaxConnWaitTimeout = cloneDurationPtr(es.MaxConnWaitTimeout)
	cp.MaxResponseBodySize = cloneIntPtr(es.MaxResponseBodySize)
	cp.DiscoverNodesInterval = cloneDurationPtr(es.DiscoverNodesInterval)
	cp.Urls = slices.Clone(es.Urls)
	if es.CollectionIndexMapping != nil {
		cp.CollectionIndexMapping = maps.Clone(es.CollectionIndexMapping)
	}
	cp.Retry = es.Retry.clone()
	cp.TLS = es.TLS.clone()
	if es.Clusters != nil {
		cp.Clusters = make(map[string]Elasticsearch, len(es.Clusters))
		for k, v := range es.Clusters {
			cp.Clusters[k] = v.Clone()
		}
	}
	return cp
}

type Config struct {
	Elasticsearch Elasticsearch `yaml:"elasticsearch" mapstructure:"elasticsearch"`
	Dcp           config.Dcp    `yaml:",inline" mapstructure:",squash"`
}

// String formats Config with Elasticsearch and DCP credentials redacted.
func (c Config) String() string {
	return fmt.Sprintf("Config{elasticsearch:%s dcp:%s}", c.Elasticsearch.String(), c.Dcp.String())
}

// LogValue implements slog.LogValuer with Elasticsearch and DCP credentials redacted.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.Any("elasticsearch", c.Elasticsearch),
		slog.Any("dcp", c.Dcp),
	)
}

// Clone returns a deep copy of Config.
func (c *Config) Clone() *Config {
	if c == nil {
		return nil
	}
	var dcpCopy config.Dcp
	if cloned := c.Dcp.Clone(); cloned != nil {
		dcpCopy = *cloned
	}
	return &Config{
		Elasticsearch: c.Elasticsearch.Clone(),
		Dcp:           dcpCopy,
	}
}

func ApplyElasticsearchDefaults(es *Elasticsearch) {
	if es == nil {
		return
	}
	if es.BatchTickerDuration == 0 {
		es.BatchTickerDuration = time.Second
	}

	if es.BatchSizeLimit == 0 {
		es.BatchSizeLimit = 1000
	}

	if es.BatchByteSizeLimit == nil {
		es.BatchByteSizeLimit = helpers.ResolveUnionIntOrStringValue("10mb")
	}

	if es.BatchCommitTickerDuration == nil {
		duration := 5 * time.Second
		es.BatchCommitTickerDuration = &duration
	}

	if es.ConcurrentRequest == 0 {
		es.ConcurrentRequest = 4
	}

	if es.DiscoverNodesInterval == nil {
		duration := 5 * time.Minute
		es.DiscoverNodesInterval = &duration
	}

	if es.MaxRetries == 0 {
		es.MaxRetries = math.MaxInt
	}

	if es.Retry != nil && es.Retry.Enabled {
		ApplyRetryDefaults(es.Retry)
	}
}

func ApplyRetryDefaults(r *Retry) {
	if r == nil {
		return
	}
	if r.MaxRetries == 0 {
		r.MaxRetries = 3
	}

	if len(r.RetryOnStatus) == 0 {
		r.RetryOnStatus = []int{429, 502, 503, 504}
	}

	if r.InitialInterval == 0 {
		r.InitialInterval = 200 * time.Millisecond
	}

	if r.MaxInterval == 0 {
		r.MaxInterval = 5 * time.Second
	}
}

func (c *Config) NormalizeElasticsearchClusterKeys() error {
	if c == nil || len(c.Elasticsearch.Clusters) == 0 {
		return nil
	}
	out := make(map[string]Elasticsearch, len(c.Elasticsearch.Clusters))
	for name, block := range c.Elasticsearch.Clusters {
		nk := NormalizeClusterKey(name)
		if nk == "" {
			return fmt.Errorf("elasticsearch.clusters: invalid or reserved cluster name %q", name)
		}
		if !utf8.ValidString(nk) {
			return fmt.Errorf("elasticsearch.clusters: cluster name %q must be valid UTF-8", nk)
		}
		if _, dup := out[nk]; dup {
			return fmt.Errorf("elasticsearch.clusters: duplicate cluster key after normalization %q", nk)
		}
		out[nk] = block
	}
	c.Elasticsearch.Clusters = out
	return nil
}

func (c *Config) ApplyDefaults() {
	if c == nil {
		return
	}
	ApplyElasticsearchDefaults(&c.Elasticsearch)

	for name := range c.Elasticsearch.Clusters {
		block := c.Elasticsearch.Clusters[name]
		// Named clusters that omit a retry block inherit a deep copy of the default
		// cluster's resolved retry settings so clusters never share mutable state.
		if block.Retry == nil && c.Elasticsearch.Retry != nil {
			block.Retry = c.Elasticsearch.Retry.clone()
		}
		ApplyElasticsearchDefaults(&block)
		c.Elasticsearch.Clusters[name] = block
	}
}

// ParseBatchByteSizeLimit validates and resolves BatchByteSizeLimit without panicking.
func ParseBatchByteSizeLimit(raw any) (int, error) {
	if raw == nil {
		return 0, nil
	}
	switch raw.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, string:
	default:
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: unsupported type %T", raw)
	}
	v, err := helpers.ParseUnionIntOrStringValue(raw)
	if err != nil {
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: %w", err)
	}
	if v < 0 {
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: must be non-negative (got %d)", v)
	}
	if v > maxBatchByteSizeLimit {
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: %d exceeds maximum %d", v, maxBatchByteSizeLimit)
	}
	return v, nil
}

// Validate checks Elasticsearch configuration for invalid, negative, extreme, or inconsistent values.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config cannot be nil")
	}
	if err := validateElasticsearchBlock("elasticsearch", &c.Elasticsearch, false); err != nil {
		return err
	}
	clusterNames := make([]string, 0, len(c.Elasticsearch.Clusters))
	for name := range c.Elasticsearch.Clusters {
		clusterNames = append(clusterNames, name)
	}
	slices.Sort(clusterNames)
	for _, name := range clusterNames {
		if !utf8.ValidString(name) {
			return fmt.Errorf("elasticsearch.clusters: cluster name %q must be valid UTF-8", name)
		}
		block := c.Elasticsearch.Clusters[name]
		if err := validateElasticsearchBlock("elasticsearch.clusters."+name, &block, true); err != nil {
			return err
		}
	}
	return nil
}

func validateElasticsearchBlock(prefix string, es *Elasticsearch, isNamed bool) error {
	if isNamed && len(es.Clusters) > 0 {
		return fmt.Errorf("%s.clusters: nested clusters are not supported", prefix)
	}
	if err := validateBatchLimits(prefix, es); err != nil {
		return err
	}
	if err := validateClientSettings(prefix, es); err != nil {
		return err
	}
	if err := validateRetryConfig(prefix, es.Retry); err != nil {
		return err
	}
	if err := validateTLSConfig(prefix, es.TLS); err != nil {
		return err
	}
	if err := validateURLs(prefix, es.Urls, !es.TLS.isZero()); err != nil {
		return err
	}
	for col, idx := range es.CollectionIndexMapping {
		if !utf8.ValidString(col) || !utf8.ValidString(idx) {
			return fmt.Errorf("%s.collectionIndexMapping: keys and values must be valid UTF-8", prefix)
		}
	}
	if !utf8.ValidString(es.TypeName) {
		return fmt.Errorf("%s.typeName: must be valid UTF-8", prefix)
	}
	return nil
}

func validateBatchLimits(prefix string, es *Elasticsearch) error {
	if es.BatchSizeLimit < 0 || es.BatchSizeLimit > maxBatchSizeLimit {
		return fmt.Errorf("%s.batchSizeLimit: must be between 0 and %d (got %d)", prefix, maxBatchSizeLimit, es.BatchSizeLimit)
	}
	if _, err := ParseBatchByteSizeLimit(es.BatchByteSizeLimit); err != nil {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	if es.BatchTickerDuration < 0 {
		return fmt.Errorf("%s.batchTickerDuration: must be non-negative (got %v)", prefix, es.BatchTickerDuration)
	}
	if es.BatchCommitTickerDuration != nil && *es.BatchCommitTickerDuration < 0 {
		return fmt.Errorf("%s.batchCommitTickerDuration: must be non-negative (got %v)", prefix, *es.BatchCommitTickerDuration)
	}
	if es.ConcurrentRequest < 0 || es.ConcurrentRequest > maxConcurrentRequest {
		return fmt.Errorf("%s.concurrentRequest: must be between 0 and %d (got %d)", prefix, maxConcurrentRequest, es.ConcurrentRequest)
	}
	return nil
}

func validateClientSettings(prefix string, es *Elasticsearch) error {
	if es.MaxRetries < 0 {
		return fmt.Errorf("%s.maxRetries: must be non-negative (got %d)", prefix, es.MaxRetries)
	}
	if es.MaxIdemponentCallAttempts < 0 {
		return fmt.Errorf("%s.maxIdemponentCallAttempts: must be non-negative (got %d)", prefix, es.MaxIdemponentCallAttempts)
	}
	if es.MaxConnsPerHost != nil && *es.MaxConnsPerHost <= 0 {
		return fmt.Errorf("%s.maxConnsPerHost: must be positive (got %d)", prefix, *es.MaxConnsPerHost)
	}
	if es.MaxIdleConnDuration != nil && *es.MaxIdleConnDuration <= 0 {
		return fmt.Errorf("%s.maxIdleConnDuration: must be positive (got %v)", prefix, *es.MaxIdleConnDuration)
	}
	if es.ReadTimeout != nil && *es.ReadTimeout <= 0 {
		return fmt.Errorf("%s.readTimeout: must be positive (got %v)", prefix, *es.ReadTimeout)
	}
	if es.WriteTimeout != nil && *es.WriteTimeout <= 0 {
		return fmt.Errorf("%s.writeTimeout: must be positive (got %v)", prefix, *es.WriteTimeout)
	}
	if es.DialTimeout != nil && *es.DialTimeout <= 0 {
		return fmt.Errorf("%s.dialTimeout: must be positive (got %v)", prefix, *es.DialTimeout)
	}
	if es.MaxConnWaitTimeout != nil && *es.MaxConnWaitTimeout <= 0 {
		return fmt.Errorf("%s.maxConnWaitTimeout: must be positive (got %v)", prefix, *es.MaxConnWaitTimeout)
	}
	if es.MaxResponseBodySize != nil && *es.MaxResponseBodySize <= 0 {
		return fmt.Errorf("%s.maxResponseBodySize: must be positive (got %d)", prefix, *es.MaxResponseBodySize)
	}
	if es.DiscoverNodesInterval != nil && *es.DiscoverNodesInterval < 0 {
		return fmt.Errorf("%s.discoverNodesInterval: must be non-negative (got %v)", prefix, *es.DiscoverNodesInterval)
	}
	return nil
}

func validateRetryConfig(prefix string, r *Retry) error {
	if r == nil {
		return nil
	}
	if r.MaxRetries < 0 {
		return fmt.Errorf("%s.retry.maxRetries: must be non-negative (got %d)", prefix, r.MaxRetries)
	}
	if r.InitialInterval < 0 {
		return fmt.Errorf("%s.retry.initialInterval: must be non-negative (got %v)", prefix, r.InitialInterval)
	}
	if r.MaxInterval < 0 {
		return fmt.Errorf("%s.retry.maxInterval: must be non-negative (got %v)", prefix, r.MaxInterval)
	}
	if r.MaxInterval == math.MaxInt64 {
		return fmt.Errorf("%s.retry.maxInterval: must be less than math.MaxInt64", prefix)
	}
	if r.InitialInterval > 0 && r.MaxInterval > 0 && r.InitialInterval > r.MaxInterval {
		return fmt.Errorf(
			"%s.retry.initialInterval (%v) must not exceed maxInterval (%v)",
			prefix, r.InitialInterval, r.MaxInterval,
		)
	}
	for _, status := range r.RetryOnStatus {
		if status < 400 || status > 599 {
			return fmt.Errorf("%s.retry.retryOnStatus: invalid HTTP error status %d (expected 400..599)", prefix, status)
		}
	}
	return nil
}

func validateTLSConfig(prefix string, t *TLS) error {
	if t == nil {
		return nil
	}
	if (len(t.Cert) > 0) != (len(t.Key) > 0) {
		return fmt.Errorf("%s.tls: cert and key must both be provided for mTLS", prefix)
	}
	return nil
}

func validateURLs(prefix string, urls []string, hasTLS bool) error {
	if len(urls) == 0 {
		return fmt.Errorf("%s.urls: at least one address is required", prefix)
	}
	for _, raw := range urls {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return fmt.Errorf("%s.urls: empty address", prefix)
		}
		u, err := url.Parse(trimmed)
		if err != nil {
			var urlErr *url.Error
			if errors.As(err, &urlErr) {
				return fmt.Errorf(
					"%s.urls: invalid address %q: %w",
					prefix, config.SanitizeURLCredentials(trimmed), urlErr.Err,
				)
			}
			return fmt.Errorf("%s.urls: invalid address %q", prefix, config.SanitizeURLCredentials(trimmed))
		}
		if u.Scheme != "http" && u.Scheme != "https" {
			return fmt.Errorf("%s.urls: unsupported URL scheme %q", prefix, u.Scheme)
		}
		if hasTLS && u.Scheme != "https" {
			return fmt.Errorf("%s.urls: TLS config requires https scheme (got %q)", prefix, config.SanitizeURLCredentials(trimmed))
		}
		host := u.Hostname()
		if host == "" || strings.ContainsAny(u.Host, ", \t\r\n") {
			return fmt.Errorf("%s.urls: invalid host in %q", prefix, config.SanitizeURLCredentials(trimmed))
		}
		if strings.HasSuffix(u.Host, ":") {
			return fmt.Errorf("%s.urls: empty port in %q", prefix, config.SanitizeURLCredentials(trimmed))
		}
		if portStr := u.Port(); portStr != "" {
			port, pErr := strconv.Atoi(portStr)
			if pErr != nil || port < 1 || port > 65535 {
				return fmt.Errorf("%s.urls: invalid port in %q", prefix, config.SanitizeURLCredentials(trimmed))
			}
		}
		if strings.Contains(u.Path, "@") {
			return fmt.Errorf("%s.urls: unexpected '@' in path of %q", prefix, config.SanitizeURLCredentials(trimmed))
		}
	}
	return nil
}
