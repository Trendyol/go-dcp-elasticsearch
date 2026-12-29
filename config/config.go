package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net/netip"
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
	schemeHTTP            = "http"
	schemeHTTPS           = "https"
	defaultDcpPriority    = config.DcpPriorityHigh
	checkpointTypeManual  = "manual"
)

// NormalizeCheckpointType validates and normalizes checkpoint.type to "auto" or "manual".
// Empty or whitespace-only values default to "auto".
func NormalizeCheckpointType(cpType string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(cpType)) {
	case "", config.CheckpointTypeAuto:
		return config.CheckpointTypeAuto, nil
	case checkpointTypeManual:
		return checkpointTypeManual, nil
	default:
		return "", fmt.Errorf("checkpoint.type: invalid value %q (expected \"auto\" or \"manual\")", cpType)
	}
}

func NormalizeClusterKey(clusterKey string) string {
	s := strings.TrimSpace(clusterKey)
	if strings.EqualFold(s, "default") {
		return ""
	}
	return s
}

type VersionConflictPolicy string

const (
	VersionConflictPolicyStrict         VersionConflictPolicy = "strict"
	VersionConflictPolicyIgnoreExternal VersionConflictPolicy = "ignore_external"
)

type Elasticsearch struct {
	BatchByteSizeLimit     any                      `yaml:"batchByteSizeLimit"`
	CollectionIndexMapping map[string]string        `yaml:"collectionIndexMapping"`
	MaxConnsPerHost        *int                     `yaml:"maxConnsPerHost"`
	MaxIdleConnDuration    *time.Duration           `yaml:"maxIdleConnDuration"`
	ReadTimeout            *time.Duration           `yaml:"readTimeout"`
	WriteTimeout           *time.Duration           `yaml:"writeTimeout"`
	DialTimeout            *time.Duration           `yaml:"dialTimeout"`
	MaxConnWaitTimeout     *time.Duration           `yaml:"maxConnWaitTimeout"`
	MaxResponseBodySize    *int                     `yaml:"maxResponseBodySize"`
	DiscoverNodesInterval  *time.Duration           `yaml:"discoverNodesInterval"`
	VersionConflictPolicy  *VersionConflictPolicy   `yaml:"versionConflictPolicy"`
	Retry                  *Retry                   `yaml:"retry"`
	TLS                    *TLS                     `yaml:"tls"`
	Clusters               map[string]Elasticsearch `yaml:"clusters"`
	RejectionLog           RejectionLog             `yaml:"rejectionLog"`
	Username               string                   `yaml:"username"`
	// Non-empty Password is redacted to "*****" in Elasticsearch.MarshalJSON, String, and LogValue.
	Password                    string        `yaml:"password"`
	TypeName                    string        `yaml:"typeName"`
	Urls                        []string      `yaml:"urls"`
	BatchSizeLimit              int           `yaml:"batchSizeLimit"`
	BatchTickerDuration         time.Duration `yaml:"batchTickerDuration"`
	ConcurrentRequest           int           `yaml:"concurrentRequest"`
	MaxRetries                  int           `yaml:"maxRetries"`
	MaxIdemponentCallAttempts   int           `yaml:"maxIdemponentCallAttempts"`
	CompressionEnabled          bool          `yaml:"compressionEnabled"`
	DisableDiscoverNodesOnStart bool          `yaml:"disableDiscoverNodesOnStart"`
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

func cloneVersionConflictPolicyPtr(p *VersionConflictPolicy) *VersionConflictPolicy {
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

func isURLSchemeByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '+' || c == '-' || c == '.'
}

func findURLSchemeStart(text string, minStart, sep int) (int, bool) {
	const nsServer = "ns_server"
	if sep-minStart >= len(nsServer) && strings.EqualFold(text[sep-len(nsServer):sep], nsServer) {
		cand := sep - len(nsServer)
		if cand == minStart || (!isURLSchemeByte(text[cand-1]) && text[cand-1] != '_') {
			return cand, true
		}
	}
	start := sep
	for start > minStart && isURLSchemeByte(text[start-1]) {
		start--
	}
	for start < sep && !isASCIIAlpha(text[start]) {
		start++
	}
	return start, start < sep
}

func isASCIIAlpha(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func isHardURLStopByte(c byte) bool {
	if c <= 0x20 || c == 0x7f {
		return true
	}
	switch c {
	case '"', '`', '<', '>', '|', '}':
		return true
	default:
		return false
	}
}

func isSoftURLStopByte(c byte) bool {
	switch c {
	case ',', '\'', ')':
		return true
	default:
		return false
	}
}

// findLastAuthorityAt returns the index of the last '@' starting at or after from
// before any hard URL boundary or another "://" scheme separator, or -1 if none.
// Allowing RFC 3986 userinfo sub-delims (comma, single quote, and closing paren)
// inside passwords while scanning at most once per URL token keeps
// SanitizeURLCredentialsInText O(N).
func findLastAuthorityAt(text string, from int) int {
	lastAt := -1
	for i := from; i < len(text); i++ {
		c := text[i]
		if isHardURLStopByte(c) {
			break
		}
		if c == ':' && i+2 < len(text) && text[i+1] == '/' && text[i+2] == '/' {
			break
		}
		if c == '@' {
			lastAt = i
		}
	}
	return lastAt
}

func trimURLTokenEnd(text string, minEnd, end int) int {
	tokenEnd := end
	// Preserve an unescaped trailing backslash before '"' in %q-formatted Go error strings.
	if tokenEnd > minEnd && end < len(text) && text[end] == '"' {
		backslashes := 0
		for i := tokenEnd - 1; i >= minEnd && text[i] == '\\'; i-- {
			backslashes++
		}
		if backslashes%2 == 1 {
			tokenEnd--
		}
	}
	for tokenEnd > minEnd {
		last := text[tokenEnd-1]
		if last != ':' && last != '.' && last != ';' {
			break
		}
		tokenEnd--
	}
	return tokenEnd
}

func findURLTokenBounds(text string, minStart, sep int) (start, tokenEnd, end int, ok bool) {
	start, ok = findURLSchemeStart(text, minStart, sep)
	if !ok {
		return 0, 0, 0, false
	}
	end = sep + 3
	bracketDepth := 0
	lastAt := -2
	for end < len(text) {
		c := text[end]
		if isHardURLStopByte(c) {
			break
		}
		if c == ':' && end+2 < len(text) && text[end+1] == '/' && text[end+2] == '/' {
			// Reset cached authority lookahead after crossing an embedded scheme separator
			// so userinfo sub-delims in nested URLs stay attached while keeping O(N) scan.
			lastAt = -2
			end += 3
			continue
		}
		if isSoftURLStopByte(c) {
			if lastAt == -2 {
				lastAt = findLastAuthorityAt(text, end+1)
			}
			if end >= lastAt {
				break
			}
		}
		if c == '[' {
			bracketDepth++
		} else if c == ']' {
			if bracketDepth == 0 {
				break
			}
			bracketDepth--
		}
		end++
	}
	return start, trimURLTokenEnd(text, sep+3, end), end, true
}

// SanitizeURLCredentialsInText scans free-form text (such as error messages or logs)
// and redacts credentials and sensitive query/fragment tokens only inside embedded
// scheme://... URL tokens, preserving normal prose (including '@' in field names or emails).
func SanitizeURLCredentialsInText(text string) string {
	if !strings.Contains(text, "://") {
		return text
	}
	var sb strings.Builder
	pos := 0
	for pos < len(text) {
		rel := strings.Index(text[pos:], "://")
		if rel < 0 {
			break
		}
		sep := pos + rel
		start, tokenEnd, end, ok := findURLTokenBounds(text, pos, sep)
		if !ok {
			if sb.Len() > 0 {
				sb.WriteString(text[pos : sep+3])
			}
			pos = sep + 3
			continue
		}
		token := text[start:tokenEnd]
		sanitized := config.SanitizeURLCredentials(token)
		if sanitized != token {
			if sb.Len() == 0 {
				sb.Grow(len(text))
				sb.WriteString(text[:start])
			} else {
				sb.WriteString(text[pos:start])
			}
			sb.WriteString(sanitized)
			sb.WriteString(text[tokenEnd:end])
		} else if sb.Len() > 0 {
			sb.WriteString(text[pos:end])
		}
		pos = end
	}
	if sb.Len() == 0 {
		return text
	}
	sb.WriteString(text[pos:])
	return sb.String()
}

// HasControlChar reports whether s contains ASCII control characters (0x00..0x1F or 0x7F).
func HasControlChar(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func redactSensitiveStringMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return m
	}
	out := maps.Clone(m)
	for k, v := range out {
		switch {
		case config.IsSensitiveKey(k) && v != "":
			out[k] = redactedSecret
		case strings.EqualFold(k, "hosts") && v != "":
			out[k] = config.SanitizeHostListString(v)
		case strings.Contains(v, "://"):
			out[k] = SanitizeURLCredentialsInText(v)
		}
	}
	return out
}

// MarshalJSON serializes Elasticsearch with non-empty Password and embedded URL
// credentials redacted (TLS key material is already tagged json:"-").
func (es Elasticsearch) MarshalJSON() ([]byte, error) {
	type elasticsearchJSON Elasticsearch
	cp := es
	if cp.Password != "" {
		cp.Password = redactedSecret
	}
	if len(cp.Urls) > 0 {
		cp.Urls = SanitizeURLs(cp.Urls)
	}
	return json.Marshal(elasticsearchJSON(cp))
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
	cp.MaxConnsPerHost = cloneIntPtr(es.MaxConnsPerHost)
	cp.MaxIdleConnDuration = cloneDurationPtr(es.MaxIdleConnDuration)
	cp.ReadTimeout = cloneDurationPtr(es.ReadTimeout)
	cp.WriteTimeout = cloneDurationPtr(es.WriteTimeout)
	cp.DialTimeout = cloneDurationPtr(es.DialTimeout)
	cp.MaxConnWaitTimeout = cloneDurationPtr(es.MaxConnWaitTimeout)
	cp.MaxResponseBodySize = cloneIntPtr(es.MaxResponseBodySize)
	cp.DiscoverNodesInterval = cloneDurationPtr(es.DiscoverNodesInterval)
	cp.VersionConflictPolicy = cloneVersionConflictPolicyPtr(es.VersionConflictPolicy)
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

// MarshalJSON serializes Config with Elasticsearch and DCP credentials redacted.
func (c Config) MarshalJSON() ([]byte, error) {
	type configJSON Config
	var dcpCopy config.Dcp
	if cloned := c.Dcp.Clone(); cloned != nil {
		dcpCopy = *cloned
	}
	if dcpCopy.Password != "" {
		dcpCopy.Password = redactedSecret
	}
	if dcpCopy.API.AuthToken != "" {
		dcpCopy.API.AuthToken = redactedSecret
	}
	if len(dcpCopy.Hosts) > 0 {
		dcpCopy.Hosts = SanitizeURLs(dcpCopy.Hosts)
	}
	dcpCopy.Metadata.Config = redactSensitiveStringMap(dcpCopy.Metadata.Config)
	dcpCopy.Dcp.Group.Membership.Config = redactSensitiveStringMap(dcpCopy.Dcp.Group.Membership.Config)
	dcpCopy.LeaderElection.Config = redactSensitiveStringMap(dcpCopy.LeaderElection.Config)
	return json.Marshal(configJSON{
		Elasticsearch: c.Elasticsearch,
		Dcp:           dcpCopy,
	})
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

	if es.VersionConflictPolicy == nil {
		policy := VersionConflictPolicyStrict
		es.VersionConflictPolicy = &policy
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
		if block.VersionConflictPolicy == nil && c.Elasticsearch.VersionConflictPolicy != nil {
			block.VersionConflictPolicy = cloneVersionConflictPolicyPtr(c.Elasticsearch.VersionConflictPolicy)
		}
		ApplyElasticsearchDefaults(&block)
		c.Elasticsearch.Clusters[name] = block
	}

	if strings.TrimSpace(c.Dcp.Dcp.Config.Priority) == "" {
		c.Dcp.Dcp.Config.Priority = defaultDcpPriority
	}
}

// ParseBatchByteSizeLimit validates and resolves BatchByteSizeLimit without panicking.
func ParseBatchByteSizeLimit(raw any) (int, error) {
	if raw == nil {
		return 0, nil
	}
	switch n := raw.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, string:
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) || math.Trunc(f) != f {
			return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: must be a whole number of bytes (got %v)", n)
		}
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) || math.Trunc(n) != n {
			return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: must be a whole number of bytes (got %v)", n)
		}
	default:
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: unsupported type %T", raw)
	}
	v, err := helpers.ParseUnionIntOrStringValue(raw)
	if err != nil {
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: %w", err)
	}
	if v <= 0 {
		return 0, fmt.Errorf("elasticsearch.batchByteSizeLimit: must be positive (got %d)", v)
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
	seenNormalized := make(map[string]struct{}, len(clusterNames))
	for _, name := range clusterNames {
		if !utf8.ValidString(name) {
			return fmt.Errorf("elasticsearch.clusters: cluster name %q must be valid UTF-8", name)
		}
		nk := NormalizeClusterKey(name)
		if nk == "" {
			return fmt.Errorf("elasticsearch.clusters: invalid or reserved cluster name %q", name)
		}
		if _, dup := seenNormalized[nk]; dup {
			return fmt.Errorf("elasticsearch.clusters: duplicate cluster key after normalization %q", nk)
		}
		seenNormalized[nk] = struct{}{}
		block := c.Elasticsearch.Clusters[name]
		if err := validateElasticsearchBlock("elasticsearch.clusters."+nk, &block, true); err != nil {
			return err
		}
	}
	if _, err := NormalizeCheckpointType(c.Dcp.Checkpoint.Type); err != nil {
		return err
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
	if err := validateVersionConflictPolicy(prefix, es.VersionConflictPolicy); err != nil {
		return err
	}
	if err := validateTLSConfig(prefix, es.TLS); err != nil {
		return err
	}
	if err := validateURLs(prefix, es.Urls, !es.TLS.isZero()); err != nil {
		return err
	}
	if err := validateRejectionLog(prefix, es.RejectionLog); err != nil {
		return err
	}
	for col, idx := range es.CollectionIndexMapping {
		if !utf8.ValidString(col) || !utf8.ValidString(idx) {
			return fmt.Errorf("%s.collectionIndexMapping: keys and values must be valid UTF-8", prefix)
		}
		if col == "" || idx == "" {
			return fmt.Errorf("%s.collectionIndexMapping: keys and values must be non-empty", prefix)
		}
		if HasControlChar(idx) {
			return fmt.Errorf("%s.collectionIndexMapping: index name for %q contains control character", prefix, col)
		}
	}
	if !utf8.ValidString(es.TypeName) {
		return fmt.Errorf("%s.typeName: must be valid UTF-8", prefix)
	}
	return nil
}

func validateRejectionLog(prefix string, rl RejectionLog) error {
	if rl.Index == "" {
		return nil
	}
	if !utf8.ValidString(rl.Index) {
		return fmt.Errorf("%s.rejectionLog.index: must be valid UTF-8", prefix)
	}
	if HasControlChar(rl.Index) {
		return fmt.Errorf("%s.rejectionLog.index: contains control character", prefix)
	}
	trimmed := strings.TrimSpace(rl.Index)
	if trimmed == "" {
		return nil
	}
	if trimmed == "." || trimmed == ".." || strings.ContainsAny(trimmed, `/\?#`) {
		return fmt.Errorf("%s.rejectionLog.index: invalid index name %q", prefix, trimmed)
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
	if es.ConcurrentRequest < 0 || es.ConcurrentRequest > maxConcurrentRequest {
		return fmt.Errorf("%s.concurrentRequest: must be between 0 and %d (got %d)", prefix, maxConcurrentRequest, es.ConcurrentRequest)
	}
	return nil
}

func validatePositiveDurationPtr(prefix, field string, d *time.Duration) error {
	if d != nil && *d <= 0 {
		return fmt.Errorf("%s.%s: must be positive (got %v)", prefix, field, *d)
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
	for _, item := range []struct {
		name string
		val  *time.Duration
	}{
		{"maxIdleConnDuration", es.MaxIdleConnDuration},
		{"readTimeout", es.ReadTimeout},
		{"writeTimeout", es.WriteTimeout},
		{"dialTimeout", es.DialTimeout},
		{"maxConnWaitTimeout", es.MaxConnWaitTimeout},
	} {
		if err := validatePositiveDurationPtr(prefix, item.name, item.val); err != nil {
			return err
		}
	}
	if es.MaxResponseBodySize != nil && (*es.MaxResponseBodySize <= 0 || *es.MaxResponseBodySize == math.MaxInt) {
		return fmt.Errorf(
			"%s.maxResponseBodySize: must be between 1 and math.MaxInt-1 (got %d)",
			prefix, *es.MaxResponseBodySize,
		)
	}
	if es.DiscoverNodesInterval != nil && (*es.DiscoverNodesInterval < 0 || *es.DiscoverNodesInterval == math.MaxInt64) {
		return fmt.Errorf(
			"%s.discoverNodesInterval: must be non-negative and less than math.MaxInt64 (got %v)",
			prefix, *es.DiscoverNodesInterval,
		)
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

func validateVersionConflictPolicy(prefix string, policy *VersionConflictPolicy) error {
	if policy == nil {
		return nil
	}
	switch *policy {
	case VersionConflictPolicyStrict, VersionConflictPolicyIgnoreExternal:
		return nil
	default:
		return fmt.Errorf(
			"%s.versionConflictPolicy: invalid value %q (expected %q or %q)",
			prefix, *policy, VersionConflictPolicyStrict, VersionConflictPolicyIgnoreExternal,
		)
	}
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

func validateSingleSeedURL(prefix, raw string, hasTLS bool) (string, error) {
	if HasControlChar(raw) {
		return "", fmt.Errorf("%s.urls: invalid address %q: contains control character", prefix, config.SanitizeURLCredentials(raw))
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%s.urls: empty address", prefix)
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		// Omit raw url.Error.Err so unencoded '/', '?', '#', or '%' inside a password
		// cannot leak via stdlib "invalid port \":secret\" after host" or EscapeError.
		return "", fmt.Errorf("%s.urls: invalid address %q", prefix, config.SanitizeURLCredentials(trimmed))
	}
	sanitized := config.SanitizeURLCredentials(trimmed)
	scheme := strings.ToLower(u.Scheme)
	if scheme != schemeHTTP && scheme != schemeHTTPS {
		return "", fmt.Errorf("%s.urls: unsupported URL scheme %q", prefix, u.Scheme)
	}
	if hasTLS && scheme != schemeHTTPS {
		return "", fmt.Errorf("%s.urls: TLS config requires https scheme (got %q)", prefix, sanitized)
	}
	if err := validateSeedURLHostPort(prefix, u, sanitized); err != nil {
		return "", err
	}
	if strings.Contains(u.Path, "@") {
		return "", fmt.Errorf("%s.urls: unexpected '@' in path of %q", prefix, sanitized)
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.ContainsRune(trimmed, '#') {
		return "", fmt.Errorf("%s.urls: query strings and fragments are not supported in seed URL %q", prefix, sanitized)
	}
	return scheme, nil
}

func validateSeedURLHostPort(prefix string, u *url.URL, sanitized string) error {
	host := u.Hostname()
	if host == "" || strings.ContainsAny(u.Host, ", \t\r\n") {
		return fmt.Errorf("%s.urls: invalid host in %q", prefix, sanitized)
	}
	if ipPart, zone, hasZone := strings.Cut(host, "%"); hasZone {
		addr, pErr := netip.ParseAddr(ipPart)
		if pErr != nil || !addr.Is6() || zone == "" || strings.ContainsRune(zone, '%') {
			return fmt.Errorf("%s.urls: invalid IPv6 zone host in %q", prefix, sanitized)
		}
	}
	if strings.HasSuffix(u.Host, ":") {
		return fmt.Errorf("%s.urls: empty port in %q", prefix, sanitized)
	}
	if portStr := u.Port(); portStr != "" {
		port, pErr := strconv.Atoi(portStr)
		if pErr != nil || strings.HasPrefix(portStr, "+") || port < 1 || port > 65535 {
			return fmt.Errorf("%s.urls: invalid port in %q", prefix, sanitized)
		}
	}
	return nil
}

func validateURLs(prefix string, urls []string, hasTLS bool) error {
	if len(urls) == 0 {
		return fmt.Errorf("%s.urls: at least one address is required", prefix)
	}
	var hasHTTP, hasHTTPS bool
	for _, raw := range urls {
		scheme, err := validateSingleSeedURL(prefix, raw, hasTLS)
		if err != nil {
			return err
		}
		if scheme == schemeHTTPS {
			hasHTTPS = true
		} else {
			hasHTTP = true
		}
		if hasHTTP && hasHTTPS {
			return fmt.Errorf("%s.urls: mixed http and https seed URLs are not allowed", prefix)
		}
	}
	return nil
}
