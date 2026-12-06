package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"

	jsoniter "github.com/json-iterator/go"
)

func TestTLS_JSONRedactionAndStringLogValue(t *testing.T) {
	tlsCfg := &TLS{
		CaCert:     []byte("SECRET-CA-PEM"),
		Cert:       []byte("SECRET-CERT-PEM"),
		Key:        []byte("SECRET-PRIVATE-KEY-PEM"),
		SkipVerify: true,
	}
	cfg := Config{
		Elasticsearch: Elasticsearch{
			Urls:     []string{"https://admin:urlsecret@es.internal:9200?token=toksecret"},
			Username: "elastic",
			Password: "bodypassword",
			TLS:      tlsCfg,
		},
	}

	stdBytes, err := json.Marshal(tlsCfg)
	if err != nil {
		t.Fatal(err)
	}
	jiBytes, err := jsoniter.Marshal(tlsCfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, out := range []string{string(stdBytes), string(jiBytes), tlsCfg.String(), cfg.String()} {
		for _, secret := range []string{"SECRET-CA-PEM", "SECRET-CERT-PEM", "SECRET-PRIVATE-KEY-PEM", "urlsecret", "toksecret", "bodypassword"} {
			if strings.Contains(out, secret) {
				t.Fatalf("leaked secret %q in %s", secret, out)
			}
		}
	}

	var logBuf bytes.Buffer
	l := slog.New(slog.NewJSONHandler(&logBuf, nil))
	l.Info("cfg", "config", cfg)
	logged := logBuf.String()
	for _, secret := range []string{"SECRET-PRIVATE-KEY-PEM", "urlsecret", "toksecret", "bodypassword"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("leaked secret %q in slog output: %s", secret, logged)
		}
	}
}

func TestConfig_CloneAndRetrySliceIsolation(t *testing.T) {
	tick := 2 * time.Second
	mc := 16
	orig := &Config{
		Elasticsearch: Elasticsearch{
			Urls:                      []string{"https://es1:9200"},
			CollectionIndexMapping:    map[string]string{"_default": "idx"},
			BatchCommitTickerDuration: &tick,
			MaxConnsPerHost:           &mc,
			Retry:                     &Retry{Enabled: true, RetryOnStatus: []int{429, 503}},
			TLS:                       &TLS{Key: []byte("k1"), Cert: []byte("c1")},
			Clusters: map[string]Elasticsearch{
				"analytics": {Urls: []string{"https://es2:9200"}},
			},
		},
	}

	cloned := orig.Clone()
	cloned.ApplyDefaults()
	cloned.Elasticsearch.Urls[0] = "https://mutated:9200"
	cloned.Elasticsearch.CollectionIndexMapping["_default"] = "mutated"
	*cloned.Elasticsearch.BatchCommitTickerDuration = 99 * time.Second
	*cloned.Elasticsearch.MaxConnsPerHost = 999
	cloned.Elasticsearch.Retry.RetryOnStatus[0] = 502
	cloned.Elasticsearch.TLS.Key[0] = 'X'

	if orig.Elasticsearch.Urls[0] != "https://es1:9200" ||
		orig.Elasticsearch.CollectionIndexMapping["_default"] != "idx" ||
		*orig.Elasticsearch.BatchCommitTickerDuration != 2*time.Second ||
		*orig.Elasticsearch.MaxConnsPerHost != 16 ||
		orig.Elasticsearch.Retry.RetryOnStatus[0] != 429 ||
		orig.Elasticsearch.TLS.Key[0] != 'k' {
		t.Fatal("mutating cloned config affected original")
	}
	if cloned.Elasticsearch.Clusters["analytics"].Retry.RetryOnStatus[0] != 429 {
		t.Fatal("named cluster inherited RetryOnStatus aliased default cluster slice")
	}

	// Nil receiver guards.
	var nilCfg *Config
	if nilCfg.Clone() != nil {
		t.Fatal("expected nil clone")
	}
	nilCfg.ApplyDefaults()
	ApplyElasticsearchDefaults(nil)
	ApplyRetryDefaults(nil)
	if err := nilCfg.NormalizeElasticsearchClusterKeys(); err != nil {
		t.Fatalf("unexpected error on nil normalize: %v", err)
	}
	if err := nilCfg.Validate(); err == nil {
		t.Fatal("expected error on nil Validate")
	}
}

func TestConfig_ValidateRejectsInvalidInputsAndRedactsURLs(t *testing.T) {
	negDur := -time.Second
	zeroInt := 0
	base := func() *Config {
		c := &Config{Elasticsearch: Elasticsearch{Urls: []string{"http://localhost:9200"}}}
		c.ApplyDefaults()
		return c
	}

	badCases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"empty_urls", func(c *Config) { c.Elasticsearch.Urls = nil }},
		{"bad_scheme", func(c *Config) { c.Elasticsearch.Urls = []string{"ftp://es:9200"} }},
		{"http_with_tls", func(c *Config) { c.Elasticsearch.TLS = &TLS{SkipVerify: true} }},
		{"missing_host", func(c *Config) { c.Elasticsearch.Urls = []string{"http://:9200"} }},
		{"empty_port", func(c *Config) { c.Elasticsearch.Urls = []string{"http://es:"} }},
		{"bad_port", func(c *Config) { c.Elasticsearch.Urls = []string{"http://es:99999"} }},
		{"comma_host", func(c *Config) { c.Elasticsearch.Urls = []string{"http://es1:9200,es2:9200"} }},
		{"at_in_path", func(c *Config) { c.Elasticsearch.Urls = []string{"https://admin:1234/secret@es:9200"} }},
		{"neg_batch_size", func(c *Config) { c.Elasticsearch.BatchSizeLimit = -1 }},
		{"huge_batch_size", func(c *Config) { c.Elasticsearch.BatchSizeLimit = math.MaxInt }},
		{"bool_byte_limit", func(c *Config) { c.Elasticsearch.BatchByteSizeLimit = true }},
		{"nan_byte_limit", func(c *Config) { c.Elasticsearch.BatchByteSizeLimit = math.NaN() }},
		{"huge_byte_limit", func(c *Config) { c.Elasticsearch.BatchByteSizeLimit = "2gb" }},
		{"neg_ticker", func(c *Config) { c.Elasticsearch.BatchTickerDuration = -time.Second }},
		{"neg_commit_ticker", func(c *Config) { c.Elasticsearch.BatchCommitTickerDuration = &negDur }},
		{"neg_concurrent", func(c *Config) { c.Elasticsearch.ConcurrentRequest = -1 }},
		{"huge_concurrent", func(c *Config) { c.Elasticsearch.ConcurrentRequest = math.MaxInt }},
		{"neg_max_retries", func(c *Config) { c.Elasticsearch.MaxRetries = -1 }},
		{"zero_max_conns", func(c *Config) { c.Elasticsearch.MaxConnsPerHost = &zeroInt }},
		{"neg_read_timeout", func(c *Config) { c.Elasticsearch.ReadTimeout = &negDur }},
		{"zero_resp_size", func(c *Config) { c.Elasticsearch.MaxResponseBodySize = &zeroInt }},
		{"neg_discover_interval", func(c *Config) { c.Elasticsearch.DiscoverNodesInterval = &negDur }},
		{"retry_neg_max", func(c *Config) { c.Elasticsearch.Retry = &Retry{Enabled: true, MaxRetries: -1} }},
		{"retry_inverted_interval", func(c *Config) {
			c.Elasticsearch.Retry = &Retry{Enabled: true, InitialInterval: 5 * time.Second, MaxInterval: time.Second}
		}},
		{"retry_maxint64", func(c *Config) {
			c.Elasticsearch.Retry = &Retry{Enabled: true, MaxInterval: math.MaxInt64}
		}},
		{"retry_bad_status", func(c *Config) {
			c.Elasticsearch.Retry = &Retry{Enabled: true, RetryOnStatus: []int{200}}
		}},
		{"partial_tls_cert", func(c *Config) {
			c.Elasticsearch.Urls = []string{"https://es:9200"}
			c.Elasticsearch.TLS = &TLS{Cert: []byte("only-cert")}
		}},
		{"nested_clusters", func(c *Config) {
			c.Elasticsearch.Clusters = map[string]Elasticsearch{
				"eu": {
					Urls:     []string{"http://eu:9200"},
					Clusters: map[string]Elasticsearch{"inner": {Urls: []string{"http://inner:9200"}}},
				},
			}
		}},
		{"invalid_utf8_mapping", func(c *Config) {
			c.Elasticsearch.CollectionIndexMapping = map[string]string{"_default": string([]byte{0xff})}
		}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			c := base()
			tc.mutate(c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected Validate() error for %s", tc.name)
			}
		})
	}

	// Unparseable URL error must not leak embedded password.
	c := base()
	c.Elasticsearch.Urls = []string{"https://admin:supersecretpw@es.local:badport"}
	err := c.Validate()
	if err == nil {
		t.Fatal("expected invalid URL error")
	}
	if strings.Contains(err.Error(), "supersecretpw") {
		t.Fatalf("Validate leaked raw password in error: %v", err)
	}
}
