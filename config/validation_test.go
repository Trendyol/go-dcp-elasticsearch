package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
	"strconv"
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

	// Config and Elasticsearch MarshalJSON must redact passwords, DCP secrets, and URL credentials
	// under both encoding/json and jsoniter.
	cfgWithSecrets := Config{
		Elasticsearch: Elasticsearch{
			Urls:     []string{"https://admin:esurlpw@es.internal:9200?token=estokpw"},
			Username: "elastic",
			Password: "esbodypassword",
			TLS:      tlsCfg,
			Clusters: map[string]Elasticsearch{
				"analytics": {
					Urls:     []string{"https://u:clusterurlpw@es2.internal:9200"},
					Password: "clusterbodypw",
				},
			},
		},
	}
	cfgWithSecrets.Dcp.Password = "dcppassword"
	cfgWithSecrets.Dcp.API.AuthToken = "dcpapitoken"
	cfgWithSecrets.Dcp.Hosts = []string{"couchbase://cbuser:cbhostpw@cb.internal:11210"}
	cfgWithSecrets.Dcp.Metadata.Config = map[string]string{
		"password": "cbmetapassword",
		"hosts":    "http://u1:hostpw1@n1.internal:8091,http://u2:hostpw2@n2.internal:8091",
		"endpoint": "https://admin:endptpw@cb3.internal:18091?token=endpttok",
		"bucket":   "checkpoint",
	}
	stdCfg, err := json.Marshal(cfgWithSecrets)
	if err != nil {
		t.Fatal(err)
	}
	jiCfg, err := jsoniter.Marshal(cfgWithSecrets)
	if err != nil {
		t.Fatal(err)
	}
	stdES, err := json.Marshal(&cfgWithSecrets.Elasticsearch)
	if err != nil {
		t.Fatal(err)
	}
	jiES, err := jsoniter.Marshal(&cfgWithSecrets.Elasticsearch)
	if err != nil {
		t.Fatal(err)
	}
	for _, out := range []string{string(stdCfg), string(jiCfg), string(stdES), string(jiES)} {
		for _, secret := range []string{
			"SECRET-CA-PEM", "SECRET-CERT-PEM", "SECRET-PRIVATE-KEY-PEM",
			"esurlpw", "estokpw", "esbodypassword", "clusterurlpw", "clusterbodypw",
			"dcppassword", "dcpapitoken", "cbhostpw", "cbmetapassword",
			"hostpw1", "hostpw2", "endptpw", "endpttok",
		} {
			if strings.Contains(out, secret) {
				t.Fatalf("JSON marshal leaked secret %q in %s", secret, out)
			}
		}
	}
	if !strings.Contains(string(stdCfg), "n1.internal:8091") || !strings.Contains(string(stdCfg), "n2.internal:8091") {
		t.Fatalf("multi-host Metadata.Config.hosts corrupted: %s", stdCfg)
	}

	// SanitizeURLCredentialsInText preserves normal prose while redacting embedded URLs.
	prose := `mapper_parsing_exception: failed to parse field [@timestamp] for 'alice@example.com'? auth_type=foo`
	if got := SanitizeURLCredentialsInText(prose); got != prose {
		t.Fatalf("normal prose mutated:\ngot:  %q\nwant: %q", got, prose)
	}
	errWithURL := `Post "https://admin:MySecret@es.local:9200/_bulk?api_key=tok123": proxyconnect tcp: https://p:proxypw@proxy:3128: EOF`
	redactedErr := SanitizeURLCredentialsInText(errWithURL)
	for _, secret := range []string{"MySecret", "tok123", "proxypw"} {
		if strings.Contains(redactedErr, secret) {
			t.Fatalf("leaked secret %q in %q", secret, redactedErr)
		}
	}
	if !strings.HasPrefix(redactedErr, `Post "https://*****@es.local:9200/_bulk`) || !strings.HasSuffix(redactedErr, `: EOF`) {
		t.Fatalf("unexpected redacted error framing: %q", redactedErr)
	}
	piped := `see|https://admin:PIPEPW@es2.local/x`
	if got := SanitizeURLCredentialsInText(piped); strings.Contains(got, "PIPEPW") {
		t.Fatalf("leaked piped URL secret: %q", got)
	}

	// RFC 3986 userinfo sub-delims (',', '\'', ')') in passwords must be redacted without leaking.
	for _, sample := range []string{
		`dial https://admin:foo,bar@es.example.com:9200 failed`,
		`dial 'https://admin:p'w@es.example.com:9200' failed`,
		`dial (https://admin:p)w@es.example.com:9200) failed`,
		`https://a:pw1@es1:9200,https://b:pw2@es2:9200`,
	} {
		got := SanitizeURLCredentialsInText(sample)
		for _, secret := range []string{"foo,bar", "p'w", "p)w", "pw1", "pw2"} {
			if strings.Contains(got, secret) {
				t.Fatalf("leaked sub-delim secret %q from %q -> %q", secret, sample, got)
			}
		}
	}
	// Prefix with '_' before scheme preserves prefix; %q escaped quote preserves trailing '\'.
	if got := SanitizeURLCredentialsInText(`url_http://u:pw@host:9200`); got != `url_http://*****@host:9200` {
		t.Fatalf("unexpected underscore prefix handling: %q", got)
	}
	if got := SanitizeURLCredentialsInText(`\"http://host:9200?token=secret\"`); !strings.HasSuffix(got, `\"`) || strings.Contains(got, "secret") {
		t.Fatalf("escaped closing quote corrupted: %q", got)
	}
	// Even trailing backslashes before closing quote must not escape the closing '"'.
	quotedBackslash := strconv.Quote(`http://host:9200?token=abc\`)
	if got := SanitizeURLCredentialsInText(quotedBackslash); got != `"http://host:9200?token=*****"` {
		t.Fatalf("even-backslash quoted URL corrupted: got %s", got)
	}
	// '}' is a hard boundary so adjacent structured fields/emails are not over-redacted.
	braced := `{url:https://es.example.com:9200},owner=alice@example.com`
	if got := SanitizeURLCredentialsInText(braced); got != braced {
		t.Fatalf("braced URL over-redacted: got %q, want %q", got, braced)
	}
	// Long runs of soft-stop bytes before '@' must complete in linear O(N) time.
	crafted := "http://" + strings.Repeat(",", 200_000) + "@es.local:9200"
	start := time.Now()
	if got := SanitizeURLCredentialsInText(crafted); got != "http://*****@es.local:9200" {
		t.Fatalf("unexpected redaction of soft-stop run: %q", got)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("SanitizeURLCredentialsInText exceeded linear budget on soft-stop run: %v", elapsed)
	}
	// Embedded URL inside query string with sub-delim commas in both outer and inner userinfo.
	nested := "http://u,1:p1@h1/foo?next=http://u2:p,2@h2&token=secret"
	gotNested := SanitizeURLCredentialsInText(nested)
	for _, leak := range []string{"u,1", "p1", "u2", "p,2", "secret"} {
		if strings.Contains(gotNested, leak) {
			t.Fatalf("nested URL leaked %q: %q", leak, gotNested)
		}
	}
	// Comma-separated URLs where the first also contains a comma in its password still split cleanly.
	pair := "https://a,1:pw1@es1:9200,https://b:pw2@es2:9200"
	gotPair := SanitizeURLCredentialsInText(pair)
	if gotPair != "https://*****@es1:9200,https://*****@es2:9200" {
		t.Fatalf("unexpected comma-separated URL redaction: %q", gotPair)
	}
}

func TestConfig_CloneAndRetrySliceIsolation(t *testing.T) {
	tick := 2 * time.Second
	mc := 16
	orig := &Config{
		Elasticsearch: Elasticsearch{
			Urls:                   []string{"https://es1:9200"},
			CollectionIndexMapping: map[string]string{"_default": "idx"},
			ReadTimeout:            &tick,
			MaxConnsPerHost:        &mc,
			Retry:                  &Retry{Enabled: true, RetryOnStatus: []int{429, 503}},
			TLS:                    &TLS{Key: []byte("k1"), Cert: []byte("c1")},
			Clusters: map[string]Elasticsearch{
				"analytics": {Urls: []string{"https://es2:9200"}},
			},
		},
	}

	cloned := orig.Clone()
	cloned.ApplyDefaults()
	cloned.Elasticsearch.Urls[0] = "https://mutated:9200"
	cloned.Elasticsearch.CollectionIndexMapping["_default"] = "mutated"
	*cloned.Elasticsearch.ReadTimeout = 99 * time.Second
	*cloned.Elasticsearch.MaxConnsPerHost = 999
	cloned.Elasticsearch.Retry.RetryOnStatus[0] = 502
	cloned.Elasticsearch.TLS.Key[0] = 'X'

	if orig.Elasticsearch.Urls[0] != "https://es1:9200" ||
		orig.Elasticsearch.CollectionIndexMapping["_default"] != "idx" ||
		*orig.Elasticsearch.ReadTimeout != 2*time.Second ||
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
		{"bad_checkpoint_type", func(c *Config) { c.Dcp.Checkpoint.Type = "bogus" }},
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
		{"empty_mapping_key", func(c *Config) {
			c.Elasticsearch.CollectionIndexMapping = map[string]string{"": "idx"}
		}},
		{"empty_mapping_val", func(c *Config) {
			c.Elasticsearch.CollectionIndexMapping = map[string]string{"_default": ""}
		}},
		{"trailing_newline_url", func(c *Config) {
			c.Elasticsearch.Urls = []string{"http://localhost:9200\n"}
		}},
		{"mixed_http_https", func(c *Config) {
			c.Elasticsearch.Urls = []string{"https://es1:9200", "http://es2:9200"}
		}},
		{"seed_url_query", func(c *Config) {
			c.Elasticsearch.Urls = []string{"http://localhost:9200?foo=bar"}
		}},
		{"seed_url_fragment", func(c *Config) {
			c.Elasticsearch.Urls = []string{"http://localhost:9200#frag"}
		}},
		{"bad_rejection_log_index", func(c *Config) {
			c.Elasticsearch.RejectionLog.Index = "../evil"
		}},
		{"zero_byte_limit_int", func(c *Config) {
			c.Elasticsearch.BatchByteSizeLimit = 0
		}},
		{"zero_byte_limit_str", func(c *Config) {
			c.Elasticsearch.BatchByteSizeLimit = "0"
		}},
		{"fractional_byte_limit", func(c *Config) {
			c.Elasticsearch.BatchByteSizeLimit = 1.5
		}},
		{"reserved_cluster_key_standalone", func(c *Config) {
			c.Elasticsearch.Clusters = map[string]Elasticsearch{"DEFAULT": {Urls: []string{"http://es2:9200"}}}
		}},
		{"dup_cluster_key_standalone", func(c *Config) {
			paddedKey := " eu "
			c.Elasticsearch.Clusters = map[string]Elasticsearch{
				"eu":      {Urls: []string{"http://es2:9200"}},
				paddedKey: {Urls: []string{"http://es3:9200"}},
			}
		}},
		{"maxint_resp_size", func(c *Config) {
			m := math.MaxInt
			c.Elasticsearch.MaxResponseBodySize = &m
		}},
		{"maxint64_discover_interval", func(c *Config) {
			d := time.Duration(math.MaxInt64)
			c.Elasticsearch.DiscoverNodesInterval = &d
		}},
		{"invalid_root_version_conflict_policy", func(c *Config) {
			bad := VersionConflictPolicy("ignore")
			c.Elasticsearch.VersionConflictPolicy = &bad
		}},
		{"empty_root_version_conflict_policy", func(c *Config) {
			bad := VersionConflictPolicy("")
			c.Elasticsearch.VersionConflictPolicy = &bad
		}},
		{"invalid_cluster_version_conflict_policy", func(c *Config) {
			bad := VersionConflictPolicy("bogus")
			c.Elasticsearch.Clusters = map[string]Elasticsearch{
				"analytics": {Urls: []string{"http://es2:9200"}, VersionConflictPolicy: &bad},
			}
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

	// Unparseable URL error must not leak embedded password, including unencoded '/', '?', '#', or '%'.
	for _, raw := range []string{
		"https://admin:supersecretpw@es.local:badport",
		"https://admin:MySuperSecret/123@es.local:9200",
		"https://admin:MySuperSecret?x=1@es.local:9200",
		"https://admin:MySuperSecret#frag@es.local:9200",
	} {
		c := base()
		c.Elasticsearch.Urls = []string{raw}
		err := c.Validate()
		if err == nil {
			t.Fatalf("expected invalid URL error for %q", raw)
		}
		if strings.Contains(err.Error(), "supersecretpw") || strings.Contains(err.Error(), "MySuperSecret") {
			t.Fatalf("Validate leaked raw password for %q in error: %v", raw, err)
		}
	}

	// RFC 6874 IPv6 zone ID seed URL must validate cleanly; embedded %25 inside zone rejected.
	ipv6Cfg := base()
	ipv6Cfg.Elasticsearch.Urls = []string{"http://[fe80::1%25enP1s0]:9200"}
	if err := ipv6Cfg.Validate(); err != nil {
		t.Fatalf("expected valid IPv6 zone seed URL, got %v", err)
	}
	badZoneCfg := base()
	badZoneCfg.Elasticsearch.Urls = []string{"http://[fe80::1%25a%25b]:9200"}
	if err := badZoneCfg.Validate(); err == nil {
		t.Fatal("expected error for embedded %25 inside IPv6 zone ID")
	}

	// checkpoint.type accepts "", "auto", and "manual" (case-insensitive, trimmed).
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{"", "auto"},
		{"   ", "auto"},
		{"auto", "auto"},
		{" AUTO ", "auto"},
		{"manual", "manual"},
		{" MaNuAl ", "manual"},
	} {
		got, err := NormalizeCheckpointType(tc.raw)
		if err != nil || got != tc.want {
			t.Fatalf("NormalizeCheckpointType(%q) = (%q, %v), want (%q, nil)", tc.raw, got, err, tc.want)
		}
		c := base()
		c.Dcp.Checkpoint.Type = tc.raw
		if err := c.Validate(); err != nil {
			t.Fatalf("Validate() rejected checkpoint.type=%q: %v", tc.raw, err)
		}
	}
}
