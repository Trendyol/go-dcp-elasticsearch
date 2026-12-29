# Chapter 4: Config

The **Config** (`config/config.go`) tells the connector how to connect to Couchbase (`go-dcp`) and one or more
Elasticsearch clusters, how to map Couchbase collections to Elasticsearch indexes, how to batch and commit checkpoints,
and how to configure retries, TLS, and rejection logging.

## YAML Example

Top-level fields belong to `go-dcp` (`yaml:",inline"`). Connector-specific fields live under `elasticsearch:`.

```yaml
hosts:
  - localhost:8091
username: user
password: ${CB_PASSWORD}
bucketName: dcp-test

dcp:
  group:
    name: groupName
    membership:
      type: static

metadata:
  type: couchbase
  config:
    bucket: checkpoint-bucket-name
    scope: _default
    collection: _default

elasticsearch:
  urls:
    - "http://localhost:9200"
  collectionIndexMapping:
    _default: indexname
  # username: elastic
  # password: ${ES_PASSWORD}

  # Batching (defaults shown)
  # batchSizeLimit: 1000            # max actions per bulk request (matches CBES `actions`)
  # batchTickerDuration: 1s
  # batchByteSizeLimit: 10mb
  # concurrentRequest: 4            # max concurrent pipelined in-flight bulk requests (matches CBES `concurrentRequests`)
  # compressionEnabled: false
  # versionConflictPolicy: strict   # "strict" (default) | "ignore_external" (inherited by clusters unless overridden)

  # Selective per-cluster retry (disabled by default)
  # retry:
  #   enabled: true
  #   maxRetries: 3
  #   retryOnStatus: [429, 502, 503, 504]
  #   initialInterval: 200ms
  #   maxInterval: 5s

  # Optional named Elasticsearch clusters (inherit default retry if omitted)
  # clusters:
  #   analytics:
  #     urls:
  #       - "http://localhost:9201"
  #     collectionIndexMapping:
  #       _default: analytics-index

  # Optional rejection log settings (used with RejectionLogSinkResponseHandler)
  # rejectionLog:
  #   index: cbes-rejects
  #   targetCluster: ""
  #   includeSource: false

  # Optional TLS (PEM bytes CaCert/Cert/Key are Go-struct-only, yaml:"-")
  # tls:
  #   skipVerify: false
```

### Environment Variable Substitution

When loading from a YAML file path (`string`), `newConnectorConfigFromPath` parses the YAML AST (`yaml.Node`) and
replaces `${VAR_NAME}` placeholders in scalar nodes using `os.LookupEnv("VAR_NAME")` (comments are untouched; single-pass
substitution prevents second-order expansion). Explicit YAML tags (e.g. `!!int ${ES_SIZE}`) are preserved; unquoted
non-empty, non-merge (`"<<"`), non-null single-line scalars without `#` decode with typed YAML inference, while quoted
values, empty strings, merge keys, null literals (`~`/`null`/`Null`/`NULL`), and multiline/`#` strings stay literal `!!str`.

> **Checkpointing:** `checkpoint.type` accepts `""`, `"auto"`, or `"manual"` (case-insensitive, trimmed; any other value
> returns an error). It defaults to `"auto"`, using `go-dcp`'s native `checkpoint.interval` (default `60s`) plus
> incremental-rebalance and shutdown saves while `AutoAck: false` ensures offsets advance only after Elasticsearch writes
> succeed. Set `checkpoint.type: manual` to commit synchronously after every flushed batch.

## Providing Config to `ConnectorBuilder`

`NewConnectorBuilder` accepts `any` of three types: a file path (`string`), a `config.Config` value, or a
`*config.Config` pointer (any other type returns `"invalid config"` from `Build()`).

**From a YAML file path:**

```go
connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").Build()
```

**From a Go struct (`config.Config` or `*config.Config`):**

```go
import (
	"github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/config"
	dcpConfig "github.com/Trendyol/go-dcp/config"
)

func main() {
	cfg := config.Config{
		Dcp: dcpConfig.Dcp{
			Username:   "user",
			Password:   "password",
			BucketName: "dcp-test",
			Hosts:      []string{"localhost:8091"},
			Dcp: dcpConfig.ExternalDcp{
				Group: dcpConfig.DCPGroup{Name: "groupName"},
			},
			Metadata: dcpConfig.Metadata{
				Type: "couchbase",
				Config: map[string]string{
					"bucket":     "checkpoint-bucket-name",
					"scope":      "_default",
					"collection": "_default",
				},
			},
		},
		Elasticsearch: config.Elasticsearch{
			Urls: []string{"http://localhost:9200"},
			CollectionIndexMapping: map[string]string{
				"_default": "my_target_index",
			},
			// TLS PEM bytes (CaCert/Cert/Key) can only be set in Go:
			// TLS: &config.TLS{CaCert: caPEM, Cert: certPEM, Key: keyPEM},
		},
	}

	connector, err := dcpelasticsearch.NewConnectorBuilder(cfg).Build()
	if err != nil {
		panic(err)
	}
	defer connector.Close()
	connector.Start()
}
```

## Struct Definitions (`config/config.go`)

```go
type Config struct {
	Elasticsearch Elasticsearch `yaml:"elasticsearch" mapstructure:"elasticsearch"`
	Dcp           config.Dcp    `yaml:",inline" mapstructure:",squash"`
}

type Elasticsearch struct {
	BatchByteSizeLimit          any                      `yaml:"batchByteSizeLimit"`
	CollectionIndexMapping      map[string]string        `yaml:"collectionIndexMapping"`
	MaxConnsPerHost             *int                     `yaml:"maxConnsPerHost"`
	MaxIdleConnDuration         *time.Duration           `yaml:"maxIdleConnDuration"`
	ReadTimeout                 *time.Duration           `yaml:"readTimeout"`
	WriteTimeout                *time.Duration           `yaml:"writeTimeout"`
	DialTimeout                 *time.Duration           `yaml:"dialTimeout"`
	MaxConnWaitTimeout          *time.Duration           `yaml:"maxConnWaitTimeout"`
	MaxResponseBodySize         *int                     `yaml:"maxResponseBodySize"`
	DiscoverNodesInterval       *time.Duration           `yaml:"discoverNodesInterval"`
	VersionConflictPolicy       *VersionConflictPolicy   `yaml:"versionConflictPolicy"`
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
```

> Note on `TLS`: `CaCert`, `Cert`, and `Key` are tagged `yaml:"-"` and are ignored by YAML unmarshaling; supply them in
> Go via `config.Config` / `*config.Config`. Only `tls.skipVerify` is loaded from YAML.

## Defaults, Normalization & Validation

During `Build()`, the connector verifies a mapper is configured and then runs:

1. **`cfg.NormalizeElasticsearchClusterKeys()`** — trims whitespace via `NormalizeClusterKey`, rejects empty names,
   non-UTF-8 names, the reserved name `"default"` (case-insensitive) inside `elasticsearch.clusters`, and duplicate keys
   after normalization.
2. **`cfg.ApplyDefaults()`** — calls `ApplyElasticsearchDefaults` on `cfg.Elasticsearch`:
   * `BatchTickerDuration`: `1s`
   * `BatchSizeLimit`: `1000` (per bulk request, matching CBES `actions`)
   * `BatchByteSizeLimit`: `10mb` (resolved to integer bytes via `go-dcp/helpers`)
   * `ConcurrentRequest`: `4` (max concurrent pipelined in-flight bulk requests)
   * `DiscoverNodesInterval`: `5m` (`0s` disables periodic polling)
   * `MaxRetries`: `math.MaxInt`
   * `VersionConflictPolicy`: `"strict"` (valid values: `"strict"`, `"ignore_external"`)
   * When `Retry != nil && Retry.Enabled`, `ApplyRetryDefaults` sets:
     * `MaxRetries`: `3`
     * `RetryOnStatus`: `[429, 502, 503, 504]`
     * `InitialInterval`: `200ms`
     * `MaxInterval`: `5s`
   * For each entry in `cfg.Elasticsearch.Clusters`: named clusters that omit `Retry` or `VersionConflictPolicy` inherit
     a **deep copy** of the default cluster's resolved `Retry` and `VersionConflictPolicy` before
     `ApplyElasticsearchDefaults` runs on them (an explicit `"strict"` on a named cluster overrides `"ignore_external"`
     on the root block). Batching limits and `typeName` are read only from the root `elasticsearch` block.
   * Transport defaults applied in `elasticsearch/client/client.go`:
     * `MaxConnsPerHost`: `fasthttp.DefaultMaxConnsPerHost` (`512`)
     * `MaxIdleConnDuration`: `fasthttp.DefaultMaxIdleConnDuration` (`10s`)
     * `ReadTimeout`: `30s`
     * `WriteTimeout`: `30s`
     * `DialTimeout`: `5s`
     * `MaxConnWaitTimeout`: `5s`
     * `MaxResponseBodySize`: `64 MiB`
     * `MaxIdemponentCallAttempts`: `1` (when zero)
3. **`cfg.Validate()`** — checks bounds and consistency across the default and named cluster blocks: `batchSizeLimit`
   `0..1_000_000`, `batchByteSizeLimit` positive whole-byte count `<= 1 GiB`, `concurrentRequest` `0..1024`,
   non-negative ticker/`maxRetries`/`discoverNodesInterval` (`< math.MaxInt64`), positive transport timeouts and
   `maxResponseBodySize` (`< math.MaxInt`), `retryOnStatus` in `400..599` with `initialInterval <= maxInterval < math.MaxInt64`,
   paired mTLS `Cert`/`Key`, no nested `clusters`, valid non-empty UTF-8 `collectionIndexMapping` entries, valid
   `rejectionLog.index`, and valid seed URLs (no control characters, valid port `1..65535`, no `@` in path, no query
   strings or fragments, `https://` required when TLS is configured, and no mixed `http://` + `https://` pools).

For the full field-by-field table, see [README.md](../README.md#configuration).

## Credential Redaction

`Config`, `Elasticsearch`, and `TLS` implement `String()`, `slog.LogValuer` (`LogValue()`), and custom `MarshalJSON()`
so serializing or logging config automatically redacts:

* Non-empty `Password` fields (and `Dcp.Password`, `Dcp.API.AuthToken`, sensitive metadata/membership map keys) to `"*****"`.
* Credentials embedded in `Urls` / `Dcp.Hosts` via `dcpConfig.SanitizeURLCredentials`.
* Raw `TLS.{CaCert,Cert,Key}` bytes (`json:"-"`).

## Summary

`Config` combines inline `go-dcp` settings with `elasticsearch` sink settings (including multi-cluster definitions,
per-cluster retry inheritance, TLS, and rejection logging), accepts YAML file paths (with `${ENV_VAR}` expansion) or Go
structs directly in `NewConnectorBuilder`, and applies defaults and cluster-key normalization automatically.

[Next Chapter: Mapper](05_mapper_.md)
