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

  # Batching & checkpoint commits (defaults shown)
  # batchSizeLimit: 1000            # max actions per bulk request (matches CBES `actions`)
  # batchTickerDuration: 1s
  # batchByteSizeLimit: 10mb
  # batchCommitTickerDuration: 5s   # set 0s to commit immediately after every flushed batch
  # concurrentRequest: 4            # max concurrent pipelined in-flight bulk requests (matches CBES `concurrentRequests`)
  # compressionEnabled: false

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

When loading from a YAML file path (`string`), `newConnectorConfigFromPath` replaces `${VAR_NAME}` placeholders with
`os.LookupEnv("VAR_NAME")` whenever the variable is set in the process environment.

> **Manual checkpointing:** `connector.go` always clones `cfg.Dcp` and forces `Checkpoint.Type = "manual"` before
> constructing the `go-dcp` client, ensuring checkpoints advance only after Elasticsearch writes complete.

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
	BatchCommitTickerDuration   *time.Duration           `yaml:"batchCommitTickerDuration"`
	CollectionIndexMapping      map[string]string        `yaml:"collectionIndexMapping"`
	MaxConnsPerHost             *int                     `yaml:"maxConnsPerHost"`
	MaxIdleConnDuration         *time.Duration           `yaml:"maxIdleConnDuration"`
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
	CaCert     []byte `yaml:"-"`
	Cert       []byte `yaml:"-"`
	Key        []byte `yaml:"-"`
	SkipVerify bool   `yaml:"skipVerify"`
}
```

> Note on `TLS`: `CaCert`, `Cert`, and `Key` are tagged `yaml:"-"` and are ignored by YAML unmarshaling; supply them in
> Go via `config.Config` / `*config.Config`. Only `tls.skipVerify` is loaded from YAML.

## Defaults & Normalization

During `Build()`, the connector runs:

1. **`cfg.ApplyDefaults()`** — calls `ApplyElasticsearchDefaults` on `cfg.Elasticsearch`:
   * `BatchTickerDuration`: `1s`
   * `BatchSizeLimit`: `1000` (per bulk request, matching CBES `actions`)
   * `BatchByteSizeLimit`: `10mb` (resolved to integer bytes via `go-dcp/helpers`)
   * `BatchCommitTickerDuration`: `5s` (set `0s` explicitly for synchronous per-batch commits)
   * `ConcurrentRequest`: `4` (max concurrent pipelined in-flight bulk requests)
   * `DiscoverNodesInterval`: `5m`
   * `MaxRetries`: `math.MaxInt`
   * When `Retry != nil && Retry.Enabled`, `ApplyRetryDefaults` sets:
     * `MaxRetries`: `3`
     * `RetryOnStatus`: `[429, 502, 503, 504]`
     * `InitialInterval`: `200ms`
     * `MaxInterval`: `5s`
   * For each entry in `cfg.Elasticsearch.Clusters`: if `block.Retry == nil` and the default cluster has `Retry != nil`,
     the named cluster inherits a **value copy** of the default cluster's resolved `Retry` struct before
     `ApplyElasticsearchDefaults` runs on it.
   * Transport defaults applied in `elasticsearch/client/client.go`:
     * `MaxConnsPerHost`: `fasthttp.DefaultMaxConnsPerHost` (`512`)
     * `MaxIdleConnDuration`: `fasthttp.DefaultMaxIdleConnDuration` (`10s`)
     * `MaxIdemponentCallAttempts`: `1` (when zero)
2. **`cfg.NormalizeElasticsearchClusterKeys()`** — trims whitespace via `NormalizeClusterKey`, rejects empty names or
   the reserved name `"default"` (case-insensitive) inside `elasticsearch.clusters`, and rejects duplicate keys after
   normalization.

For the full field-by-field table, see [README.md](../README.md#elasticsearch-specific-configuration).

## Startup Log Redaction

Before creating Elasticsearch clients, the connector logs each cluster block (`"default"` and named clusters) with:

* `Password` replaced by `"*****"`.
* Credentials embedded in `Urls` redacted via `dcpConfig.SanitizeURLCredentials`.

## Summary

`Config` combines inline `go-dcp` settings with `elasticsearch` sink settings (including multi-cluster definitions,
per-cluster retry inheritance, TLS, and rejection logging), accepts YAML file paths (with `${ENV_VAR}` expansion) or Go
structs directly in `NewConnectorBuilder`, and applies defaults and cluster-key normalization automatically.

[Next Chapter: Mapper](05_mapper_.md)
