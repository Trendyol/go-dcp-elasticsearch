# Chapter 9: Migrating from Java CBES

This guide walks through migrating from the official Java **Couchbase Elasticsearch Connector (CBES `4.x`)** to
**`go-dcp-elasticsearch`** (backed by [`go-dcp`](https://github.com/Trendyol/go-dcp) `v1.4.2`, Go `1.26`).

## 1. Key Architectural Differences

| Aspect | Java CBES (`4.4.x`) | `go-dcp-elasticsearch` |
|---|---|---|
| **Distribution** | Standalone JVM daemon configured via TOML + optional Java plugin JARs | Go library compiled into your own single static binary (YAML file or Go `config.Config` struct) |
| **Config format** | TOML (`default-connector.toml`) + separate secret TOML files | YAML (`config.yml` with `${ENV_VAR}` substitution) or Go structs |
| **Document mapping & filtering** | Declarative `[[elasticsearch.type]]` rules + Java `Filter` / `DocumentTransformer` plugins | Native Go `Mapper` (`SetMapper`) or micro-batch `BatchMapper` (`SetBatchMapper`) |
| **Bulk batch limits** | Per-request `actions = 1000`, `bytes = '10mb'` | Per-request `batchSizeLimit: 1000`, `batchByteSizeLimit: 10mb` (exact parity) |
| **Concurrent requests** | `concurrentRequests = 2` (pipelined in-flight full bulk requests) | `concurrentRequest: 4` (pipelined in-flight full bulk requests with `activeKeys` per-document ordering barrier & strict FIFO offset ack) |
| **Rollback mitigation** | `persistencePollingInterval = '100ms'` | `rollbackMitigation.interval: 1s` (`disabled: false`) |
| **Checkpoint persistence** | CBES-specific JSON documents in `metadataBucket` | `go-dcp` JSON documents in `metadata.config.bucket` (**not wire-compatible** with CBES — see [Section 5](#5-checkpoint--cutover-strategies)) |
| **Rejection log** | Enabled via `[elasticsearch.rejectionLog]` in TOML | Opt-in via `SetSinkResponseHandler(elasticsearch.NewRejectionLogSinkResponseHandler())` + `elasticsearch.rejectionLog` config |
| **Multi-cluster routing** | Run separate connector processes per target ES cluster | Native single-process routing via `elasticsearch.clusters` + `ESActionDocument.ClusterKey` |
| **Selective bulk retries** | Built-in retry on transient bulk failures | Optional per-cluster `elasticsearch.retry` (retries only failed retryable items/statuses + transient transport errors with exponential backoff and full jitter) |
| **Elasticsearch support** | 7.x / 8.x / 9.x (OpenSearch via separate support) | Native `fasthttp` client supporting Elasticsearch **7.x–9.x** with `/_nodes/http` auto-discovery (no `go-elasticsearch` dependency) |
| **Resource profile** | Higher JVM heap & CPU footprint (`~443–545 MiB` working set in 1M-doc [benchmarks](../README.md#benchmarks)) | Low native footprint (`~56–86 MiB` working set, **3.2×–5.3× faster** across matched configurations in [benchmarks](../README.md#benchmarks)) |

## 2. Configuration Mapping (TOML → YAML)

### Group & Membership

| Java CBES TOML | `go-dcp-elasticsearch` YAML | Notes |
|---|---|---|
| `[group]` `name = 'my-group'` | `dcp.group.name: my-group` | Use a **new** group name (or separate metadata bucket/collection) during migration so checkpoints never collide. |
| `[group.static]` `memberNumber` / `totalMembers` | `dcp.group.membership.type: static` + `memberNumber` / `totalMembers` | 1-based member numbering. |
| Autonomous / dynamic Couchbase coordination | `dcp.group.membership.type: couchbase` *(default)* | Also supports `dynamic`, `kubernetesStatefulSet`, and `kubernetesHa` (see `go-dcp` docs). |

### Couchbase & DCP

| Java CBES TOML | `go-dcp-elasticsearch` YAML | Notes |
|---|---|---|
| `[couchbase]` `hosts = ['cb1', 'cb2']` | `hosts: ['cb1:8091', 'cb2:8091']` | Standard Couchbase seed hosts. |
| `[couchbase]` `bucket = 'source'` | `bucketName: source` | Source data bucket. |
| `[couchbase]` `metadataBucket = 'checkpoint'` | `metadata.type: couchbase` + `metadata.config.bucket: checkpoint` | Also set `metadata.config.scope` and `metadata.config.collection` (default `_default`). |
| `[couchbase]` `metadataCollection = 'scope.col'` | `metadata.config.scope: scope` + `metadata.config.collection: col` | Split into separate `scope` and `collection` keys. |
| `[couchbase]` `username` / `pathToPassword` | `username` / `password: ${CB_PASSWORD}` | Inline `${ENV_VAR}` placeholders are expanded when loading from a YAML file path. |
| `[couchbase]` `secureConnection` / `pathToCaCertificate` | `secureConnection` / `rootCAPath` | Enables TLS to Couchbase. |
| `[couchbase]` `scope` / `collections` | `scopeName` / `collectionNames` (or multi-scope `scopes:`) | `go-dcp v1.4.2` supports subscribing to multiple scopes via `scopes: [{name, collections}]`. Because `collectionIndexMapping` keys solely by `collectionName`, colliding collection names across scopes should inspect `event.ScopeName` (or `item.ScopeName` in `SetBatchMapper`) and use `New*ActionWithIndexName`. |
| `[couchbase]` `defaultCheckpoint = 'ZERO'` | `checkpoint.autoReset: earliest` *(default)* | Valid values: `earliest`, `latest`, `timestamp` (with `checkpoint.startTime`), or `offsets` (with `checkpoint.initialOffsets`). |
| `[couchbase]` `defaultCheckpoint = 'NOW'` | `checkpoint.autoReset: latest` | Starts streaming from current high seqNos when no checkpoint exists. |
| `[couchbase.dcp]` `compression = true` | `dcp.config.disableCompression: false` *(default)* | Inverted boolean name. |
| `[couchbase.dcp]` `flowControlBuffer = '16mb'` | `dcp.bufferSize: 4mb` *(default)* | `go-dcp` also exposes `dcp.connectionBufferSize` (default `1mb`) and opt-in `dcp.prefetch.enabled` (default `false`). |
| `[couchbase.dcp]` `persistencePollingInterval = '100ms'` | `rollbackMitigation.interval: 1s` *(default)* | Set `rollbackMitigation.interval: 100ms` for identical polling cadence, or `rollbackMitigation.disabled: true` (equivalent to CBES `'0ms'`). |

### Elasticsearch & Bulk Processing

| Java CBES TOML | `go-dcp-elasticsearch` YAML | Notes |
|---|---|---|
| `[elasticsearch]` `hosts = ['es1:9200']` | `elasticsearch.urls: ['http://es1:9200']` | **Must include scheme** (`http://` or `https://`). Credentials in URLs are redacted in startup logs. |
| `[elasticsearch]` `username` / `pathToPassword` | `elasticsearch.username` / `elasticsearch.password: ${ES_PASSWORD}` | Password is masked as `"*****"` in startup logs. |
| `[elasticsearch]` `secureConnection = true` | Use `https://` in `elasticsearch.urls` | For dev self-signed certs: `elasticsearch.tls.skipVerify: true`. |
| `[elasticsearch]` `pathToCaCertificate` / `clientCertificate` | Go struct `config.TLS{CaCert, Cert, Key}` | PEM byte fields are tagged `yaml:"-"` and must be populated in Go (see [Chapter 4](04_config_.md)). |
| `[elasticsearch.bulkRequestLimits]` `actions = 1000` | `elasticsearch.batchSizeLimit: 1000` *(default)* | Maximum actions **per bulk request**. |
| `[elasticsearch.bulkRequestLimits]` `bytes = '10mb'` | `elasticsearch.batchByteSizeLimit: 10mb` *(default)* | Maximum encoded NDJSON byte size **per bulk request**. |
| `[elasticsearch.bulkRequestLimits]` `concurrentRequests = 2` | `elasticsearch.concurrentRequest: 4` *(default)* | Max concurrent pipelined in-flight full bulk requests. Lower to `2` to match CBES's default pressure on Elasticsearch, or `1` for synchronous execution. |
| *(flush timer)* | `elasticsearch.batchTickerDuration: 1s` *(default)* | Max wait before flushing a partially filled batch. |
| *(checkpoint commit cadence)* | `checkpoint.type: auto`, `checkpoint.interval: 60s` *(defaults)* | `go-dcp`'s native periodic checkpoint interval (also saved on rebalance and shutdown). Set `checkpoint.type: manual` for synchronous commit after every batch. |
| `[elasticsearch.typeDefaults]` `index` / `[[elasticsearch.type]]` | `elasticsearch.collectionIndexMapping` + `Mapper` | Collection-to-index map in YAML; prefix/regex rules move into `Mapper` (see [Section 3](#3-migrating-document-rules--java-extensions)). |
| `[elasticsearch.rejectionLog]` `index = 'cbes-rejects'` | `elasticsearch.rejectionLog.index: cbes-rejects` | **Also** register `SetSinkResponseHandler(elasticsearch.NewRejectionLogSinkResponseHandler())` in Go. Supports `includeSource` and `targetCluster`. |
| *(node sniffing)* | `elasticsearch.disableDiscoverNodesOnStart: false`, `discoverNodesInterval: 5m` | Auto-discovers nodes via `/_nodes/http`. |
| *(HTTP compression)* | `elasticsearch.compressionEnabled: false` | Optional gzip request body compression. |

### Observability & Logging

| Java CBES TOML | `go-dcp-elasticsearch` YAML | Notes |
|---|---|---|
| `[metrics]` `httpPort = 31415` | `api.port: 8080` *(default)*, `metric.path: /metrics` | Set `api.disabled: true` to disable the HTTP/metrics server (analogous to CBES `httpPort = -1`). |
| `[logging]` | `logging.level` + `SetLogger(*slog.Logger)` | Structured `log/slog` logging. |

### Side-by-Side Example

**Before (`default-connector.toml`):**

```toml
[group]
name = 'orders-sync'

[couchbase]
hosts = ['cb1.internal', 'cb2.internal']
bucket = 'commerce'
metadataBucket = 'checkpoint'
username = 'sync-user'
pathToPassword = 'secrets/couchbase-password.toml'
scope = 'shop'
collections = ['orders', 'customers']
defaultCheckpoint = 'ZERO'

[couchbase.dcp]
compression = true
persistencePollingInterval = '100ms'

[elasticsearch]
hosts = ['es1.internal:9200', 'es2.internal:9200']
username = 'elastic'
pathToPassword = 'secrets/elasticsearch-password.toml'

[elasticsearch.bulkRequestLimits]
actions = 1000
bytes = '10mb'
concurrentRequests = 2

[[elasticsearch.type]]
prefix = 'order::'
index = 'orders-v1'

[[elasticsearch.type]]
prefix = 'customer::'
index = 'customers-v1'

[elasticsearch.rejectionLog]
index = 'cbes-rejects'
```

**After (`config.yml`):**

```yaml
hosts:
  - cb1.internal:8091
  - cb2.internal:8091
username: sync-user
password: ${CB_PASSWORD}
bucketName: commerce
scopeName: shop
collectionNames:
  - orders
  - customers

checkpoint:
  autoReset: earliest

rollbackMitigation:
  interval: 1s # set 100ms to match CBES default polling cadence

dcp:
  group:
    name: orders-sync-go # fresh group name so checkpoints stay isolated from CBES
    membership:
      type: couchbase

metadata:
  type: couchbase
  config:
    bucket: checkpoint
    scope: _default
    collection: _default

api:
  port: 8080

metric:
  path: /metrics

elasticsearch:
  urls:
    - "http://es1.internal:9200"
    - "http://es2.internal:9200"
  username: elastic
  password: ${ES_PASSWORD}
  collectionIndexMapping:
    orders: orders-v1
    customers: customers-v1
  batchSizeLimit: 1000
  batchByteSizeLimit: 10mb
  batchTickerDuration: 1s
  concurrentRequest: 4 # set 2 to match CBES default concurrency
  retry:
    enabled: true
    maxRetries: 3
    retryOnStatus: [429, 502, 503, 504]
    initialInterval: 200ms
    maxInterval: 5s
  rejectionLog:
    index: cbes-rejects
    includeSource: false
```

## 3. Migrating Document Rules & Java Extensions

### Prefix / Regex Routing, `ignore`, `ignoreDeletes`, and Custom Routing

CBES `[[elasticsearch.type]]` rules (`prefix`, `regex`, `ignore`, `ignoreDeletes`) and Java `Filter` /
`DocumentTransformer` plugins translate directly into a Go `Mapper` (see [Chapter 5](05_mapper_.md)):

```go
package main

import (
	"bytes"

	dcpelasticsearch "github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/couchbase"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch/document"
)

func mapper(event couchbase.Event) []document.ESActionDocument {
	// Example: ignore temporary keys (CBES `ignore = true`).
	if bytes.HasPrefix(event.Key, []byte("tmp::")) {
		return nil
	}

	// Example: route by key prefix (CBES `[[elasticsearch.type]] prefix = ...`).
	var indexName string
	switch {
	case bytes.HasPrefix(event.Key, []byte("order::")):
		indexName = "orders-v1"
	case bytes.HasPrefix(event.Key, []byte("customer::")):
		indexName = "customers-v1"
	default:
		return nil // skip unmatched documents
	}

	if event.IsMutated {
		return []document.ESActionDocument{
			document.NewIndexActionWithIndexName(indexName, event.Key, event.Value, nil),
		}
	}

	// Example: ignore expirations while forwarding explicit deletes (or return nil for `ignoreDeletes = true`).
	if event.IsExpired {
		return nil
	}
	return []document.ESActionDocument{
		document.NewDeleteActionWithIndexName(indexName, event.Key, nil),
	}
}

func main() {
	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		SetSinkResponseHandler(elasticsearch.NewRejectionLogSinkResponseHandler()).
		Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}
```

### Other CBES Customizations

* **`docStructure.metadataFieldName` / `documentContentAtTopLevel = false`:** `DefaultMapper` writes `event.Value` directly at the top level (matching CBES `documentContentAtTopLevel = true` with empty `metadataFieldName`). If your Elasticsearch index expects a metadata envelope (`cas`, `rev`, `vbucket`, `scope`, `collection`), assemble the JSON wrapper inside `Mapper` (which exposes `Cas`, `RevNo`, `VbID`, `ScopeName`, `CollectionName`, `SeqNo`, `EventTime`, and `IsExpired`). If you also need document TTL/`expiration` (`Expiry`), `Flags`, `LockTime`, `DeleteTime`, `Datatype`, or XATTRs, use `SetBatchMapper` (`models.BatchItem`).
* **Batch enrichment:** Use `SetBatchMapper(func(*models.Batch) [][]document.ESActionDocument)` to perform a single lookup/enrichment call per micro-batch instead of per document (see [Chapter 5](05_mapper_.md)).
* **Partial / scripted updates:** Return `document.NewDocUpdateAction(...)` or `document.NewScriptUpdateAction(...)` (see [Chapter 2](02_elasticsearch_action_document_.md)).
* **Multiple Elasticsearch clusters:** Instead of deploying separate CBES instances, declare named clusters under `elasticsearch.clusters` and set `action.ClusterKey` in your mapper (see [example/multi-cluster](../example/multi-cluster/main.go)).
* **TLS / mTLS PEM bytes:** Load PEM certificates with `os.ReadFile` and pass them via `config.Config.Elasticsearch.TLS = &config.TLS{CaCert, Cert, Key}` in Go.
* **Custom error handling & skipping:** Implement `elasticsearch.SinkResponseHandler` (`OnInit`, `OnBeforeBulk`, `OnSuccess`, `OnError`, `OnAfterBulk`, plus `BatchItem.MarkSkipped()`). Remember that **without** a registered `SinkResponseHandler`, any bulk failure (after configured retries) **panics without acknowledging or committing** so DCP replays on restart (HTTP `401 Unauthorized` always panics immediately). See [Chapter 8](08_sink_response_handler_.md).

## 4. CBES Features Without a Direct YAML Toggle

Plan for these differences before cutover:

* **Elasticsearch ingest `pipeline` (`typeDefaults.pipeline`):** Set `index.default_pipeline` directly on the target Elasticsearch index template/settings.
* **Elastic Cloud ID (`[elasticsearch.elasticCloud]`):** Resolve the cluster's HTTPS URL and pass it in `elasticsearch.urls`.
* **AWS SigV4 (`[elasticsearch.aws]`):** Not built into the native `fasthttp` client; place a SigV4 signing proxy in front of the endpoint or use basic auth / VPC endpoint auth where supported.
* **Numeric counter wrapping (`docStructure.wrapCounters`):** Detect bare numeric payloads inside `Mapper` and wrap them as `{"value": <n>}` if your index relies on counter documents.
* **ES TLS certificates via YAML file paths:** `config.TLS.CaCert`, `Cert`, and `Key` are `yaml:"-"` byte slices — read them from disk in Go before calling `NewConnectorBuilder(cfg)`.

## 5. Checkpoint & Cutover Strategies

> **Important:** Java CBES and `go-dcp` store checkpoints using different document IDs and JSON schemas. **Always** give
> `go-dcp-elasticsearch` a distinct `dcp.group.name` (or a dedicated metadata scope/collection/bucket) during migration.

```mermaid
flowchart LR
    A["Choose Strategy"] --> B["A: Shadow Index + Alias Swap (Zero Risk)"]
    A --> C["B: Live / Timestamp Cutover"]
    A --> D["C: Exact vBucket Offset Handoff"]
    B --> E["Verify Counts & Latency"]
    C --> E
    D --> E
    E --> F["Stop Java CBES & Keep Rollback Ready"]
```

### Strategy A — Shadow Index & Alias Swap (Recommended)

Safest option when Elasticsearch can hold a parallel copy during backfill:

1. Create a new target index (`orders-v2`) with the same mappings/settings as `orders-v1`.
2. Deploy `go-dcp-elasticsearch` with `checkpoint.autoReset: earliest` and a new `dcp.group.name` pointing at `orders-v2` while Java CBES continues serving `orders-v1`.
3. Wait until `cbgo_total_lag_current` reaches `0` and document counts / sampled documents match `orders-v1`.
4. Atomically swap the read alias from `orders-v1` → `orders-v2`.
5. Pause/stop Java CBES (keep its checkpoint bucket untouched until the soak window completes), then retire `orders-v1`.

### Strategy B — Resume from `latest` or `timestamp`

Useful when targeting the **existing** index and re-indexing a short overlap window is acceptable (index/delete actions are idempotent for latest state):

1. Stop Java CBES and note the wall-clock timestamp a few minutes prior to shutdown (e.g. `2026-12-06T12:00:00Z`).
2. Start `go-dcp-elasticsearch` pointing at the existing index with:
   ```yaml
   checkpoint:
     autoReset: timestamp
     startTime: "2026-12-06T12:00:00Z"
   ```
   *(Or `checkpoint.autoReset: latest` if you only need mutations arriving after startup.)*
3. Monitor `cbgo_total_lag_current` and `cbgo_elasticsearch_connector_action_total_current{result="error"}`.

### Strategy C — Exact vBucket Offset Handoff (`initialOffsets`)

To avoid both a full backfill and scanning extra history:

1. Gracefully stop Java CBES and confirm its final checkpoints are flushed in `metadataBucket`.
2. Export each vBucket's `{vbUUID, seqNo, startSeqNo, endSeqNo}` from CBES's checkpoint documents in `metadataBucket`.
3. Supply them in `go-dcp-elasticsearch` with `checkpoint.autoReset: offsets` and `checkpoint.initialOffsets` (in YAML or Go struct, keyed by vBucket ID `0..1023`).
4. Start `go-dcp-elasticsearch` and verify streaming resumes immediately from those sequence numbers without replaying history. Once checkpoints are persisted by `go-dcp`, subsequent restarts automatically read the saved `go-dcp` checkpoints.

## 6. Observability & Resource Sizing

Update Prometheus scrape targets, dashboards, and alerts from CBES's Micrometer/Dropwizard names to `go-dcp` / `go-dcp-elasticsearch` metrics (default `http://<pod>:8080/metrics`; full table in [README.md](../README.md#metrics)):

* **Throughput & errors:** `rate(cbgo_elasticsearch_connector_action_total_current[5m])` (labels: `action_type`, `result`, `index_name`) and `rate(cbgo_elasticsearch_connector_bulk_request_total[5m])` (labels: `cluster`, `result`).
* **Tail latency (p95 / p99):** `histogram_quantile(0.99, rate(cbgo_elasticsearch_connector_bulk_request_duration_seconds_bucket[5m]))` and `cbgo_elasticsearch_connector_latency_seconds`.
* **Retries & backpressure:** `rate(cbgo_elasticsearch_connector_bulk_retry_total[5m])` (label: `reason` = `transport` | `status` | `item_status`) and `cbgo_elasticsearch_connector_bulk_in_flight_current`.
* **Skipped & conflict-ignored actions:** `rate(cbgo_elasticsearch_connector_action_skipped_total[5m])` and `rate(cbgo_elasticsearch_connector_action_conflict_ignored_total[5m])` (labels: `action_type`, `index_name`).
* **DCP lag & rebalances (from `go-dcp`):** `cbgo_total_lag_current`, `cbgo_lag_current`, `cbgo_rebalancing_current`, `cbgo_checkpoint_save_total`.

**Container sizing:** In 1M-document benchmarks (`batchSizeLimit: 1000`, `concurrentRequest: 4`), `go-dcp-elasticsearch` used ~`62 MiB` avg / `71 MiB` peak working-set memory and `0.53` CPU cores (compared to `~467–517 MiB` avg and `1.63–2.30` cores for Java CBES `4.4.17`). Start with comfortable memory headroom (e.g. `256–512 MiB` limit) and adjust upward if your documents are very large, `batchSizeLimit` / `batchByteSizeLimit` / `concurrentRequest` are raised, or `dcp.prefetch.enabled: true` is turned on.

## 7. Pre-Cutover Checklist & Common Pitfalls

* [ ] Every entry in `elasticsearch.urls` includes `http://` or `https://`.
* [ ] `elasticsearch.typeName` is **empty** for Elasticsearch `8.x` and `9.x` (`_type` only applies to `7.x`).
* [ ] If using rejection logs, **both** `elasticsearch.rejectionLog` config **and** `SetSinkResponseHandler(elasticsearch.NewRejectionLogSinkResponseHandler())` are configured.
* [ ] No key under `elasticsearch.clusters` is empty or named `"default"` (case-insensitive).
* [ ] `dcp.group.name` (or metadata bucket/collection) is isolated from any running Java CBES instance.
* [ ] `elasticsearch.retry.enabled: true` is set if you want automatic selective retries on `429` / `502` / `503` / `504` and transient connection drops.
* [ ] `elasticsearch.concurrentRequest` (default `4`) matches what your Elasticsearch cluster's `write` thread-pool queue can comfortably absorb (start at `2` if matching CBES defaults strictly).
* [ ] `rollbackMitigation.interval` is reviewed (`1s` default vs. CBES's `100ms`).
* [ ] Prometheus alerts and Grafana dashboards are updated to `cbgo_*` metrics (see [example/grafana](../example/grafana)).

Back to [Tutorial Index](index.md) or [README.md](../README.md).

[Next Chapter: External Versioning and Conflict Policies](10_concurrency_and_versioning_.md)
