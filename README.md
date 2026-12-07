# Go Dcp Elasticsearch [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-elasticsearch.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-elasticsearch) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-elasticsearch/badges/coverage.json)](https://github.com/Trendyol/go-dcp-elasticsearch/actions/workflows/build.yml) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-elasticsearch)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-elasticsearch) [![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-elasticsearch/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-elasticsearch)

Go implementation of
the [Elasticsearch Connect Couchbase](https://github.com/couchbase/couchbase-elasticsearch-connector).

**Go Dcp Elasticsearch** streams documents from Couchbase Database Change Protocol (DCP) using
[`go-dcp`](https://github.com/Trendyol/go-dcp) (`v1.4.3`, Go `1.26`) and writes them to Elasticsearch indexes in near
real-time. See the [tutorial docs](docs/index.md) for a chapter-by-chapter walkthrough, or the
[Java CBES migration guide](docs/09_migration_from_java_cbes_.md) if upgrading from the official Java connector.

## Features

* **Less resource usage** and **higher throughput** (see [Benchmarks](#benchmarks)).
* **Typed + batched by default (`go-dcp` `BatchConsumer`)** — every connector runs on `dcp.NewBatchDcp` (which runs
  `models.BatchConsumer` directly on top of `dcp.NewTypedDcp` in `go-dcp v1.4.2`), delivering owned arena-backed slices,
  strict FIFO flushing, incremental vBucket discard on rebalance, and at-least-once ordering (ES bulk succeeds before
  offset ack & checkpoint commit). Existing `SetMapper` / `DefaultMapper` code gets this automatically, and
  `SetBatchMapper` exposes the micro-batch directly on the same pipeline (see [Consumer modes](#consumer-modes)).
* **Custom routing** support (see [Chapter 2: Elasticsearch Action Document](docs/02_elasticsearch_action_document_.md)).
* **Update multiple documents** for a DCP event with automatic pre-append fan-out chunking by both `batchSizeLimit` and `batchByteSizeLimit` (a single action larger than `batchByteSizeLimit` still passes through in its own batch).
* **Handling different DCP events** — mutations (`Index`, `DocUpdate`, `ScriptUpdate`), deletions, and expirations.
* **Multiple Elasticsearch clusters** — route actions via `ClusterKey` (see [Multiple Elasticsearch clusters](#multiple-elasticsearch-clusters)).
* **Selective per-cluster bulk retries** — retry only retryable items/statuses and transient transport errors with
  exponential backoff and full jitter (see [Retryable bulk failures](#retryable-bulk-failures)).
* **Custom response hooks & rejection logging** — implement `SinkResponseHandler` (`OnInit`, `OnBeforeBulk`,
  `OnAfterBulk`, `OnSuccess`, `OnError`, plus `BatchItem.MarkSkipped()`) or use the built-in
  `RejectionLogSinkResponseHandler`.
* **Native `fasthttp` Elasticsearch client (v7.x–v9.x)** — zero `go-elasticsearch` dependency; built directly on
  `valyala/fasthttp` with round-robin multi-node pooling, dead-node exponential backoff/failover, `/_nodes/http` cluster
  auto-discovery, gzip request body compression, Basic Auth (including URL userinfo), and optional TLS / mTLS.
* **Structured logging & tracing** — configure `log/slog` via `SetLogger` and inspect per-event `event.ListenerTrace`.
* **Managing batch configurations** such as maximum batch size, batch bytes, batch ticker, and commit ticker durations.
* **Scale up and down** via `go-dcp` membership algorithms (Couchbase, Kubernetes HA, Kubernetes StatefulSet, Dynamic, or Static;
  see [`go-dcp` examples](https://github.com/Trendyol/go-dcp#examples)).
* **YAML `${ENV_VAR}` placeholder substitution** and struct-based configuration.

## Benchmarks

Re-evaluated end-to-end with **1,000,000** JSON documents (~180 B each, ~243.5 MB in Couchbase, 100% RAM-resident,
verified via Elasticsearch `_count` after `_refresh`) streaming from **Couchbase Server `7.6.5`** to single-node
**Elasticsearch `9.2.1`** (`1` shard, `0` replicas, `2 GiB` heap) over an isolated Docker bridge network on an
AMD Ryzen 9 7945HX host (8 vCPU). Each connector ran sequentially inside a capped container (`--cpus=4 --memory=2g`)
with a flushed `checkpoint` bucket and freshly created index, measured via cgroup v2 (`cpu.stat` and working-set memory
`memory.current - inactive_file`) and Elasticsearch `_stats/indexing` sampled every `1s`.

Both connectors use **per-request** bulk batch limits and **pipelined** concurrent HTTP requests (`concurrentRequest`
and CBES `concurrentRequests` each allow up to *N* full bulk requests in flight simultaneously while preserving
per-document write ordering and FIFO offset acknowledgment). Because their out-of-the-box defaults differ on both
concurrency and DCP rollback mitigation (`go-dcp` defaults to `rollbackMitigation.interval: 1s` vs. Java CBES `4.4.17`
`persistencePollingInterval = '100ms'`), the matrix below compares both **defaults** and **fully matched** pairs across
rollback-mitigation settings (`1s`, `100ms`, and disabled).

| Connector & Configuration (`batch` / `conc` / rollback mitigation) | Total Time (1M docs) | Avg / Peak Indexing Rate | Avg CPU Usage | Avg / Peak Memory |
|:---|:---:|:---:|:---:|:---:|
| **`go-dcp-elasticsearch` (default: `1000` / `c4` / `rm=1s`)** | **13.7s** | **73.1k / 108.5k /s** | **0.53 cores** | **62.2 / 71.1 MiB** |
| Java CBES `4.4.17` (matched: `1000` / `c4` / `rm=1s`) | 43.6s | 23.0k / 37.3k /s | 2.30 cores | 466.6 / 544.8 MiB |
| **`go-dcp-elasticsearch` (matched: `1000` / `c2` / `rm=100ms`)** | **17.6s** | **56.8k / 70.6k /s** | **0.60 cores** | **55.6 / 60.5 MiB** |
| Java CBES `4.4.17` (default: `1000` / `c2` / `rm=100ms`) | 65.4s | 15.3k / 21.1k /s | 1.63 cores | 516.9 / 536.3 MiB |
| **`go-dcp-elasticsearch` (matched: `1000` / `c2` / `rm=1s`)** | **17.6s** | **56.8k / 69.7k /s** | **0.44 cores** | **55.7 / 59.8 MiB** |
| Java CBES `4.4.17` (matched: `1000` / `c2` / `rm=1s`) | 93.0s | 10.8k / 17.3k /s | 1.06 cores | 469.1 / 524.2 MiB |
| **`go-dcp-elasticsearch` (matched: `1000` / `c2` / `rm=off`)** | **17.6s** | **56.8k / 69.6k /s** | **0.41 cores** | **57.1 / 63.1 MiB** |
| Java CBES `4.4.17` (matched: `1000` / `c2` / `rm=off`) | 69.5s | 14.4k / 20.9k /s | 1.48 cores | 443.2 / 475.4 MiB |

> **Larger batches:** Increasing `batchSizeLimit` to `2000` (`c4`, `rm=1s`) pushed `go-dcp-elasticsearch` to **`11.5s`**
> (**`87.2k /s` avg**, **`129.8k /s` peak**) at **`0.60` cores** and **`81.7 / 85.6 MiB`** working-set memory.
>
> **Rollback mitigation note:** Raising Java CBES `persistencePollingInterval` from `100ms` to `1s` lowers CBES CPU
> (`1.63` → `1.06` cores) but slows `1000 / c2` throughput (`65.4s` → `93.0s`) because `java-dcp-client` gates stream
> window releases on persistence polling ticks. Lowering `go-dcp`'s interval to `100ms` leaves throughput unchanged
> (`17.6s`) while adding `0.16` cores (`0.44` → `0.60` cores).

Key takeaways vs. Java Couchbase ES Connector `4.4.17` (JDK 17):

* **Default vs. default (`1k/c4, 1s` vs. `1k/c2, 100ms`):** **4.8× faster** end-to-end (`13.7s` vs. `65.4s`), **5.1×
  higher peak rate** (`108.5k` vs. `21.1k /s`), **3.1× lower CPU** (`0.53` vs. `1.63` cores), and **8.3× lower average
  memory** (`62.2` vs. `516.9 MiB`).
* **Matched `1000` / `c4` / `rm=1s`:** **3.2× faster** (`13.7s` vs. `43.6s`), **2.9× higher peak rate** (`108.5k` vs.
  `37.3k /s`), **4.3× lower CPU** (`0.53` vs. `2.30` cores), and **7.5× lower average memory** (`62.2` vs.
  `466.6 MiB`).
* **Matched `1000` / `c2` / `rm=100ms`:** **3.7× faster** (`17.6s` vs. `65.4s`), **3.3× higher peak rate** (`70.6k` vs.
  `21.1k /s`), **2.7× lower CPU** (`0.60` vs. `1.63` cores), and **9.3× lower average memory** (`55.6` vs.
  `516.9 MiB`).
* **Matched `1000` / `c2` / `rm=1s` & `rm=off`:** **5.3× faster** at `rm=1s` (`17.6s` vs. `93.0s`, **2.4× lower CPU**,
  **8.4× lower memory**) and **3.9× faster** with rollback mitigation disabled (`17.6s` vs. `69.5s`, **3.7× lower CPU**,
  **7.8× lower memory**).

![Benchmark comparison](./benchmark/comparison.png)

| Default Indexing Rate Timeline (`go-dcp-elasticsearch`) | Default Indexing Rate Timeline (Java Connector `4.4.17`) |
|:---:|:---:|
| ![go indexing rate](./benchmark/go.png) | ![java indexing rate](./benchmark/java.png) |

## Example

[Struct Config](example/struct-config/main.go)

```go
func mapper(event couchbase.Event) []document.ESActionDocument {
  if event.IsMutated {
    e := document.NewIndexAction(event.Key, event.Value, nil)
    return []document.ESActionDocument{e}
  }
  e := document.NewDeleteAction(event.Key, nil)
  return []document.ESActionDocument{e}
}

func main() {
  connector, err := dcpelasticsearch.NewConnectorBuilder(config.Config{
    Elasticsearch: config.Elasticsearch{
      CollectionIndexMapping: map[string]string{
        "_default": "indexname",
      },
      Urls: []string{"http://localhost:9200"},
    },
    Dcp: dcpConfig.Dcp{
      Username:   "user",
      Password:   "password",
      BucketName: "dcp-test",
      Hosts:      []string{"localhost:8091"},
      Dcp: dcpConfig.ExternalDcp{
        Group: dcpConfig.DCPGroup{
          Name: "groupName",
        },
      },
      Metadata: dcpConfig.Metadata{
        Config: map[string]string{
          "bucket":     "checkpoint-bucket-name",
          "scope":      "_default",
          "collection": "_default",
        },
        Type: "couchbase",
      },
    },
  }).
    SetMapper(mapper).
    Build()
  if err != nil {
    panic(err)
  }

  defer connector.Close()
  connector.Start()
}
```

More examples:

* [File Config](example/simple/main.go)
* [Default Mapper](example/default-mapper/main.go)
* [Partial Document Update (`DocUpdate`)](example/doc-update/main.go)
* [Script Update (`ScriptUpdate`)](example/script-update/main.go)
* [Multiple Elasticsearch Clusters & Retry](example/multi-cluster/main.go)
* [Custom `SinkResponseHandler`](example/simple-sink-response-handler/main.go)
* [Built-in `RejectionLogSinkResponseHandler`](example/simple-rejection-log-sink-response-handler/main.go)
* [Custom `slog` Logger](example/simple-logger/main.go)
* [Grafana & Prometheus](example/grafana)

## Consumer modes

The connector always runs on a single `dcp.NewBatchDcp` pipeline (`AutoAck: false`), which inside `go-dcp v1.4.2` wraps
`models.BatchConsumer` directly on top of `dcp.NewTypedDcp` — giving **both typed zero-boxing dispatch and contiguous
per-batch arena micro-batching by default** with no changes to existing Go code or YAML configs.

`ConnectorBuilder` supports two mutually exclusive mapper contracts (**last call wins** across `SetMapper` and
`SetBatchMapper`). `cfg.Dcp` is always cloned with `Checkpoint.Type = "manual"` *before* constructing the `go-dcp`
client, and offsets are acknowledged only after the corresponding Elasticsearch bulk request completes (or is handled
by `SinkResponseHandler`).

| Builder Method | Mapper Type | Best For |
|---|---|---|
| `SetMapper` *(default: `DefaultMapper`)* | `func(couchbase.Event) []document.ESActionDocument` | Standard per-event mapping with full `couchbase.Event` contract (`ListenerTrace`, `ElasticsearchClient`, owned `Key`/`Value` slices). |
| `SetBatchMapper` | `func(*models.Batch) [][]document.ESActionDocument` | Batch-level lookups or enrichment across a micro-batch. Outer slice entries map `1:1` to `batch.Items`; nil/empty entries or a shorter slice skip those items. |

```go
// Optional BatchMapper (runs on the same go-dcp BatchConsumer pipeline)
connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
  SetBatchMapper(func(batch *models.Batch) [][]document.ESActionDocument {
    out := make([][]document.ESActionDocument, len(batch.Items))
    for i := range batch.Items {
      item := &batch.Items[i]
      if item.Kind == models.BatchEventMutation {
        out[i] = []document.ESActionDocument{document.NewIndexAction(item.Key, item.Value, nil)}
      } else {
        out[i] = []document.ESActionDocument{document.NewDeleteAction(item.Key, nil)}
      }
    }
    return out
  }).
  Build()
```

## Configuration

`NewConnectorBuilder` accepts a YAML file path (`string`, supporting `${ENV_VAR}` replacement when the environment
variable is set), a `config.Config` value, or a `*config.Config` pointer.

### Dcp Configuration

Check out [`go-dcp`](https://github.com/Trendyol/go-dcp#configuration).

> Note: `checkpoint.type` accepts `""`, `"manual"`, or `"auto"` (any other value fails `Build()`). `"auto"` logs a
> warning and is always overridden to `"manual"` internally so checkpoints advance only after Elasticsearch bulk
> processing completes. `go-dcp`'s default `dcp.bufferSize` (`4mb`), `dcp.connectionBufferSize` (`1mb`), and
> `dcp.prefetch.enabled` (`false`) are kept lean by default; for high-latency WAN links or CPU-heavy custom mappers you
> can opt into `dcp.prefetch.enabled: true` directly in your YAML config.

### Elasticsearch Specific Configuration

| Variable                                    | Type              | Required | Default           | Description |
|---------------------------------------------|-------------------|----------|-------------------|-------------|
| `elasticsearch.collectionIndexMapping`      | map[string]string | yes*     |                   | Maps Couchbase collection names to target Elasticsearch index names. *May be omitted for actions whose `IndexName` is set explicitly via `New*ActionWithIndexName`. |
| `elasticsearch.urls`                        | []string          | yes      |                   | Elasticsearch connection URLs (credentials in URLs are redacted in startup logs). |
| `elasticsearch.username`                    | string            | no       |                   | Basic auth username for Elasticsearch. |
| `elasticsearch.password`                    | string            | no       |                   | Basic auth password for Elasticsearch (masked in startup logs). |
| `elasticsearch.typeName`                    | string            | no       |                   | Optional Elasticsearch document `_type` name (ES 7.x only; removed in ES 8.x/9.x — leave empty for ES 8/9). |
| `elasticsearch.batchSizeLimit`              | int               | no       | `1000`            | Maximum event/action count per bulk request before flushing (matches CBES `actions`, bounded by `batchByteSizeLimit`; also chunks single-event fan-out actions). |
| `elasticsearch.batchTickerDuration`         | time.Duration     | no       | `1s`              | Maximum wait duration before flushing a partially filled batch. |
| `elasticsearch.batchCommitTickerDuration`   | *time.Duration    | no       | `5s`              | Periodic asynchronous checkpoint commit interval (set `0s` explicitly to commit synchronously after every flushed batch). Pending commits are always force-flushed on rebalance start and stream stop. |
| `elasticsearch.batchByteSizeLimit`          | int, string       | no       | `10mb`            | Maximum batch byte size before flushing (e.g. `10mb` or integer bytes). |
| `elasticsearch.maxConnsPerHost`             | *int              | no       | `512`             | Maximum concurrent connections per Elasticsearch host (`fasthttp.DefaultMaxConnsPerHost`). |
| `elasticsearch.maxIdleConnDuration`         | *time.Duration    | no       | `10s`             | Duration after which idle keep-alive connections are closed (`fasthttp.DefaultMaxIdleConnDuration`). |
| `elasticsearch.readTimeout`                 | *time.Duration    | no       | `30s`             | Per-request socket read timeout (positive duration). |
| `elasticsearch.writeTimeout`                | *time.Duration    | no       | `30s`             | Per-request socket write timeout (positive duration). |
| `elasticsearch.dialTimeout`                 | *time.Duration    | no       | `5s`              | Dual-stack TCP dial timeout (positive duration). |
| `elasticsearch.maxConnWaitTimeout`          | *time.Duration    | no       | `5s`              | Max wait for a free connection slot before returning `fasthttp.ErrNoFreeConns` (positive duration). |
| `elasticsearch.maxResponseBodySize`         | *int              | no       | `64 MiB`          | Maximum response body size in bytes (also bounds gzip decompression expansion; must be `< math.MaxInt`). |
| `elasticsearch.compressionEnabled`          | boolean           | no       | `false`           | Enables gzip request body compression (trades CPU for lower network bandwidth). |
| `elasticsearch.concurrentRequest`           | int               | no       | `4`               | Maximum number of concurrent pipelined in-flight bulk requests (matches CBES `concurrentRequests`). Each request carries up to full `batchSizeLimit` / `batchByteSizeLimit`, with per-document key conflict waiting and strict FIFO offset acknowledgment. Set `1` for synchronous execution. |
| `elasticsearch.disableDiscoverNodesOnStart` | boolean           | no       | `false`           | Disables cluster node discovery when initializing the Elasticsearch client. |
| `elasticsearch.discoverNodesInterval`       | *time.Duration    | no       | `5m`              | Interval for periodic Elasticsearch cluster node discovery with `+0..10%` jitter (`0s` disables polling; negative values are rejected). |
| `elasticsearch.rejectionLog.index`          | string            | no       | `cbes-rejects`    | Target index name used by `RejectionLogSinkResponseHandler` (created automatically if missing). |
| `elasticsearch.rejectionLog.includeSource`  | boolean           | no       | `false`           | Includes the rejected action's `Source` payload in rejection log documents. |
| `elasticsearch.rejectionLog.targetCluster`  | string            | no       | `""` (default)    | Cluster key used by `RejectionLogSinkResponseHandler` to write rejection logs (empty or `"default"` targets the primary cluster). |
| `elasticsearch.maxRetries`                  | int               | no       | `math.MaxInt`     | Maximum retry count for the client's `502`/`503`/`504` & transport-error failover loop (and `io.ErrUnexpectedEOF` per bulk request) when `retry.enabled` is `false`. |
| `elasticsearch.maxIdemponentCallAttempts`   | int               | no       | `1`               | Passed to `fasthttp.Client.MaxIdemponentCallAttempts` (defaults to `1` when zero). |
| `elasticsearch.retry.enabled`               | boolean           | no       | `false`           | Enables the selective bulk retry layer that re-submits only retryable items. Disabled by default. |
| `elasticsearch.retry.maxRetries`            | int               | no       | `3`               | Maximum retry attempts for retryable failures before falling through to `OnError`/panic. |
| `elasticsearch.retry.retryOnStatus`         | []int             | no       | `[429,502,503,504]` | HTTP status codes treated as retryable (both per-item and whole-response). All other statuses are terminal. |
| `elasticsearch.retry.initialInterval`       | time.Duration     | no       | `200ms`           | Initial backoff before the first retry; grows exponentially with full jitter. |
| `elasticsearch.retry.maxInterval`           | time.Duration     | no       | `5s`              | Upper bound on backoff duration between retries. |
| `elasticsearch.clusters`                    | map[string]object | no       |                   | Optional named Elasticsearch clusters (`urls`, auth, transport timeouts, `collectionIndexMapping`, `retry`, `tls`, discovery, `maxRetries`). Batching limits (`batchSizeLimit`, `batchByteSizeLimit`, `batchTickerDuration`, `batchCommitTickerDuration`, `concurrentRequest`) and `typeName` are read from the root `elasticsearch` block. Route actions via `ESActionDocument.ClusterKey`; `"default"` (case-insensitive) is reserved and rejected. |
| `elasticsearch.tls.skipVerify`              | boolean           | no       | `false`           | Skips TLS certificate verification (`InsecureSkipVerify`). Use only in dev environments. |
| `TLS.CaCert` *(Go struct only)*             | `[]byte`          | no       |                   | PEM-encoded CA certificate bytes (`yaml:"-"`, must be populated in Go via `config.Config`). |
| `TLS.Cert` *(Go struct only)*               | `[]byte`          | no       |                   | PEM-encoded client certificate bytes for mTLS (`yaml:"-"`, paired with `TLS.Key`, Go struct only). |
| `TLS.Key` *(Go struct only)*                | `[]byte`          | no       |                   | PEM-encoded client private key bytes for mTLS (`yaml:"-"`, paired with `TLS.Cert`, Go struct only). |

## Multiple Elasticsearch clusters

The primary block under `elasticsearch` is the **default** cluster (empty `ClusterKey`). Optional `elasticsearch.clusters`
defines named clusters with the same shape as the root block (at minimum `urls`; use `collectionIndexMapping` per cluster
when resolving index names from Couchbase collections).

In your mapper, set **`ClusterKey`** on each `document.ESActionDocument` to a name from `elasticsearch.clusters`.
Leave it empty to use the default cluster. Whitespace is trimmed and the reserved name `default` (case-insensitive) is
normalized to `""` (the primary cluster). During a flush, items are partitioned by cluster key and sent concurrently.

Example: [example/multi-cluster/main.go](example/multi-cluster/main.go)

## Retryable bulk failures

By default a failing bulk request is surfaced to the registered `SinkResponseHandler`, or — when none is registered —
the connector logs the error and panics (without acknowledging the batch, preserving DCP replay). HTTP `401 Unauthorized`
always panics immediately.

Enabling `elasticsearch.retry` adds an optional layer that re-submits **only the retryable items** of a failed bulk
request — both transient transport errors (`io.ErrUnexpectedEOF`, `io.EOF`, `fasthttp.ErrConnectionClosed`,
`fasthttp.ErrNoFreeConns`, `fasthttp.ErrDialTimeout`, `fasthttp.ErrTLSHandshakeTimeout`, `fasthttp.ErrTimeout`, timeout
errors, and unwrapped `net.Error`)
and configurable per-item / whole-response HTTP statuses (default `[429, 502, 503, 504]`) — with exponential backoff and
full jitter. Terminal failures (e.g., `4xx` validation errors) are not retried. After `maxRetries` is exhausted,
remaining failures are finalized once per item through `OnError` (or panic when no handler is registered).

> **Latency note:** Backoff sleeps occupy the active pipeline slot (delaying FIFO acknowledgment of subsequent batches
> and any overlapping document keys) — or hold `flushLock` when `concurrentRequest <= 1` — so an unhealthy cluster can
> delay completion of a request by up to roughly `maxInterval * maxRetries`.

Retry is configured **per cluster**: the block under `elasticsearch` applies to the default cluster, and each named
cluster under `elasticsearch.clusters` may declare its own `retry` block. A named cluster that omits `retry` **inherits
a copy of the default cluster's** resolved retry settings. A transient failure is retried only against the cluster that
produced it.

When retry is enabled on a cluster, client-level retries are disabled only on bulk endpoints (`Bulk`, `BulkWithContext`,
and `BulkSlices`; `BulkSlicesOnce` is always single-attempt) for that cluster so selective bulk retry/backoff behavior is
governed in one place, while non-bulk calls sharing the client (such as `RejectionLogSinkResponseHandler` or mapper
lookups) retain client retry and failover semantics.

```yaml
elasticsearch:
  urls: [ "http://localhost:9200" ]
  retry:
    enabled: true
    maxRetries: 3
    retryOnStatus: [429, 502, 503, 504]
    initialInterval: 200ms
    maxInterval: 5s
  clusters:
    analytics:
      urls: [ "http://localhost:9201" ]
      # no retry block -> inherits the default cluster's retry settings
```

## Exposed metrics

| Metric Name                                                          | Description | Labels | Value Type |
|----------------------------------------------------------------------|-------------|--------|------------|
| `cbgo_elasticsearch_connector_latency_ms_current`                    | Latest end-to-end latency in milliseconds from the batch's latest non-zero Couchbase `EventTime` to Elasticsearch bulk completion (clamped `>= 0`). | N/A | Gauge |
| `cbgo_elasticsearch_connector_latency_seconds`                       | Lock-free histogram of end-to-end connector latency from Couchbase `EventTime` to Elasticsearch bulk completion in seconds (`1ms`–`60s` buckets). | N/A | Histogram |
| `cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current` | Duration in milliseconds of the latest non-empty Elasticsearch bulk flush (across all cluster partitions). | N/A | Gauge |
| `cbgo_elasticsearch_connector_bulk_request_duration_seconds`         | Lock-free histogram of Elasticsearch bulk flush duration in seconds (`1ms`–`60s` buckets). | N/A | Histogram |
| `cbgo_elasticsearch_connector_bulk_request_size_current`             | Non-skipped action count sent in the latest Elasticsearch bulk flush. | N/A | Gauge |
| `cbgo_elasticsearch_connector_bulk_request_byte_size_current`        | Encoded NDJSON bulk payload byte size sent in the latest Elasticsearch bulk flush. | N/A | Gauge |
| `cbgo_elasticsearch_connector_bulk_request_total`                    | Total Elasticsearch bulk partition requests completed (final outcome after any retries). | `cluster` (`default` or named cluster key), `result` (`success` or `error`) | Counter |
| `cbgo_elasticsearch_connector_bulk_retry_total`                      | Total Elasticsearch bulk retry attempts scheduled. | `reason` (`transport`, `status`, or `item_status`) | Counter |
| `cbgo_elasticsearch_connector_bulk_in_flight_current`                | Current number of Elasticsearch bulk flushes in flight (`0..concurrentRequest`). | N/A | Gauge |
| `cbgo_elasticsearch_connector_action_total_current`                  | Total Elasticsearch actions processed. | `action_type` (`index` for `Index`/`DocUpdate`/`ScriptUpdate`, or `delete` for `Delete`), `result` (`success` or `error`), `index_name` | Counter |
| `cbgo_elasticsearch_connector_action_skipped_total`                  | Total Elasticsearch actions skipped via `BatchItem.MarkSkipped()` in `OnBeforeBulk`. | N/A | Counter |

All DCP-related metrics from [`go-dcp`](https://github.com/Trendyol/go-dcp#exposed-metrics) are automatically registered
alongside the connector metrics, and process-global `prometheus.DefaultGatherer` metrics (e.g., `promauto.New*`) are
merged once per scrape with duplicate family names skipped. Additional per-instance collectors (automatically labeled
with `bucket`/`group`/`metric.labels`) can be attached via `SetMetricCollectors(...)`.

## Grafana Metric Dashboard

[Grafana & Prometheus Example](example/grafana)

## Contributing

Go Dcp Elasticsearch is always open for direct contributions. For more information please check
our [Contribution Guideline document](./CONTRIBUTING.md).

## License

Released under the [MIT License](LICENSE).
