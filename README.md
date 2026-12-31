# Go Dcp Elasticsearch

[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/Trendyol/go-dcp-elasticsearch/badge)](https://scorecard.dev/viewer/?uri=github.com/Trendyol/go-dcp-elasticsearch) [![Coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Trendyol/go-dcp-elasticsearch/badges/coverage.json)](https://github.com/Trendyol/go-dcp-elasticsearch/actions/workflows/build.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/Trendyol/go-dcp-elasticsearch.svg)](https://pkg.go.dev/github.com/Trendyol/go-dcp-elasticsearch) [![Go Report Card](https://goreportcard.com/badge/github.com/Trendyol/go-dcp-elasticsearch)](https://goreportcard.com/report/github.com/Trendyol/go-dcp-elasticsearch)

Go alternative to [Elasticsearch Connect Couchbase](https://github.com/couchbase/couchbase-elasticsearch-connector), powered by [go-dcp](https://github.com/Trendyol/go-dcp) (`BatchConsumer`, at-least-once checkpoints).

See the [docs](docs/index.md) for a walkthrough or the [Java CBES migration guide](docs/09_migration_from_java_cbes_.md) when migrating from the Java connector.

## Features

* **Higher throughput, lower CPU & memory** (see [Benchmarks](#benchmarks)).
* **Pipelined concurrent bulk requests** (`concurrentRequest: 4`) preserving per-document ordering and FIFO offset acknowledgment.
* **Native `fasthttp` client (ES 7.x–9.x)**: multi-node round-robin pooling, failover, `/_nodes/http` auto-discovery, gzip compression, Basic Auth, and TLS/mTLS.
* **Flexible actions & external versioning**: `Index`, `DocUpdate`, `ScriptUpdate`, `Delete`, expirations, external versioning (`external` / `external_gte`, including Couchbase `CAS` conversion), configurable `409` conflict policies (`strict` / `ignore_external`), custom routing, fan-out chunking, and per-event `SetMapper` or batch-level `SetBatchMapper`.
* **Multiple clusters**: route actions across named Elasticsearch clusters via `ClusterKey`.
* **Selective retries & hooks**: per-cluster jittered retries for retryable items/statuses (`elasticsearch.retry.*`), `SinkResponseHandler` hooks, and built-in `RejectionLogSinkResponseHandler`.
* **Horizontal scaling & observability**: all `go-dcp` membership algorithms, `log/slog` logging, tracing, YAML `${ENV_VAR}` expansion, and Prometheus metrics on `/metrics`.

> **Using external versioning?** Read the [operational risks and mitigations](docs/10_concurrency_and_versioning_.md#before-you-enable-operational-risks--mitigations) first. External versioning is opt-in per mapper/connector. Existing constructors and keyed struct literals remain source-compatible, and unversioned actions keep their default behavior (users of positional struct literals should see the [upgrade notes](docs/10_concurrency_and_versioning_.md#4-pipelined-ordering--compatibility-notes)). In short: duplicate DCP replay (pod restart/rebalance) can produce normal `409`s, and `strict` policy without a `SinkResponseHandler` can put the connector into a replay loop; choose `ignore_external` when replays or multiple writers are expected.

## Benchmarks

**1,000,000** JSON docs (~180 B each, 100% RAM-resident), Couchbase `7.6.5` → Elasticsearch `9.2.1` (1 shard, 0 replicas, 2 GiB heap) inside `--cpus=4 --memory=2g` containers on Ryzen 9 7945HX (8 vCPU).

| Connector (`batch` / `conc` / rollback mitigation) | Total Time | Avg / Peak Rate | Avg CPU | Avg / Peak Mem |
|:---|:---:|:---:|:---:|:---:|
| **`go-dcp-elasticsearch` default (`1000` / `c4` / `1s`)** | **13.7s** | **73.1k / 108.5k /s** | **0.53 cores** | **62.2 / 71.1 MiB** |
| Java CBES `4.4.17` matched (`1000` / `c4` / `1s`) | 43.6s | 23.0k / 37.3k /s | 2.30 cores | 466.6 / 544.8 MiB |
| **`go-dcp-elasticsearch` matched (`1000` / `c2` / `100ms`)** | **17.6s** | **56.8k / 70.6k /s** | **0.60 cores** | **55.6 / 60.5 MiB** |
| Java CBES `4.4.17` default (`1000` / `c2` / `100ms`) | 65.4s | 15.3k / 21.1k /s | 1.63 cores | 516.9 / 536.3 MiB |

Default vs. default: **4.8× faster**, **3.1× lower CPU**, **8.3× lower avg memory**. With `batchSizeLimit: 2000` (`c4`, `1s`), `go-dcp-elasticsearch` finishes in **11.5s** (**87.2k / 129.8k /s**).

<details>
<summary>Full matrix & timeline charts</summary>

| Connector (`batch` / `conc` / rollback mitigation) | Total Time | Avg / Peak Rate | Avg CPU | Avg / Peak Mem |
|:---|:---:|:---:|:---:|:---:|
| `go-dcp-elasticsearch` (`1000` / `c2` / `1s`) | 17.6s | 56.8k / 69.7k /s | 0.44 cores | 55.7 / 59.8 MiB |
| Java CBES `4.4.17` (`1000` / `c2` / `1s`) | 93.0s | 10.8k / 17.3k /s | 1.06 cores | 469.1 / 524.2 MiB |
| `go-dcp-elasticsearch` (`1000` / `c2` / `off`) | 17.6s | 56.8k / 69.6k /s | 0.41 cores | 57.1 / 63.1 MiB |
| Java CBES `4.4.17` (`1000` / `c2` / `off`) | 69.5s | 14.4k / 20.9k /s | 1.48 cores | 443.2 / 475.4 MiB |

![Benchmark comparison](./benchmark/comparison.png)

| `go-dcp-elasticsearch` | Java Connector `4.4.17` |
|:---:|:---:|
| ![go indexing rate](./benchmark/go.png) | ![java indexing rate](./benchmark/java.png) |

</details>

## Quick Start

```go
func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
}

func main() {
	c, err := dcpelasticsearch.NewConnectorBuilder("config.yml").SetMapper(mapper).Build() // omit SetMapper to use DefaultMapper
	if err != nil {
		panic(err)
	}
	defer c.Close()
	c.Start()
}
```

Examples: [Struct Config](example/struct-config/main.go) · [File Config](example/simple/main.go) · [Default Mapper](example/default-mapper/main.go) · [DocUpdate](example/doc-update/main.go) · [ScriptUpdate](example/script-update/main.go) · [Multi-Cluster & Retry](example/multi-cluster/main.go) · [SinkResponseHandler](example/simple-sink-response-handler/main.go) · [Rejection Log Handler](example/simple-rejection-log-sink-response-handler/main.go) · [Custom Logger](example/simple-logger/main.go) · [Grafana & Prometheus](example/grafana)

> Use `SetBatchMapper(func(*models.Batch) [][]document.ESActionDocument)` instead of `SetMapper` when doing batch-level lookups (last call wins).

## External Versioning Usage Note

* **Use full-document actions with a version.** Emit `Index` for mutations and `Delete` for deletions/expirations, each with `.WithExternalVersionFromCAS(event.Cas)` (or `.WithExternalVersion(revision)`). `DefaultMapper` does not attach versions. Note that stale-write `409` protection against deleted/expired documents holds only while Elasticsearch retains the delete tombstone (`index.gc_deletes`, default `60s`).
* **Accept equal versions only when intended.** `.WithExternalGTEVersionFromCAS(event.Cas)` or `.WithExternalGTEVersion(revision)` lets an equal version overwrite, delete or recreate a document. Use deterministic actions for each key and version. Older versions still produce `409`.
* **Choose the conflict policy.** Set `elasticsearch.versionConflictPolicy: ignore_external` when stale or duplicate writes are expected (for example, multiple connectors or DCP replay) so per-item `409 version_conflict_engine_exception` errors on external-versioned `Index` / `Delete` actions are ignored and acknowledged (unless overridden per action with `ConflictPolicyStrict`); the default is `strict`.
* **Do not combine with `DocUpdate` / `ScriptUpdate`.** Elasticsearch rejects `version` / `version_type` on bulk `update` actions; the connector rejects that combination locally (routing it to `SinkResponseHandler.OnError` — and `cbes-rejects` when `RejectionLogSinkResponseHandler` is installed — or failing-stop without acknowledging when no handler is installed). Use full-document `Index` when CAS ordering is required.
* **Multi-connector event filtering & DCP deduplication.** Couchbase DCP can coalesce rapid consecutive updates to the same key into a single latest-state event (unless Magma Change History is enabled). If you split traffic across fast/slow connectors by inspecting a single "last change reason" field, every connector must still emit the **complete document** (otherwise fields are lost) and an overwritten tag can route an earlier change through whichever connector owns the latest tag (deferring it to that connector's lag, or dropping it altogether if neither connector matches).

```go
func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{
			document.NewIndexAction(event.Key, event.Value, nil).WithExternalVersionFromCAS(event.Cas),
		}
	}
	if event.IsDeleted || event.IsExpired {
		return []document.ESActionDocument{
			document.NewDeleteAction(event.Key, nil).WithExternalVersionFromCAS(event.Cas),
		}
	}
	return nil
}
```

```yaml
elasticsearch:
  versionConflictPolicy: ignore_external
```

See [Chapter 10: External Versioning and Conflict Policies](docs/10_concurrency_and_versioning_.md) for details.

## Configuration

### Parallel batch mapping

```yaml
dcp:
  batch:
    parallel:
      enabled: true
      workers: 0
```

Disabled by default. Zero selects GOMAXPROCS (up to 1024); one keeps sequential mapping.
`SetMapper` callbacks can overlap even for the same key. Use independent, concurrency-safe
mappers and return owned results. The connector passes results to the sink in input order
and retains the existing acknowledgment policy. Mapping buffers one batch of results;
measure CPU and memory before enabling it for lightweight workloads.
`SetBatchMapper` still receives one whole batch. Use `models.MapBatch(batch, 0, fn)` or
`batch.ForEachParallel(0, fn)` there to opt into the configured limit.

See [go-dcp configuration](https://github.com/Trendyol/go-dcp#configuration) for DCP settings. YAML files support `${ENV_VAR}` expansion. `checkpoint.type` defaults to `"auto"` (periodic saves via `go-dcp`'s `checkpoint.interval`, default `60s`, plus rebalance and shutdown saves); set `checkpoint.type: manual` to commit synchronously after every flushed batch. Unset `dcp.config.priority` defaults to `"high"`.

### Elasticsearch (`elasticsearch.*`)

| Key | Type | Default | Description |
|:---|:---|:---|:---|
| `urls` | []string | *(required)* | Elasticsearch node URLs (embedded credentials redacted in logs). |
| `collectionIndexMapping` | map[string]string | *(required\*)* | Maps collection names to indexes (\*optional with `New*ActionWithIndexName`). |
| `username` / `password` | string | | Basic Auth credentials (`password` masked in logs). |
| `typeName` | string | | Document `_type` (ES 7.x only; leave empty for ES 8/9). |
| `batchSizeLimit` | int | `1000` | Max actions per bulk request. |
| `batchByteSizeLimit` | int / string | `10mb` | Max byte size per bulk request. |
| `batchTickerDuration` | duration | `1s` | Max wait before flushing a partial batch. |
| `concurrentRequest` | int | `4` | Max in-flight bulk requests (`1` = synchronous). |
| `compressionEnabled` | bool | `false` | Enable gzip request body compression. |
| `maxConnsPerHost` | *int | `512` | Max concurrent connections per node. |
| `maxIdleConnDuration` | *duration | `10s` | Idle keep-alive connection TTL. |
| `readTimeout` / `writeTimeout` | *duration | `30s` / `30s` | Per-request socket timeouts. |
| `dialTimeout` / `maxConnWaitTimeout` | *duration | `5s` / `5s` | TCP dial and pool slot wait timeouts. |
| `maxResponseBodySize` | *int | `64 MiB` | Max response body size (also bounds gzip expansion). |
| `disableDiscoverNodesOnStart` | bool | `false` | Disable initial `/_nodes/http` discovery. |
| `discoverNodesInterval` | *duration | `5m` | Periodic node discovery interval (`0s` disables polling). |
| `maxRetries` | int | `math.MaxInt` | Client failover retry limit when `retry.enabled` is `false`. |
| `maxIdemponentCallAttempts` | int | `1` | `fasthttp.Client.MaxIdemponentCallAttempts`. |
| `versionConflictPolicy` | string | `strict` | `409` policy for external-versioned actions (`strict` \| `ignore_external`); inherited by `clusters` unless overridden. |
| `retry.enabled` | bool | `false` | Re-submit only retryable items/statuses with jittered backoff. |
| `retry.maxRetries` | int | `3` | Max selective retry attempts before `OnError`/panic. |
| `retry.retryOnStatus` | []int | `[429,502,503,504]` | Retryable HTTP status codes (401 always panics). |
| `retry.initialInterval` / `maxInterval` | duration | `200ms` / `5s` | Selective retry backoff bounds. |
| `rejectionLog.index` | string | `cbes-rejects` | Target index for `RejectionLogSinkResponseHandler`. |
| `rejectionLog.includeSource` | bool | `false` | Include rejected action payload in rejection log docs. |
| `rejectionLog.targetCluster` | string | `""` (default) | Cluster key for rejection log writes. |
| `clusters` | map[string]object | | Named secondary clusters (same schema minus root batch limits; inherit `retry` and `versionConflictPolicy` unless overridden). Route via `ESActionDocument.ClusterKey`. |
| `tls.skipVerify` | bool | `false` | Skip TLS cert verification (dev only). Go struct also accepts PEM `TLS.CaCert`, `TLS.Cert`, `TLS.Key`. |

## Metrics

All `go-dcp` metrics ([reference](https://github.com/Trendyol/go-dcp#exposed-metrics)) and `prometheus.DefaultGatherer` are exposed automatically on `/metrics`. See [example/grafana](example/grafana) for dashboards.

| Metric | Type | Labels | Description |
|:---|:---|:---|:---|
| `cbgo_elasticsearch_connector_latency_ms_current` | Gauge | — | Latest event-to-bulk latency (ms). |
| `cbgo_elasticsearch_connector_latency_seconds` | Histogram | — | Event-to-bulk latency (s). |
| `cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current` | Gauge | — | Latest bulk flush duration (ms). |
| `cbgo_elasticsearch_connector_bulk_request_duration_seconds` | Histogram | — | Bulk flush duration (s). |
| `cbgo_elasticsearch_connector_bulk_request_size_current` | Gauge | — | Actions in the latest bulk flush. |
| `cbgo_elasticsearch_connector_bulk_request_byte_size_current` | Gauge | — | NDJSON bytes in the latest bulk flush. |
| `cbgo_elasticsearch_connector_bulk_in_flight_current` | Gauge | — | In-flight bulk flushes. |
| `cbgo_elasticsearch_connector_bulk_request_total` | Counter | `cluster`, `result` | Completed bulk partition requests (`success`, `error`). |
| `cbgo_elasticsearch_connector_bulk_retry_total` | Counter | `reason` | Retry attempts (`transport`, `status`, `item_status`). |
| `cbgo_elasticsearch_connector_action_total_current` | Counter | `action_type`, `result`, `index_name` | Processed actions (`index`, `delete`). |
| `cbgo_elasticsearch_connector_action_skipped_total` | Counter | — | Actions skipped via `BatchItem.MarkSkipped()`. |
| `cbgo_elasticsearch_connector_action_conflict_ignored_total` | Counter | `action_type`, `index_name` | Actions whose `409` version conflicts were ignored by policy (`index`, `delete`). |

## Security · Contributing · License

See [SECURITY.md](SECURITY.md) and [CONTRIBUTING.md](CONTRIBUTING.md). Released under the [MIT License](LICENSE).
