# Chapter 3: Connector

The **Connector** (`connector.go`) is the central orchestrator of `go-dcp-elasticsearch`. It wires together
configuration loading, the `go-dcp` (`v1.4.2`) client, Elasticsearch client(s) for default and named clusters,
Prometheus metrics, the mapper, the [Bulk Processor](06_bulk_processor_.md), rebalance/shutdown event handlers, and any
optional [Sink Response Handler](08_sink_response_handler_.md).

## Public Interface

```go
type Connector interface {
	Start()
	Close()
	GetDcpClient() dcpCouchbase.Client
}
```

* `Start()` refreshes the `tracing.TracerComponent` and calls `dcp.Start()` (**blocks** until shutdown or finite-stream
  completion). On return, its `defer` closes `bulk` and all Elasticsearch clients idempotently, stops the shutdown drain
  timer, and re-panics any latched non-cancellation fatal bulk error (so finite mode cannot exit cleanly after failed writes).
* `Close()` arms the bounded `15s` `shutdownDrainTimeout` timer (canceling in-flight bulk HTTP calls and closing ES
  clients if Elasticsearch is unreachable with `maxRetries = math.MaxInt`), calls `dcp.Close()`, calls `bulk.Close()`
  (idempotent via `sync.Once`), and closes every configured Elasticsearch
  `client.Client` (stopping background node-discovery goroutines and active/idle connections). The same `15s` drain
  timer is also armed automatically when `go-dcp` initiates shutdown internally (e.g. `SIGTERM`/`SIGINT`/`SIGABRT` or
  healthcheck failure) via a `Close()`-enabled metric collector wrapper.
* `GetDcpClient()` exposes the underlying `go-dcp` Couchbase client.

## `ConnectorBuilder` API

```go
dcpelasticsearch.NewConnectorBuilder(config any) *ConnectorBuilder
```

`config` may be a YAML file path (`string`), a `config.Config` value, or a `*config.Config` pointer. By default,
`mapper` is set to `DefaultMapper`.

Available builder methods:

* `SetMapper(mapper Mapper)` — sets the per-event `couchbase.Event` mapper (runs on `dcp.NewBatchDcp`).
* `SetBatchMapper(mapper BatchMapper)` — sets the batch-level `*models.Batch` mapper (runs on the same `dcp.NewBatchDcp` pipeline).
* `SetLogger(l *slog.Logger)` — defers `logger.Set(l)` into `go-dcp`'s `NewBatchDcpWithLogger` constructor so the global
  logger is only mutated after config validation succeeds.
* `SetMetricCollectors(collectors ...prometheus.Collector)` — appends custom Prometheus collectors registered on the
  `go-dcp` client alongside the built-in connector collector (`metric.NewMetricCollector`).
* `SetSinkResponseHandler(handler elasticsearch.SinkResponseHandler)` — registers bulk/per-item response callbacks.
* `Build() (Connector, error)` — validates config, creates clients and bulk processor, and returns the `Connector`.

> **Mutual exclusion (last call wins):** `SetMapper` and `SetBatchMapper` each clear the other field. Calling `Build()`
> with both `nil` (for example `SetMapper(nil)`) returns `"mapper cannot be nil"`.

### Quick Example (`example/default-mapper/main.go`)

```go
package main

import (
	"github.com/Trendyol/go-dcp-elasticsearch"
)

func main() {
	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start() // blocks until stopped or finite stream ends
}
```

## What `Build()` (`newConnector`) Does

1. Loads config via `newConfig` (file path with AST-safe `${ENV_VAR}` expansion, value, or deep-cloned pointer; `(*config.Config)(nil)` returns `"config cannot be nil"`).
2. Verifies a mapper (`Mapper` or `BatchMapper`) is configured.
3. Calls `cfg.NormalizeElasticsearchClusterKeys()` (rejecting empty/reserved `"default"` or duplicate normalized keys), `cfg.ApplyDefaults()` (propagating deep-cloned default `Retry` settings to named clusters that omit `retry`), and `cfg.Validate()` (enforcing bounds on batch limits, timeouts, `maxResponseBodySize`, `retry`, mTLS cert/key pairs, seed URLs with no mixed `http`/`https` or query/fragment, `rejectionLog.index`, and `collectionIndexMapping`).
4. Parses `batchByteSizeLimit` via `config.ParseBatchByteSizeLimit`, validates and normalizes `cfg.Dcp.Checkpoint.Type` (accepting `""`, `"auto"`, or `"manual"`, case-insensitive and trimmed, defaulting `""` to `"auto"` with `go-dcp`'s native `checkpoint.interval` default of `60s`, and rejecting any other value), and clones `cfg.Dcp` before constructing the `go-dcp` client.
5. Constructs the `go-dcp` client (`newDcpClient`) via `dcp.NewBatchDcp` / `dcp.NewBatchDcpWithLogger` (which wraps
   `models.BatchConsumer` directly on `dcp.NewTypedDcp` inside `go-dcp`) with:
   * `MaxEvents: cfg.Elasticsearch.BatchSizeLimit`
   * `MaxBytes`: validated via `config.ParseBatchByteSizeLimit(cfg.Elasticsearch.BatchByteSizeLimit)` (up to `1 GiB`, returning an error instead of panicking on invalid inputs)
   * `FlushInterval: cfg.Elasticsearch.BatchTickerDuration`
   * `AutoAck: false` (so acks happen only *after* ES bulk succeeds; in `"manual"` mode `batch.Commit()` runs synchronously after each flushed batch)
6. Registers user metric collectors and logs sanitized Elasticsearch cluster configuration (masking `Password` as
   `"*****"`, excluding `TLS.CaCert`/`Cert`/`Key` via `json:"-"`, and redacting URL credentials with
   `dcpConfig.SanitizeURLCredentials`).
7. Builds native `fasthttp` Elasticsearch clients (`*client.Client`) for the default cluster (`""`) and each named
   cluster under `elasticsearch.clusters`. A `succeeded`-guarded `defer` closes `bulk`, already-created ES clients,
   and `dcpClient` if client creation, `bulk.NewBulk`, or `SinkResponseHandler.OnInit` returns an error or panics.
8. Installs `&DcpEventHandler{bulk: conn.bulk, isShuttingDown: conn.shuttingDown.Load}` (no background commit loop or redundant internal `batchTicker` is allocated by `NewBulk`).
9. Registers the built-in Prometheus collector (`metric.NewMetricCollector(conn.bulk)`).

## Lifecycle & Rebalance Handling (`DcpEventHandler`)

`go-dcp`'s `BatchConsumer` handles incremental vBucket arena compaction (`DiscardVBuckets`), forced-full discard
(`DiscardAllBuffered`), graceful drain (`FlushBeforeCheckpoint`), and wraps `DcpEventHandler` via `WrapEventHandler` so
buffered micro-batches flush before the handler runs:

* `BeforeRebalanceStart()` — enables `SetForceCommit(true)` so pipelined writes drain synchronously in both `auto` and `manual` modes, drains via `bulk.DrainErr()`, re-panics any latched non-cancellation fatal error when not closing/stopping, and calls `bulk.FlushPendingCommit()` (no-op in `auto` mode) so in-flight ES writes complete and call `batch.Ack()` before `go-dcp` saves checkpoints or releases vBuckets.
* `AfterRebalanceStart()` — drains any stragglers, re-panicking non-cancellation fatal errors if active, and calls `bulk.FlushPendingCommit()`.
* `BeforeRebalanceEnd()` — keeps `SetForceCommit(true)`, drains, re-panics non-cancellation fatal errors if active, and flushes any pending manual commits before topology reconciliation.
* `AfterRebalanceEnd()` — clears `SetForceCommit(false)` (unless shutting down).
* `BeforeStreamStart()` — clears `stopping` (`SetStopping(false)`) and `forceCommit` (`SetForceCommit(false)`) (unless shutting down), and calls `PrepareEndRebalancing()`.
* `BeforeStreamStop()` — sets `SetStopping(true)` and `SetForceCommit(true)`, calls `bulk.DrainErr()` (logging and keeping any fatal async error latched without aborting `go-dcp`'s `cleanupOnce` teardown — `connector.Start()` re-panics it on exit), and calls `bulk.FlushPendingCommit()` (no-op in `auto` mode) only when no fatal error occurred.

## End-to-End Data Flow

```mermaid
sequenceDiagram
    participant CB as Couchbase
    participant GoDCP as go-dcp (BatchConsumer)
    participant Conn as Connector (handleBatch)
    participant Map as Mapper / BatchMapper
    participant Bulk as Bulk Processor
    participant ES as Elasticsearch

    CB->>GoDCP: DCP events
    Note over GoDCP: Batches up to MaxEvents / MaxBytes / FlushInterval
    GoDCP->>Conn: handleBatch(batch)
    Conn->>Bulk: ProcessBatch(count, mapAt, batch.Ack, batch.Commit)
    Bulk->>Map: mapAt(i) / batchMapper(batch)
    Map-->>Bulk: []ESActionDocument
    Bulk->>ES: Bulk API request(s) per cluster
    ES-->>Bulk: Response
    Note over Bulk: If err & no SinkResponseHandler -> panic (no ack/commit)
    Bulk->>GoDCP: batch.Ack()
    Bulk->>GoDCP: batch.Commit() (only when checkpoint.type is "manual")
    GoDCP->>CB: Persist checkpoint (auto interval / rebalance / close, or manual commit)
```

## Summary

The Connector wires configuration, a single unified `go-dcp` `BatchConsumer` (backed by `TypedConsumer`), multi-cluster
Elasticsearch clients, at-least-once checkpointing, rebalance/shutdown hooks, and metrics behind the `ConnectorBuilder` API.

[Next Chapter: Config](04_config_.md)
