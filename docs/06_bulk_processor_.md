# Chapter 6: Bulk Processor

Sending one HTTP request to Elasticsearch per Couchbase change would overwhelm both the connector and Elasticsearch.
The **Bulk Processor** (`elasticsearch/bulk/bulk.go`, `elasticsearch/bulk/pipeline.go`, and `elasticsearch/bulk/retry.go`)
prepares, deduplicates, partitions across clusters, encodes as newline-delimited JSON (NDJSON), pipelines up to
`concurrentRequest` full HTTP bulk requests via Elasticsearch's Bulk API (with optional selective retries), updates
Prometheus metrics, invokes [Sink Response Handler](08_sink_response_handler_.md) callbacks, and coordinates strict FIFO
at-least-once offset acknowledgment and checkpoint commits.

## Configuration

| Config Field | Default | Effect |
|---|---|---|
| `batchSizeLimit` | `1000` | Max events/actions per bulk request (matches CBES `actions`, bounded pre-append by both `batchSizeLimit` and `batchByteSizeLimit`); single actions larger than `batchByteSizeLimit` still pass through in their own batch. |
| `batchTickerDuration` | `1s` | Max wait before flushing a partially filled micro-batch (`BatchConfig.FlushInterval` in `go-dcp`). |
| `batchByteSizeLimit` | `10mb` | Max byte size per bulk request (integer bytes or string like `"10mb"`). |
| `concurrentRequest` | `4` | Max concurrent pipelined in-flight bulk requests (matches CBES `concurrentRequests`). Each request carries up to full `batchSizeLimit` / `batchByteSizeLimit`. Set `1` for zero-goroutine synchronous mode. |
| `maxRetries` | `math.MaxInt` | Per-request retry limit for `io.ErrUnexpectedEOF` (and ES client transport retries) when `retry.enabled` is `false`. |
| `versionConflictPolicy` | `"strict"` | Cluster-level `409` handling for external-versioned actions (`"strict"` \| `"ignore_external"`, inherited by named `clusters`). |
| `retry.*` | disabled | Optional per-cluster selective retry layer (see [Selective Retry Layer](#selective-retry-layer)). |

## Entry Point & At-Least-Once Ordering

The connector drives `Bulk` through a single path (`ProcessBatch`), delegating DCP event staging, per-batch arena
allocation, timers, and rebalance discard (`DiscardVBuckets` / `DiscardAllBuffered` / `FlushBeforeCheckpoint`) to
`go-dcp`'s `BatchConsumer` (which runs on `TypedConsumer` under the hood):

* **`ProcessBatch(count, mapAt, ackFn, commitFn)`** maps each item in the micro-batch, chunks any fan-out pre-append
  via `wouldExceedLimit` whenever adding an action would exceed `batchSizeLimit` or `batchByteSizeLimit` (a single
  action larger than `batchByteSizeLimit` still passes through in its own batch), flushes remaining buffered actions at
  the end of the micro-batch, and updates `ProcessLatencyMs` (and `cbgo_elasticsearch_connector_latency_seconds`) upon
  Elasticsearch bulk completion using the batch's latest non-zero `EventTime` (clamped `>= 0`).
  * When `concurrentRequest > 1` (default `4`), `ProcessBatch` delegates to **`processBatchPipelined`** (`bulkPipeline`
    in `elasticsearch/bulk/pipeline.go`) so mapping/encoding of the next batch overlaps with up to `concurrentRequest`
    in-flight full bulk HTTP requests.
  * When `concurrentRequest <= 1`, `ProcessBatch` runs synchronously on the consumer goroutine under `flushLock` with no
    extra goroutines.
* **Ordering & at-least-once guarantee:** `ackFn()` (`batch.Ack()`) runs in **strict FIFO order** and **only after**
  all Elasticsearch bulk requests for that batch (and all earlier batches) succeed (or are handled by
  `SinkResponseHandler`), followed by `commitAfterAck(commitFn)` (which commits synchronously only when `checkpoint.type`
  is `"manual"`; in default `"auto"` mode `go-dcp` owns checkpoint persistence).
  * In synchronous mode (`concurrentRequest <= 1`), an unhandled bulk failure resets the batch, releases `flushLock` via
    `defer`, logs the error, and panics immediately — zero acks and zero commits occur.
  * In pipelined mode (`concurrentRequest > 1`), `executeSlotSafe` recovers any panic into `pipeline.fatalErr`, marks
    the entry failed so `drainReadyAcksLocked` halts all subsequent FIFO acks/commits, and re-panics on the next
    `acquireSlot` / `submit` / `submitSkipped` / `Drain()` call after in-flight requests wind down.
* **All-skipped batches:** When every item in a micro-batch produces zero actions, no Elasticsearch request is sent.
  In pipelined mode, `submitSkipped` enqueues a pre-completed entry behind any earlier in-flight `pendingAcks` (or acks
  immediately when idle) so skipped batches never overtake earlier unacked batches.
* **Backwards-compatible exported methods:** `AddActions` and `StartBulk` remain exported on `elasticsearch/bulk.Bulk`
  for direct subpackage callers (`StartBulk` allocates `batchTicker` lazily only when invoked, so the connector incurs
  no unused timer).

## Pipelined Concurrency (`elasticsearch/bulk/pipeline.go`)

When `concurrentRequest > 1`, `NewBulk` attaches a `bulkPipeline` (`maxInFlight = concurrentRequest`) matching Java
CBES's `concurrentRequests` semantics:

* **Reusable `batchSlot` pool (`freeSlots`):** Each slot owns an isolated `ndjsonArena`, `keyBuf`, `batchItems`,
  `batch`, and `batchKeys`. Up to `maxInFlight + 1` slots are retained so the producer maps and encodes the next batch
  while `maxInFlight` HTTP requests are in flight. Each slot resets after completion (retaining hash buckets and arena
  capacity up to `16 MiB`).
* **Full requests per slot:** Every HTTP request carries up to the full `batchSizeLimit` actions / `batchByteSizeLimit`
  bytes — batches are **not** subdivided by `concurrentRequest`.
* **Per-document write ordering (`activeKeys`):** Before launching a slot goroutine (`runSlot`), `submit` blocks on a
  `sync.Cond` while `inFlight >= maxInFlight` or `hasKeyConflictLocked(slot.batchKeys)` detects any composite key
  currently in flight (iterating whichever map is smaller). Overlapping updates to the same document always execute in
  strict DCP arrival order.
* **Strict FIFO offset acknowledgment (`pendingAcks`):** Completed slots set `entry.done = true` and call
  `drainReadyAcksLocked`, serialized by an `acking` turn flag so `ackFn()` / `commitAfterAck()` run strictly in
  submission order without holding `pipeline.mu`.
* **Draining (`Drain` / `DrainErr`) & shutdown stragglers:** `Drain()` waits for active `ProcessBatch` mappers,
  in-flight slots, and FIFO acks to finish and re-panics any recorded `fatalErr`. `DrainErr()` drains without panicking
  and **keeps `fatalErr` latched** (`DcpEventHandler` rebalance hooks re-panic latched non-cancellation errors when
  active; `BeforeStreamStop` keeps them latched so `go-dcp`'s `cleanupOnce` finishes cleanup and `connector.Start()`
  re-panics on exit). When `forceCommit` is `true`, `processBatchPipelined` calls `Drain()` during active rebalances
  and `DrainErr()` during stream stop/close. Shutdown cancellations (`context.Canceled`) skip `finalizeProcess` /
  `OnError` / `OnAfterBulk` and leave the batch unacknowledged (even when a `SinkResponseHandler` is installed).

## Deduplication, Arena Encoding & Buffer Reuse

* **Reusable contiguous NDJSON arena (`ndjsonArena`):** Encoded Bulk API lines are appended sequentially into a single
  contiguous `[]byte` arena (per `batchSlot` in pipelined mode, or per `Bulk` in synchronous mode — reset via `[:0]`
  after each flush unless oversized, or detached along with `batch`/`batchItems`/`actions`
  when a `SinkResponseHandler` is installed so retained pointers stay valid), paired with a reused `batchItems` backing
  slice and zero-allocation RFC 8259 `helper.AppendEscapedJSONString` escaping — eliminating per-document `sync.Pool`
  boxing and heap allocations.
* **In-batch deduplication & ordered flushes (`batchKeys`):** Each prepared action's
  collision-free uvarint length-prefixed composite key over `(normalized clusterKey, ID, IndexName, optional Routing)`
  (`appendActionKey`) is built in a reusable scratch buffer (`keyBuf`) without `fmt.Sprintf`. When **both** the buffered
  item and the incoming item are plain unconditional actions, the incoming item overwrites the existing slot in place.
  Whenever **either** side has a valid external version or fails concurrency validation (including invalid
  external-version attempts or standalone `ConflictPolicyIgnore`), the active batch/slot flushes before appending so
  same-key operations never collapse. When a
  `SinkResponseHandler` is installed and a small ordered flush detaches slices, replacement slice
  capacities scale down to the flushed batch size to prevent hot-key allocation amplification. Locally invalid actions are filtered at send
  time via `partitionValidActions` and finalized with the other per-item outcomes via `finalizeProcess` (see
  [Chapter 10](10_concurrency_and_versioning_.md)).
* **Rebalance discard:** Handled natively inside `go-dcp`'s `BatchConsumer` (`DiscardVBuckets` compacts retained items
  into a fresh arena on incremental rebalance; `DiscardAllBuffered` drops unacked events on forced-full rebalance or
  checkpoint reset).

## Multi-Cluster Partitioning, Fast Response Parsing & Metrics

Inside `sendBatch()` (called directly by pipelined `executeBatch()` and wrapped by synchronous `bulkRequest()`):

1. **Single-cluster fast path:** When only the default cluster (`""`) is configured, `sendBatch()` skips map grouping,
   key normalization, sorting, and the outer `errgroup`, calling `bulkRequestPartitionForCluster("", ...)` directly.
2. **Multi-cluster path:** Buffered items are grouped by normalized `ClusterKey`, sorted deterministically, and sent
   concurrently via `errgroup.Group` using each cluster's `*client.Client` and resolved settings (recovering any
   goroutine panic inside `errgroup` and re-panicking deterministically after `eg.Wait()`).
3. Each cluster partition is submitted as **one full bulk request** via `client.BulkSlices` (a single pre-sized pooled
   buffer with `filter_path=errors,items.*.status,items.*.error,items.*._id,items.*._index` to strip unused ES response
   fields). Metadata fields (`_index`, `_id`, `routing`, `_type`) are RFC 8259 JSON-escaped and multi-line document
   sources are compacted to preserve single-line NDJSON framing. Items marked `IsSkipped` during `OnBeforeBulk` are
   omitted by `getBytes`/`getActions`.
4. **Streaming error parser:** `parseBulkItemErrorsBytesWithCount` validates the full root JSON object with a pooled
   `jsoniter.ConfigFastest` iterator (requiring `"errors"`, rejecting truncated/trailing data, validating `"items"`
   array length when present, and failing when `"errors": true` reports no item errors), materializing only failed items.
   For `"errors": false`, the parser trusts Elasticsearch's summary and counts items when present without inspecting
   individual statuses or errors.
5. **Batched metric counting:** `finalizeProcess` updates per-index success/error/ignored-conflict counters
   inline under a **single** `LockMetrics()` acquisition per cluster partition request, then invokes
   `OnSuccess`/`OnConflict`/`OnError` outside the metrics lock.

## Selective Retry Layer

Implemented across `elasticsearch/bulk/bulk.go` and `elasticsearch/bulk/retry.go`, each cluster partition selects between two request loops:

* **`retry.enabled == false` (`requestFunc`):** Calls `esClient.BulkSlices` (thread-safe across concurrent clusters).
  When `esClient.RetryEnabled()` is `true`, executes a single outer call (client-level retries handle transport errors
  including `io.ErrUnexpectedEOF` and HTTP `502`/`503`/`504` up to `esSettings.MaxRetries`, avoiding quadratic nested
  retries). When the client has retries disabled (`DisableRetry: true`), runs up to `max(maxRetries, 1)` attempts on
  `io.ErrUnexpectedEOF`. Parses errors with `hasResponseError` and calls `finalizeProcess`.
* **`retry.enabled == true` (`requestFuncWithRetry` / `retryBulk`):**
  * Submits pending action slices via `esClient.BulkSlicesOnce` (single-attempt HTTP call so non-bulk callers sharing
    the `Client`, such as `RejectionLogSinkResponseHandler`, keep client-level retries enabled), reusing `reqBytes`.
  * Re-submits **only** the pending indexes that failed with a retryable transport error (`io.ErrUnexpectedEOF`,
    `io.EOF`, `fasthttp.ErrConnectionClosed`, `fasthttp.ErrNoFreeConns`, `fasthttp.ErrDialTimeout`,
    `fasthttp.ErrTLSHandshakeTimeout`, `fasthttp.ErrTimeout`, timeout errors, or unwrapped `net.Error`), a retryable
    whole-response HTTP status, or a retryable per-item HTTP status inside an HTTP 200 `"errors": true` body (default
    `[429, 502, 503, 504]`).
  * Uses exponential backoff capped at `maxInterval` with **full jitter** (`[0, backoff]`) between attempts. Backoff
    sleeps occupy the active pipeline slot (or hold `flushLock` when `concurrentRequest <= 1`).
  * Terminal failures are recorded immediately without retrying. Every item is finalized **once** via `finalizeProcess`
    after the retry loop finishes.
  * If any errors remain after `maxRetries`, returns an aggregated error so the no-handler panic path still triggers.

> **HTTP `401 Unauthorized`:** Both paths call `panicOnUnauthorized(r)`, logging and panicking immediately without
> retrying.

## Background Loops, Locking & Clean Shutdown

* **`StartBulk()`** *(exported compatibility helper for direct `AddActions` callers)*: Lazily creates `batchTicker`
  under `flushLock` (returning immediately if `stopCh` is already closed) and stops it via `defer` on exit.
* **`SetForceCommit(bool)`**: Forces `processBatchPipelined` to drain synchronously (`Drain()` / `DrainErr()`) during
  `BeforeRebalanceStart`, `BeforeRebalanceEnd`, and `BeforeStreamStop` in both `auto` and `manual` checkpoint modes so
  all in-flight requests finish and call `batch.Ack()` before `go-dcp` saves checkpoints or releases vBuckets.
* **`FlushPendingCommit()`**: Persists any pending manual-mode acknowledgments under `commitMu` (no-op in `auto` mode).
* **Panic-safe locking:** `addActionsUnderLock`, `flushPendingUnderLock`, `enqueueBatchActions`, `flushMessagesForClose`,
  and `runCommitLocked` all use `defer` unlocks so panics in `flushLocked()`, `prepareActionLocked()`, or `commit()`
  never deadlock `Close()`.
* **Bounded idempotent `Close()`:** Uses `sync.Once` (`closeOnce`) to close `stopCh`, wakes any blocked pipeline
  submitter, arms the `15s` `shutdownDrainTimeout` timer (triggering `Cancel()` via `defer`-cleaned timer) **before**
  acquiring `flushLock` and waiting on `loopsWG.Wait()`, calls `DrainErr()`, and runs `flushMessagesForClose(skipCommit)`
  (skipping checkpoint commits whenever a fatal error or shutdown cancellation occurred).

## Sequence Diagram

```mermaid
sequenceDiagram
    participant GoDCP as go-dcp Consumer
    participant Bulk as Bulk Processor
    participant Handler as SinkResponseHandler
    participant ES as Elasticsearch Cluster(s)

    GoDCP->>Bulk: ProcessBatch
    Note over Bulk: Acquire batchSlot (when concurrentRequest > 1), deduplicate & encode NDJSON
    Note over Bulk: Wait if inFlight >= concurrentRequest or activeKeys conflict
    Bulk->>Handler: OnBeforeBulk(BatchItems)
    Note over Handler: Optional BatchItem.MarkSkipped()
    par Per-cluster partitions (errgroup when multi-cluster)
        Bulk->>ES: Full Bulk API request (up to batchSizeLimit / batchByteSizeLimit)
        ES-->>Bulk: HTTP response (per-item statuses)
        opt retry.enabled & retryable items remain
            Note over Bulk: Exponential backoff + full jitter
            Bulk->>ES: Re-submit retryable subset
            ES-->>Bulk: HTTP response
        end
        Bulk->>Handler: OnSuccess / OnConflict / OnError (once per item)
    end
    alt Error & no SinkResponseHandler (or HTTP 401)
        Note over Bulk: Halt FIFO acks; panic (sync) or record fatalErr & panic on next batch/Drain
    else Success or SinkResponseHandler set
        Bulk->>Handler: OnAfterBulk(BatchItems)
        Note over Bulk: Recycle slot, release activeKeys, drain ready pendingAcks in FIFO order
        Bulk->>GoDCP: batch.Ack()
        Bulk->>GoDCP: batch.Commit() (only when checkpoint.type is "manual")
    end
```

## Metrics (`metric/collector.go`, `elasticsearch/bulk/metrics.go`)

`Bulk.SnapshotMetrics()` copies `Bulk.Metric` (guarded by `LockMetrics()` / `UnlockMetrics()`) and reads lock-free
atomic histograms and counters so `metric.Collector.Collect()` emits without holding the metrics lock across channel
sends. `Describe()` explicitly registers every descriptor up front (safe with `prometheus.NewPedanticRegistry()`):

* `cbgo_elasticsearch_connector_latency_ms_current` (Gauge) — `ProcessLatencyMs` (latest end-to-end latency from non-zero `EventTime` to ES bulk completion, clamped `>= 0`)
* `cbgo_elasticsearch_connector_latency_seconds` (Histogram) — lock-free end-to-end connector latency histogram (`1ms`–`60s`)
* `cbgo_elasticsearch_connector_bulk_request_process_latency_ms_current` (Gauge) — `BulkRequestProcessLatencyMs`
* `cbgo_elasticsearch_connector_bulk_request_duration_seconds` (Histogram) — lock-free bulk flush duration histogram (`1ms`–`60s`)
* `cbgo_elasticsearch_connector_bulk_request_size_current` (Gauge) — `BulkRequestSize` (non-skipped actions sent)
* `cbgo_elasticsearch_connector_bulk_request_byte_size_current` (Gauge) — `BulkRequestByteSize` (non-skipped NDJSON bytes sent)
* `cbgo_elasticsearch_connector_bulk_request_total` (Counter, labels `cluster`, `result`) — completed bulk partition requests (`default` or named cluster key; `success` / `error`)
* `cbgo_elasticsearch_connector_bulk_retry_total` (Counter, label `reason`) — scheduled retry attempts (`transport`, `status`, `item_status`)
* `cbgo_elasticsearch_connector_bulk_in_flight_current` (Gauge) — current Elasticsearch bulk flushes in flight
* `cbgo_elasticsearch_connector_action_total_current` (Counter, labels `action_type`, `result`, `index_name`) —
  `Index`, `DocUpdate`, and `ScriptUpdate` increment `action_type="index"`; `Delete` increments `action_type="delete"`.
* `cbgo_elasticsearch_connector_action_skipped_total` (Counter) — actions skipped via `BatchItem.MarkSkipped()` in `OnBeforeBulk`

## Summary

The Bulk Processor turns micro-batched `ESActionDocument`s into deduplicated, per-cluster NDJSON bulk requests with
optional selective retries, panic-safe locking, Prometheus metrics, and true at-least-once checkpoint ordering.

[Next Chapter: Elasticsearch Client](07_elasticsearch_client_.md)
