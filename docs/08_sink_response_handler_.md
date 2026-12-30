# Chapter 8: Sink Response Handler

Elasticsearch's Bulk API returns per-item outcomes inside every batch response — some actions can succeed while others
fail (for example, mapping/validation errors or rejections). The **Sink Response Handler**
(`elasticsearch/sink_response_handler.go`) lets you hook into **batch-level** and **per-action** lifecycle events.

## Failure Semantics: With vs. Without a Handler

Understanding what happens when a bulk request fails is critical for reliability:

* **No `SinkResponseHandler` registered (default):** When a bulk request fails (after any configured `elasticsearch.retry`
  attempts are exhausted), `Bulk` logs the error and **panics** without acknowledging or committing the failed batch
  (or any subsequent pipelined batches), so DCP replays from that point on restart. When `concurrentRequest > 1`, the
  async worker panic is captured in `pipeline.fatalErr` and re-panicked on the next batch submission or `Drain()`
  (`Close()` drains safely without double-panicking). When `concurrentRequest <= 1`, `flushLocked()` resets the batch,
  releases `flushLock`, and panics immediately (during graceful stop or close, non-cancellation failures are latched and
  surfaced via `Drain()` / `DrainErr()` / `connector.Start()` instead of aborting teardown).
* **`SinkResponseHandler` registered:** Each item outcome is passed to `OnSuccess` or `OnError` (once per item, after
  any retries finish). The batch does **not** panic and proceeds to `OnAfterBulk`, `Ack()`, and `Commit()`. On shutdown
  cancellation (`context.Canceled`), `finalizeProcess`, `OnError`, `OnAfterBulk`, `Ack()`, and `Commit()` are all skipped
  so unwritten batches replay safely on restart.
* **HTTP `401 Unauthorized`:** Always logs and **panics immediately**, whether or not a handler is registered.

## The `SinkResponseHandler` Interface

Defined in `elasticsearch/sink_response_handler.go` (and `BatchItem` in `elasticsearch/model.go`):

```go
type BatchItem struct {
	Action    *document.ESActionDocument
	Bytes     []byte
	IsSkipped bool
}

func (b *BatchItem) MarkSkipped() {
	b.IsSkipped = true
}

type SinkResponseHandlerContext struct {
	Context context.Context
	Action  *document.ESActionDocument
	Err     error
}

type SinkResponseHandlerBulkContext struct {
	BatchItems []*BatchItem
}

type SinkResponseHandlerInitContext struct {
	Config               *config.Config
	ElasticsearchClient  *client.Client
	ElasticsearchClients map[string]*client.Client
}

type SinkResponseHandler interface {
	OnSuccess(ctx *SinkResponseHandlerContext)
	OnError(ctx *SinkResponseHandlerContext)
	OnInit(ctx *SinkResponseHandlerInitContext)
	OnBeforeBulk(ctx *SinkResponseHandlerBulkContext)
	OnAfterBulk(ctx *SinkResponseHandlerBulkContext)
}

// Optional extension interface for observing ignored 409 version conflicts:
type VersionConflictHandler interface {
	OnConflict(ctx *SinkResponseHandlerContext)
}

type VersionConflictError struct {
	Status int
	Type   string
	Reason string
}
```

Callback overview:

* **`OnInit(ctx)`** — called once inside `bulk.NewBulk`. Gives access to `ctx.Config`, the default client
  (`ctx.ElasticsearchClient`), and all configured cluster clients (`ctx.ElasticsearchClients`, keyed by normalized
  cluster name with `""` for the default cluster).
* **`OnBeforeBulk(ctx)`** — called right before dispatching a batch (directly in pipelined mode or via `bulkRequest()` in sync mode). You can inspect `ctx.BatchItems` and call **`item.MarkSkipped()`** to exclude individual items from the outgoing Elasticsearch bulk payload. Custom mutations that rewrite `Action` or `Bytes` can make wire bytes and conflict-classification metadata diverge; keep mutations limited to `MarkSkipped()`.
* **`OnSuccess(ctx)`** — called for each non-skipped action that succeeded (`ctx.Err == nil`).
* **`OnConflict(ctx)`** *(optional `VersionConflictHandler`)* — called when a per-item `409`
  `version_conflict_engine_exception` is ignored by policy (`ctx.Err` is `*VersionConflictError`; see
  [Chapter 10](10_concurrency_and_versioning_.md)). When a handler does not implement `VersionConflictHandler`, ignored
  conflicts record `cbgo_elasticsearch_connector_action_conflict_ignored_total` without calling `OnError` or `OnSuccess`.
* **`OnError(ctx)`** — called for each non-skipped action that failed (`ctx.Err != nil`).
* **`OnAfterBulk(ctx)`** — called once all cluster partitions finish (before resetting the batch and acking offsets).

> **Execution model:** When `concurrentRequest > 1` (default `4`), `OnBeforeBulk` and `OnAfterBulk` execute once per
> in-flight `batchSlot` (up to `concurrentRequest` slots may run concurrently). In `finalizeProcess`, per-index metric
> counters are aggregated inline under a **single** `LockMetrics()` acquisition per cluster partition request (no
> per-document goroutines), and **`OnSuccess`, `OnConflict`, and `OnError` are then called synchronously** outside the
> metrics lock (holding `flushLock` only when `concurrentRequest <= 1`). Keep all callbacks fast and thread-safe when
> `concurrentRequest > 1` or when multiple clusters are configured.

## Implementing a Custom Handler (adapted from `example/simple-sink-response-handler/main.go`)

```go
package main

import (
	"fmt"

	"github.com/Trendyol/go-dcp-elasticsearch"
	"github.com/Trendyol/go-dcp-elasticsearch/elasticsearch"
)

type ConsoleSinkResponseHandler struct{}

func (h *ConsoleSinkResponseHandler) OnInit(_ *elasticsearch.SinkResponseHandlerInitContext) {
	fmt.Println("OnInit")
}

func (h *ConsoleSinkResponseHandler) OnBeforeBulk(_ *elasticsearch.SinkResponseHandlerBulkContext) {
	// Call item.MarkSkipped() on any BatchItem you want to omit from the request.
}

func (h *ConsoleSinkResponseHandler) OnSuccess(ctx *elasticsearch.SinkResponseHandlerContext) {
	fmt.Printf("OnSuccess %s (index=%s cluster=%q)\n",
		string(ctx.Action.ID), ctx.Action.IndexName, ctx.Action.ClusterKey)
}

func (h *ConsoleSinkResponseHandler) OnError(ctx *elasticsearch.SinkResponseHandlerContext) {
	fmt.Printf("OnError %s (index=%s): %v\n",
		string(ctx.Action.ID), ctx.Action.IndexName, ctx.Err)
}

func (h *ConsoleSinkResponseHandler) OnAfterBulk(_ *elasticsearch.SinkResponseHandlerBulkContext) {}

func main() {
	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
		SetSinkResponseHandler(&ConsoleSinkResponseHandler{}).
		Build()
	if err != nil {
		panic(err)
	}

	defer connector.Close()
	connector.Start()
}
```

## Built-in `RejectionLogSinkResponseHandler`

`elasticsearch/rejection_log_sink_response_handler.go` provides a ready-made handler that writes failed actions to an
Elasticsearch rejection index (`elasticsearch.NewRejectionLogSinkResponseHandler()`).

### Configuration

```yaml
elasticsearch:
  rejectionLog:
    index: cbes-rejects   # default: "cbes-rejects"
    targetCluster: ""     # optional named cluster key; empty or "default" uses primary cluster
    includeSource: false  # default: false; when true, stores string(ctx.Action.Source)
```

### Usage (`example/simple-rejection-log-sink-response-handler/main.go`)

```go
connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
	SetSinkResponseHandler(elasticsearch.NewRejectionLogSinkResponseHandler()).
	Build()
```

Behavior notes:

* `OnInit` resolves the target `*client.Client` from `ctx.ElasticsearchClients` (a cloned map) using
  `config.NormalizeClusterKey(targetCluster)` (falling back to `ctx.ElasticsearchClient`). It calls `IndicesExists`
  (`HEAD /<index>`) and `IndicesCreate` (`PUT /<index>`) on HTTP `404` with a `30s` timeout, treating HTTP `400`
  `resource_already_exists_exception` as benign during concurrent replica startup. Other errors log (with bounded
  response previews) and **panic**.
* `OnError` derives its `30s` timeout from `ctx.Context` (falling back to `context.Background()` when `nil`) so shutdown
  aborts promptly, redacts embedded URL credentials via `config.SanitizeURLCredentialsInText` (preserving normal prose like
  `[@timestamp]` and emails), truncates `Error` to `64 KiB` and optional `Source` to `1 MiB`, marshals `RejectionLog`,
  and calls `Index` (`POST /<index>/_doc?refresh=false`) with up to 3 bounded retries on HTTP `429` (plus the client's
  retry/failover loop on `502`/`503`/`504` and transport errors). Marshal or write errors log and **panic**.
* `OnSuccess`, `OnBeforeBulk`, and `OnAfterBulk` are no-ops. The handler does not implement `VersionConflictHandler`, so ignored `409` conflicts never call `OnError` and never write to `cbes-rejects`.

## How `Bulk.finalizeProcess` Calls the Handler

```go
// Simplified snippet from elasticsearch/bulk/bulk.go
func (b *Bulk) finalizeProcess(batchActions []*document.ESActionDocument, errorData map[int]string, conflicts map[int]dcpElasticsearch.VersionConflictError) {
	if len(batchActions) == 0 {
		return
	}
	reqCtx := b.requestContext()
	if len(errorData) == 0 && len(conflicts) == 0 {
		b.LockMetrics()
		for _, action := range batchActions {
			b.countSuccessLocked(action)
		}
		b.UnlockMetrics()
		if b.sinkResponseHandler != nil {
			for _, action := range batchActions {
				actionCopy := *action
				b.sinkResponseHandler.OnSuccess(&dcpElasticsearch.SinkResponseHandlerContext{Context: reqCtx, Action: &actionCopy})
			}
		}
		return
	}

	b.LockMetrics()
	for i, action := range batchActions {
		if _, ok := errorData[i]; ok {
			b.countErrorLocked(action)
		} else if _, ok := conflicts[i]; ok {
			b.countConflictIgnoredLocked(action)
		} else {
			b.countSuccessLocked(action)
		}
	}
	b.UnlockMetrics()
	// Invoke OnConflict / OnError / OnSuccess with owned action copies and reqCtx outside metricCounterMutex.
}
```

When `elasticsearch.retry.enabled` is `true`, `finalizeProcess` runs **once per action after the retry loop finishes**,
passing only terminal errors and retryable items that exhausted `retry.maxRetries`.

## Sequence Diagram

```mermaid
sequenceDiagram
    participant Bulk as Bulk Processor
    participant Handler as SinkResponseHandler
    participant ES as Elasticsearch
    participant GoDCP as go-dcp

    Bulk->>Handler: OnBeforeBulk(BatchItems)
    Note over Handler: Optional item.MarkSkipped()
    Bulk->>ES: Bulk API request(s) (+ optional retries)
    ES-->>Bulk: Response(s)
    loop For each non-skipped action (synchronously)
        alt Failed
            Bulk->>Handler: OnError(Action, Err)
        else Succeeded
            Bulk->>Handler: OnSuccess(Action, nil)
        end
    end
    Bulk->>Handler: OnAfterBulk(BatchItems)
    Bulk->>GoDCP: Ack & Commit checkpoints
```

## Summary

`SinkResponseHandler` provides five hooks (`OnInit`, `OnBeforeBulk`, `OnSuccess`, `OnError`, `OnAfterBulk`), access to
all configured cluster clients, pre-send item skipping via `BatchItem.MarkSkipped()`, and a built-in
`RejectionLogSinkResponseHandler` targeting either the default or a named cluster. Without a handler, bulk failures
panic so DCP replays unacknowledged offsets on restart.

[Next Chapter: Migrating from Java CBES](09_migration_from_java_cbes_.md) | Back to [Tutorial Index](index.md) or [README.md](../README.md).
