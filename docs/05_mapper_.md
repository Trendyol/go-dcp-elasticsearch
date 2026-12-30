# Chapter 5: Mapper

The **Mapper** (`mapper.go`) translates Couchbase DCP events into zero or more
[Elasticsearch Action Documents](02_elasticsearch_action_document_.md). Both mapper contracts run on the same
`dcp.NewBatchDcp` pipeline (backed by `TypedConsumer` inside `go-dcp v1.4.2`) and are mutually exclusive (**last call
wins** on `ConnectorBuilder`):

1. **`Mapper`** *(default: `DefaultMapper`)* via `SetMapper` — standard per-event mapping with `couchbase.Event` (owned `Key`/`Value` slices, `ListenerTrace`, `ElasticsearchClient`).
2. **`BatchMapper`** via `SetBatchMapper` — batch-level mapping with `*models.Batch` for batched lookups or enrichment.

## 1. Per-Event `Mapper` & `DefaultMapper`

```go
type Mapper func(event couchbase.Event) []document.ESActionDocument

func DefaultMapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
}
```

If you call `NewConnectorBuilder("config.yml").Build()` without setting a mapper, `DefaultMapper` is used
automatically: mutations become `Index` actions, and deletions/expirations become `Delete` actions.

### Custom `Mapper` Example (`example/simple/main.go`)

```go
func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
}

func main() {
	connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
		SetMapper(mapper).
		Build()
	if err != nil {
		panic(err)
	}
	defer connector.Close()
	connector.Start()
}
```

Common customization patterns:

* **Filtering / skipping events:** Return `nil` or an empty slice `[]document.ESActionDocument{}`. On the
  `BatchConsumer` path, skipped events produce no Elasticsearch operation and are acknowledged alongside the batch once
  its non-empty actions finish flushing (or immediately if the entire batch was skipped).
* **Transforming payloads:** Unmarshal `event.Value`, modify fields, remarshal to `[]byte`, and pass the result to
  `NewIndexAction` or `NewDocUpdateAction`.
* **Partial / script updates:** Use `document.NewDocUpdateAction` (`example/doc-update/main.go`) or
  `document.NewScriptUpdateAction` (`example/script-update/main.go`).
* **External versioning & conflict policy:** Use `.WithExternalVersionFromCAS(event.Cas)` / `.WithExternalVersion(v)`
  (or `.WithExternalGTEVersionFromCAS(event.Cas)` / `.WithExternalGTEVersion(v)` when equal versions should be applied
  again) on full-document `Index`/`Delete` actions and `.WithConflictPolicy(...)` for per-action overrides. Note that
  `WithExternal*VersionFromCAS` latches `ErrCASVersionOverflow` onto the action instead of returning `nil` so invalid
  CAS values are rejected locally (`OnError`, or `cbes-rejects` when `RejectionLogSinkResponseHandler` is installed, or
  fail-stop when no handler is installed) rather than being silently acknowledged (see
  [Chapter 10](10_concurrency_and_versioning_.md)).
* **Fan-out (multiple actions per event):** Return multiple `ESActionDocument` values (typically with explicit index
  names via `New*ActionWithIndexName`). When appending an action would exceed `batchSizeLimit` or `batchByteSizeLimit`,
  the [Bulk Processor](06_bulk_processor_.md) automatically chunks them (a single action larger than
  `batchByteSizeLimit` still passes through in its own batch) while deferring offset acknowledgment until the **last**
  chunk finishes. Returned `ID`, `Source`, and `*Routing` values must not be mutated after returning from the mapper.
* **Multi-cluster routing:** Set `action.ClusterKey` to a named cluster from `elasticsearch.clusters` (see
  `example/multi-cluster/main.go`). Leave empty (or `"default"`) for the primary cluster.
* **Tracing:** `event.ListenerTrace` is always non-nil, so `child := event.ListenerTrace.CreateChildTrace("map", nil)`
  and `child.Finish()` work whether or not a custom `go-dcp` tracer is configured.
* **Default ES client lookups:** `event.ElasticsearchClient` exposes the default cluster client (`esClients[""]`).

```go
// Multi-cluster + multi-index fan-out example
func multiActionMapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		primary := document.NewIndexActionWithIndexName("full_orders", event.Key, event.Value, nil)

		analytics := document.NewIndexActionWithIndexName("orders_analytics", event.Key, event.Value, nil)
		analytics.ClusterKey = "analytics"

		return []document.ESActionDocument{primary, analytics}
	}
	if event.IsDeleted || event.IsExpired {
		delPrimary := document.NewDeleteActionWithIndexName("full_orders", event.Key, nil)
		delAnalytics := document.NewDeleteActionWithIndexName("orders_analytics", event.Key, nil)
		delAnalytics.ClusterKey = "analytics"
		return []document.ESActionDocument{delPrimary, delAnalytics}
	}
	return nil
}
```

## 2. Batch-Level `BatchMapper` (`SetBatchMapper`)

Use `BatchMapper` when you want to perform a single batched lookup or enrichment per micro-batch instead of per event:

```go
type BatchMapper func(batch *models.Batch) [][]document.ESActionDocument
```

* Runs on `go-dcp`'s `BatchConsumer` (`dcp.NewBatchDcp`, `AutoAck: false`) with an owned `*models.Batch`.
* Returned outer slice entries map **`1:1` to `batch.Items` by index**.
* A `nil`/empty inner slice — or returning an outer slice shorter than `len(batch.Items)` — skips those items cleanly.
* `batch.Ack()` runs only after all Elasticsearch bulk requests for the batch succeed (or are handled by
  `SinkResponseHandler`).

```go
connector, err := dcpelasticsearch.NewConnectorBuilder("config.yml").
	SetBatchMapper(func(batch *models.Batch) [][]document.ESActionDocument {
		// Perform optional batched enrichment across batch.Items here
		out := make([][]document.ESActionDocument, len(batch.Items))
		for i := range batch.Items {
			item := &batch.Items[i]
			switch item.Kind {
			case models.BatchEventMutation:
				out[i] = []document.ESActionDocument{document.NewIndexAction(item.Key, item.Value, nil)}
			case models.BatchEventDeletion, models.BatchEventExpiration:
				out[i] = []document.ESActionDocument{document.NewDeleteAction(item.Key, nil)}
			}
		}
		return out
	}).
	Build()
```

## Choosing a Mapper

| Need | Recommended Contract |
|---|---|
| Standard mapping, `couchbase.Event` / `ListenerTrace` compatibility | `SetMapper` (or `DefaultMapper`) |
| Batched external lookups / enrichment per micro-batch | `SetBatchMapper` |

> Passing `nil` as the active mapper (e.g., `SetMapper(nil)` without a subsequent `SetBatchMapper`) causes `Build()` to
> fail with `"mapper cannot be nil"`.

## Summary

`go-dcp-elasticsearch` preserves the familiar `Mapper` / `DefaultMapper` contract on top of `go-dcp`'s typed
`BatchConsumer` pipeline, and offers an optional `BatchMapper` on the same pipeline for batch-level enrichment.

[Next Chapter: Bulk Processor](06_bulk_processor_.md)
