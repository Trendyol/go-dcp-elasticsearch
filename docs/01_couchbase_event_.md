# Chapter 1: Couchbase Event

Welcome to the `go-dcp-elasticsearch` tutorial! In this chapter, we'll start at the very beginning: the change data
that drives everything this connector does. This data comes directly from Couchbase over DCP and, in the default
mapping path, is represented as a **`couchbase.Event`**.

Whenever a document is created, updated, deleted, or expired in Couchbase, DCP emits a change event. The connector
reads those events via `go-dcp` (`v1.4.2`) and translates them into Elasticsearch indexing or deletion operations.

## What is a Couchbase Event?

A `couchbase.Event` is a snapshot of a single document change inside your Couchbase bucket:

* **Document identity (`Key`)** — the document ID as `[]byte`.
* **Document payload (`Value`)** — the document body as `[]byte` for **mutations**, and `nil` for **deletions** and **expirations**.
* **Change kind flags (`IsMutated`, `IsDeleted`, `IsExpired`)** — exactly one flag is `true`.
* **Collection (`CollectionName`)** — the Couchbase collection that produced the event.
* **Ordering & version metadata (`Cas`, `VbID`, `SeqNo`, `RevNo`)** — useful for ordering, filtering, or versioning.
* **Timestamp (`EventTime`)** — when the event occurred in Couchbase.
* **Helpers (`ElasticsearchClient`, `ListenerTrace`)** — the default Elasticsearch client (`esClients[""]`) and an
  always non-nil `tracing.ListenerTrace` for creating child tracing spans.

## How the Connector Receives Events (`go-dcp` v1.4.2)

`go-dcp-elasticsearch` always runs on `dcp.NewBatchDcp` (`AutoAck: false`). Inside `go-dcp v1.4.2`, `NewBatchDcp`
wires `models.BatchConsumer` directly onto `NewTypedDcp`, so every connector gets **typed zero-boxing dispatch plus
micro-batching** automatically:

* `BatchConsumer` copies incoming DCP event slices into a single contiguous byte arena per micro-batch (bounded by
  `batchSizeLimit`, `batchByteSizeLimit`, and `batchTickerDuration`), delivering **owned** `Key`/`Value` slices to
  `connector.handleBatch(batch)`.
* For standard `Mapper` functions (including `DefaultMapper`), `mapBatchItem` converts each `models.BatchItem` into a
  `couchbase.Event`.
* For optional `SetBatchMapper` callers, the entire `*models.Batch` is handed directly to the batch mapper (see
  [Chapter 5: Mapper](05_mapper_.md)).

Here is how `mapBatchItem` builds a `couchbase.Event` in the default `BatchConsumer` path (`connector.go`):

```go
func (c *connector) mapBatchItem(item *models.BatchItem) (time.Time, string, []document.ESActionDocument) {
	var e couchbase.Event
	switch item.Kind {
	case models.BatchEventMutation:
		e = couchbase.NewMutateEvent(
			c.esClient,
			item.Key, item.Value,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventExpiration:
		e = couchbase.NewExpireEvent(
			c.esClient,
			item.Key, nil,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	case models.BatchEventDeletion:
		e = couchbase.NewDeleteEvent(
			c.esClient,
			item.Key, nil,
			item.CollectionName, item.Cas, item.EventTime, item.VbID, item.Offset.SeqNo, item.RevNo,
		)
	default:
		return time.Time{}, "", nil
	}

	listenerTrace, shouldFinish := c.startListenerTrace()
	if shouldFinish {
		defer listenerTrace.Finish()
	}
	e.ListenerTrace = listenerTrace

	return item.EventTime, item.CollectionName, c.mapper(e)
}
```

### Tracing (`ListenerTrace`) Contract

`event.ListenerTrace` is **always non-nil**, so calling `event.ListenerTrace.CreateChildTrace("...", nil)` inside a
`Mapper` is always safe:

* When no custom `go-dcp` `RequestTracer` is registered (`IsNoop()`), the connector reuses a pre-allocated noop
  `defaultNoopListenerTrace` with zero allocations.
* When a custom tracer is configured, the connector refreshes its `tracing.TracerComponent` on `Start()`, starts a
  `"Listen"` span per event, and finishes it via `defer listenerTrace.Finish()` once the mapper returns.

## Inside the `couchbase.Event` Structure

Defined in `couchbase/event.go`:

```go
type Event struct {
	ElasticsearchClient *client.Client
	ListenerTrace       tracing.ListenerTrace
	EventTime           time.Time
	CollectionName      string
	Key                 []byte
	Value               []byte
	Cas                 uint64
	VbID                uint16
	IsDeleted           bool
	IsExpired           bool
	IsMutated           bool
	SeqNo               uint64
	RevNo               uint64
}
```

Three helper constructors populate the matching flag:

* `couchbase.NewMutateEvent(...)` — sets `IsMutated: true` (receives `item.Value`).
* `couchbase.NewDeleteEvent(...)` — sets `IsDeleted: true` (`Value` is `nil` in `mapBatchItem`).
* `couchbase.NewExpireEvent(...)` — sets `IsExpired: true` (`Value` is `nil` in `mapBatchItem`).

```go
func NewMutateEvent(
	esClient *client.Client,
	key []byte, value []byte,
	collectionName string, cas uint64, eventTime time.Time, vbID uint16, seqNo uint64, revNo uint64,
) Event {
	return Event{
		ElasticsearchClient: esClient,
		Key:                 key,
		Value:               value,
		IsMutated:           true,
		CollectionName:      collectionName,
		Cas:                 cas,
		EventTime:           eventTime,
		VbID:                vbID,
		SeqNo:               seqNo,
		RevNo:               revNo,
	}
}
```

## High-Level Flow (Default `BatchConsumer` Path)

```mermaid
sequenceDiagram
    participant CB as Couchbase Database
    participant GoDCP as go-dcp BatchConsumer
    participant Connector as Connector (handleBatch)
    participant Mapper as Mapper

    CB->>GoDCP: DCP events (Mutation, Deletion, Expiration)
    Note over GoDCP: Accumulates owned micro-batch (*models.Batch)
    GoDCP->>Connector: handleBatch(batch)
    loop For each item in batch.Items
        Connector->>Connector: mapBatchItem builds couchbase.Event + ListenerTrace
        Connector->>Mapper: mapper(event)
        Mapper-->>Connector: []document.ESActionDocument
    end
```

## Summary

A `couchbase.Event` is the standardized input passed to `Mapper` functions on the `BatchConsumer` path, carrying
owned document key and mutation payload (`nil` for deletions/expirations), kind flags, collection/version metadata, the
default `ElasticsearchClient`, and a guaranteed non-nil `ListenerTrace`. For batch-level mapping across `*models.Batch`,
see `BatchMapper` in [Chapter 5: Mapper](05_mapper_.md).

[Next Chapter: Elasticsearch Action Document](02_elasticsearch_action_document_.md)
