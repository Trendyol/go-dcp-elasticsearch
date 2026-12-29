# Chapter 2: Elasticsearch Action Document

In [Chapter 1: Couchbase Event](01_couchbase_event_.md), we saw how incoming Couchbase DCP changes arrive via `go-dcp`.
Elasticsearch doesn't consume Couchbase events directly; it expects concrete indexing, update, or deletion operations.
In `go-dcp-elasticsearch`, each operation is represented by **`document.ESActionDocument`**.

## The `ESActionDocument` Struct

Defined in `elasticsearch/document/document.go`:

```go
type EsAction string

const (
	Index        EsAction = "Index"
	Delete       EsAction = "Delete"
	DocUpdate    EsAction = "DocUpdate"
	ScriptUpdate EsAction = "ScriptUpdate"
)

type ESActionDocument struct {
	EventTime   time.Time
	ClusterKey  string
	Routing     *string
	Type        EsAction
	IndexName   string
	Source      []byte
	ID          []byte
	concurrency concurrencyMeta // unexported external-version metadata
}
```

Field breakdown:

* **`ID`**: Document `_id` in Elasticsearch (usually the Couchbase document `Key`). Escaped as an RFC 8259 JSON string
  via `helper.AppendEscapedJSONString` when encoding the bulk metadata line.
* **`Type`**: Operation type (`Index`, `Delete`, `DocUpdate`, or `ScriptUpdate`).
* **`IndexName`**: Target Elasticsearch index. When left empty (`""`), the [Bulk Processor](06_bulk_processor_.md)
  resolves it from `collectionIndexMapping` for the target cluster (and panics if no mapping exists).
* **`Source`**: JSON document body (for `Index`), wrapped partial document (for `DocUpdate`), or script JSON (for
  `ScriptUpdate`). Unused for `Delete`.
* **`Routing`**: Optional shard routing value (`*string`). Also included in the bulk deduplication key when non-nil.
* **`ClusterKey`**: Optional named cluster from `elasticsearch.clusters`. Empty string `""` (or `"default"`,
  case-insensitive, trimmed) targets the primary `elasticsearch` cluster. Unknown cluster keys panic during batch
  preparation.
* **`EventTime`**: Timestamp of the originating Couchbase event, populated automatically by the
  [Bulk Processor](06_bulk_processor_.md) during batch preparation.

## Action Types (`EsAction`)

| Action | Bulk API Operation | `Source` Used? | Typical Use Case |
|---|---|---|---|
| `Index` | `{"index":{...}}\n<source>\n` | Yes | Full document creation/replacement on mutation. |
| `Delete` | `{"delete":{...}}\n` | No | Document removal on deletion or expiration. |
| `DocUpdate` | `{"update":{...}}\n{"doc":<source>, "doc_as_upsert":true}\n` | Yes | Partial document update (upserts if missing). |
| `ScriptUpdate` | `{"update":{...}}\n{"script":<source>,"scripted_upsert":true,"upsert":{}}\n` | Yes | Script-driven partial update (upserts if missing). |

> Note: When `elasticsearch.typeName` is configured, `"_type":"<typeName>"` is included in the bulk action header.

## Constructor Helpers & External Versioning Builders

`elasticsearch/document/document.go` provides eight constructors (plus value-receiver external-version builders in `elasticsearch/document/concurrency.go`; see [Chapter 10](10_concurrency_and_versioning_.md)):

| Function | Signature | Notes |
|---|---|---|
| `NewIndexAction` | `(key, source []byte, routing *string)` | Resolves index from `collectionIndexMapping`. |
| `NewIndexActionWithIndexName` | `(indexName string, key, source []byte, routing *string)` | Sets `IndexName` explicitly. |
| `NewDeleteAction` | `(key []byte, routing *string)` | Resolves index from `collectionIndexMapping`. |
| `NewDeleteActionWithIndexName` | `(indexName string, key []byte, routing *string)` | Sets `IndexName` explicitly. |
| `NewDocUpdateAction` | `(key, source []byte, routing *string, partialIndexObjectName string)` | JSON-escapes `partialIndexObjectName`, strips an optional UTF-8 BOM, maps empty/whitespace source to `null`, validates JSON to prevent sibling-field/`_update` injection, and wraps as `{"<partialIndexObjectName>":<source>}`. |
| `NewDocUpdateActionWithIndexName` | `(key, source []byte, routing *string, indexName, partialIndexObjectName string)` | Note `indexName` is the 4th parameter. |
| `NewScriptUpdateAction` | `(id, script []byte, routing *string)` | `script` becomes the value of `"script"`. |
| `NewScriptUpdateActionWithIndexName` | `(id, script []byte, routing *string, indexName string)` | Note `indexName` is the 4th parameter. |

To route an action to a named cluster or attach external versioning, chain on the returned struct:

```go
action := document.NewIndexAction(event.Key, event.Value, nil).
	WithExternalVersionFromCAS(event.Cas).
	WithConflictPolicy(document.ConflictPolicyIgnore)
action.ClusterKey = "analytics"
```

Fluent builders and inspectors (`elasticsearch/document/concurrency.go`):
`WithExternalVersion(version)`, `WithExternalVersionFromCAS(cas)`, `WithExternalGTEVersion(version)`,
`WithExternalGTEVersionFromCAS(cas)`, `WithConflictPolicy(policy)`, `ExternalVersion()`, `IsExternalGTE()`,
`ConflictPolicy()`, `ValidateConcurrency()`, and `ExternalVersionFromCAS(cas)`. See
[Chapter 10](10_concurrency_and_versioning_.md) for the full validation matrix.

## Example: `DefaultMapper`

In `mapper.go`, `DefaultMapper` converts mutations to `Index` actions and **both deletions and expirations** to `Delete`
actions:

```go
func DefaultMapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{document.NewIndexAction(event.Key, event.Value, nil)}
	}
	return []document.ESActionDocument{document.NewDeleteAction(event.Key, nil)}
}
```

### Example Transformations

* **Mutation (`user::42`, `{"name":"Alice"}`):**
  * Returns `[{ID: "user::42", Type: Index, IndexName: "", ClusterKey: "", Source: `{"name":"Alice"}`, Routing: nil}]`.
  * The bulk processor sets `EventTime` and resolves `IndexName` from `collectionIndexMapping[collectionName]`.
* **Deletion or Expiration (`user::42`, `Value: nil`):**
  * Returns `[{ID: "user::42", Type: Delete, IndexName: "", ClusterKey: "", Source: nil, Routing: nil}]`.
* **Skipped event:**
  * Returning `nil` or `[]document.ESActionDocument{}` sends nothing to Elasticsearch while still acknowledging the event.
* **Fan-out (multiple actions):**
  * Returning multiple `ESActionDocument` entries emits all of them. When appending an action would exceed
    `batchSizeLimit` or `batchByteSizeLimit`, the bulk processor flushes and chunks automatically (a single action
    larger than `batchByteSizeLimit` still passes through in its own batch).

## Where Action Documents Go Next

```mermaid
sequenceDiagram
    participant GoDCP as go-dcp Consumer
    participant Connector as Connector
    participant Mapper as Mapper / BatchMapper
    participant Bulk as Bulk Processor

    GoDCP->>Connector: Deliver owned micro-batch (*models.Batch)
    Connector->>Mapper: Map item(s)
    Mapper-->>Connector: []document.ESActionDocument
    Connector->>Bulk: ProcessBatch
    Note over Bulk: Validates ClusterKey, resolves IndexName, deduplicates & encodes NDJSON
```

## Summary

`document.ESActionDocument` carries everything needed for one Elasticsearch Bulk API operation (`ID`, `Type`,
`IndexName`, `Source`, `Routing`, `ClusterKey`, and `EventTime`). Mappers produce slices of these structs using the
constructors in `elasticsearch/document`, and the bulk processor encodes and dispatches them.

[Next Chapter: Connector](03_connector_.md)
