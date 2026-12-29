# Chapter 10: External Versioning and Conflict Policies

By default, `Index`, `Delete`, `DocUpdate`, and `ScriptUpdate` execute unconditionally in Elasticsearch. When two
independent DCP streams (for example, two connectors handling different document states) or an out-of-order DCP replay
can write the same `_id`, an older mutation may arrive after a newer one has already been indexed. `go-dcp-elasticsearch`
lets a mapper attach Elasticsearch **external versioning** metadata and handle the resulting `409` conflicts via
configurable policies.

## Choosing a version type per action

| Builders for `Index` and `Delete` | Elasticsearch `version_type` | Incoming version equals stored version |
|---|---|---|
| `WithExternalVersion(v)` / `WithExternalVersionFromCAS(cas)` | `external` | Rejected with `409` |
| `WithExternalGTEVersion(v)` / `WithExternalGTEVersionFromCAS(cas)` | `external_gte` | Applied again |

Both modes reject lower versions with `409` and accept higher versions. Conflict policies only handle actual
conflicts. With `external_gte`, an equal-version replay can replace content, delete the document or recreate it
after a delete. Use it only when the same key and version deterministically produce the same action and payload.
The last version builder selects both the version and the mode. A later builder cannot clear a validation error.

## Why External Versioning?

Elasticsearch's `_bulk` API already accepts `version` / `version_type` directives, but this connector serializes NDJSON
itself. These builders expose that directive without changing the default unconditional wire format:

| Need | Mechanism | Why it has to exist |
|---|---|---|
| Protect full-document `Index` / `Delete` against stale or out-of-order writes | `.WithExternalVersion(version)` / `.WithExternalVersionFromCAS(event.Cas)` | Elasticsearch decides atomically on the primary shard by comparing the supplied version with the stored `_version`; no read-before-write is required. |
| Preserve same-key relative order | Automatic ordered flush on same-key batches | A newer version followed by a stale version for the same key must not be collapsed by in-batch deduplication before reaching Elasticsearch. |
| Expected stale writes should not look like failures | `versionConflictPolicy: ignore_external`, optional `VersionConflictHandler.OnConflict`, `conflict_ignored_total` | A losing writer's `409 version_conflict_engine_exception` is expected in multi-writer/replay flows; treating it as an error would feed `OnError` / `cbes-rejects`, retry needlessly, and pollute error counters. |

## Before You Enable: Operational Risks & Mitigations

External versioning changes `409 version_conflict_engine_exception` from an unexpected failure into a **normal outcome**
(duplicate or stale write), and Couchbase CAS has operational limits that no connector can fix. Read this before
enabling it in production.

| Risk | What actually happens | Mitigation |
|---|---|---|
| **Duplicate replay or retry under `strict` (most common)** | DCP is at-least-once. A pod crash/OOM, forced termination, or rebalance/scale event before the next checkpoint persist replays events with the **same CAS**; even without a DCP replay, a client/transport retry (`UnexpectedEOF`, `502`/`503`/`504`, socket timeout, or `retry.enabled: true`) after the primary shard already committed the write re-sends the same version and gets a self-conflict `409` under `version_type: external` (`external_gte` accepts equal versions and conflicts only on strictly lower versions). Under `strict` **without** a `SinkResponseHandler`, the connector logs, **panics, does not ack, and replays the same batch again** (replay loop). With `strict` + a handler, every conflict becomes an `OnError` entry (`cbes-rejects` when using `RejectionLogSinkResponseHandler`). | Use `ignore_external` whenever replay, retries, or multiple writers are expected. If `strict` is required, always install a `SinkResponseHandler` and make sure its error path cannot panic. Under `strict`, `409` conflicts go to `SinkResponseHandler.OnError` (and `cbes-rejects` when rejection logging is enabled); `VersionConflictHandler.OnConflict` is called only for **ignored** conflicts. Never run `strict` + CAS with no handler. |
| **`ignore_external` also ignores genuine stale writes** | Ignored `409`s are not retried, DCP ack advances, and Elasticsearch keeps the existing document. After a rollback or any writer that legitimately sends a lower version, Elasticsearch can stay stale with **no error**; the only signal is `cbgo_elasticsearch_connector_action_conflict_ignored_total` (and optional `OnConflict`). | Alert on conflict rate/deviation from baseline, use `OnConflict` to record key/index/version durably when needed, and treat a sustained spike as an investigation trigger. |
| **Couchbase failover / DCP rollback / orphan branch (rare, needs reconciliation)** | CAS is an HLC, not a cross-failover monotonic counter. After an unclean failover + DCP rollback, the new active branch can emit authoritative mutations with a **lower CAS**; Elasticsearch rejects them with `409` until reconciled/reindexed. Separately, documents already indexed from the orphan branch are **not removed from Elasticsearch by Couchbase rollback** and stay stale until rewritten or reconciled. | Prefer graceful failover and adequate persistence/replication. After a suspected hard failover with data loss, compare Couchbase and Elasticsearch for the affected keys and rebuild the affected index into a **new index + alias switch** (lower-CAS writes cannot overwrite an existing higher `_version` in place). |
| **All writers must share one version domain** | Any writer that omits `version`/`version_type` (manual backfill, script, old Java CBES during migration, another service) bypasses or inverts the protection. CAS values from different Couchbase clusters are not comparable. | Inventory every writer that targets the same `(index, _id, routing)`. During migration, stop the old writer before enabling the new one; backfills must use the same CAS/revision rule or target a new index. |
| **Partial snapshots silently overwrite complete documents** | Multiple connectors writing the same `(index, _id, routing)` with Couchbase CAS are ordered by version, but fields are never merged. A fast-path writer that omits enriched fields from `Index` still has a higher CAS for later mutations and wins with zero `409`, silently wiping those fields. `Mapper`/`BatchMapper` returning `nil` or `BatchItem.MarkSkipped()` on transient enrichment errors acknowledges the DCP offset without writing. | Every writer must emit a semantically complete, deterministic full-document snapshot for every CAS, not only on equal CAS. Do not acknowledge transient enrichment errors by skipping; retry, reconcile, or dead-letter instead. |
| **Multi-connector filtering & Couchbase DCP deduplication** | Unless Magma Change History is enabled, Couchbase DCP coalesces rapid consecutive mutations to the same key into a single latest-state snapshot. If fast/slow connectors filter events using a single overwritten "last change reason" field, a fast-lane mutation followed milliseconds later by a slow-lane mutation arrives only once with the slow-lane tag: the fast connector skips it, so the fast-lane change waits for the slow connector's lag (or is lost completely if the slow connector omits fast-lane fields or neither connector matches). | Ensure every connector emits the full document snapshot so at least one connector indexes the complete latest state; if strict fast-lane latency SLAs must hold even under rapid same-key updates, avoid single-field overwrite tags (use cumulative change markers/per-domain timestamps, Magma Change History, or let the fast connector index unconditionally). |
| **Equal versions and non-deterministic mapping** | With `version_type: external`, the first successful write wins and a later write with the equal version gets `409`. If the mapper produces different payloads for the same `(key, CAS)` (random/clock/lookup-dependent mapping, changed routing), the final document depends on arrival order. | Keep mapping deterministic per canonical `(ClusterKey, IndexName, Routing, ID)`; do not generate CAS/version values in the mapper. |
| **Unsupported actions and invalid CAS** | External versioning is supported on `Index` and `Delete` only. `DocUpdate`/`ScriptUpdate` with external version, `ConflictPolicyIgnore` without external version, and `CAS == 0` or `CAS > math.MaxInt64` are rejected locally (never downgraded to an unconditional request) and routed to `OnError` / `cbes-rejects` (or fail-stop when no handler is installed). | Use full-document `Index`/`Delete` in CAS-protected flows; monitor `cbes-rejects` / `action_total_current{result="error"}`. |
| **Delete/expiry tombstones (`index.gc_deletes`)** | Elasticsearch retains delete version tombstones for `index.gc_deletes` (default `60s`). A stale mutation arriving after the tombstone is garbage-collected can recreate the deleted document (multi-writer, delayed backfill, or out-of-order delivery; an ordered single-stream replay re-sends the delete after the mutation). | Extend `index.gc_deletes` comfortably beyond the worst-case consumer lag/outage window, alert on DCP lag well before approaching `index.gc_deletes`, and avoid unversioned delayed replays/backfills. |
| **Response trust boundary / retries** | The bulk parser trusts Elasticsearch's top-level `errors: false` fast path; a malformed proxy returning `errors: false` alongside failed items can cause those items to be acknowledged as successful without per-item error or conflict classification. `409` is never retried by default, and **ignored `409`s are never retried even if `409` is listed in `retry.retryOnStatus`**. | Keep proxies faithful to Elasticsearch responses; do not rely on `retryOnStatus` to retry version conflicts. |

**Choosing a policy:**

* **Duplicate replay or multiple writers expected (normal at-least-once / multi-connector):** use
  `versionConflictPolicy: ignore_external` and alert on the ignored-conflict counter.
* **Single writer and conflicts must be visible as failures:** use `strict` **with** a `SinkResponseHandler`
  (for example `RejectionLogSinkResponseHandler` to capture `cbes-rejects`), never `strict` without a handler.
  Under `strict`, `409` conflicts go to `OnError` / `cbes-rejects`; `VersionConflictHandler.OnConflict` is called
  only for **ignored** conflicts.
* **Single connector, full-document idempotent writes, no competing writers:** external versioning is optional;
  default unconditional behavior is unchanged and has none of the `409` replay pitfalls above.

## Adoption Checklist (per team)

External versioning is **opt-in per mapper/connector**. Actions without
`WithExternalVersion*` or `WithExternalGTEVersion*` retain their default write, retry, and conflict behavior for valid
Elasticsearch responses and require no versioning-specific configuration or alarm changes.
Existing constructors and keyed struct literals remain source-compatible; users of positional (unnamed-field) struct
literals should see
[Pipelined Ordering & Compatibility Notes](#4-pipelined-ordering--compatibility-notes).

Teams that adopt it should complete these steps before production:

1. **Mapper:** attach `WithExternalVersionFromCAS(event.Cas)` (or `WithExternalVersion(revision)`) to
   full-document `Index` and `Delete` actions only; keep the mapping deterministic per canonical
   `(ClusterKey, IndexName, Routing, ID)`.
2. **Conflict policy:** set `elasticsearch.versionConflictPolicy: ignore_external` when DCP replay or multiple
   writers are expected (the normal at-least-once case). Use `strict` only together with a `SinkResponseHandler`,
   and override policy per named cluster only when clusters genuinely differ.
3. **Observability:** alert on `cbgo_elasticsearch_connector_action_conflict_ignored_total` rate/deviation from
   baseline (and on `action_total_current{result="error"}` / `cbes-rejects` when using `strict`). Implement
   `VersionConflictHandler.OnConflict` if ignored conflicts need a durable audit trail.
4. **Writer inventory:** confirm that every writer to the same `(index, _id, routing)` follows the same version rule,
   or schedule a cutover/migration (e.g., stop the old Java CBES writer before enabling the new mapper).
5. **Tombstone/replay window:** review `index.gc_deletes` against the maximum expected replay or delayed-write window.
6. **Operational test:** exercise a connector restart/rebalance in a test environment and confirm duplicate `409`s are
   handled according to the chosen policy (`ignore_external` advances cleanly; `strict` routes to the handler).

## 1. API & Wire Behavior

External versioning is supported on **full-document `Index` and `Delete`** actions only:

```go
document.NewIndexAction(event.Key, event.Value, nil).
    WithExternalVersionFromCAS(event.Cas) // or .WithExternalVersion(version), .WithExternalGTEVersion*(...)

document.NewDeleteAction(event.Key, nil).
    WithExternalVersionFromCAS(event.Cas) // or .WithExternalGTEVersionFromCAS(event.Cas)
```

Wire output (`"version_type":"external"` or `"version_type":"external_gte"`):

```json
{"index":{"_index":"orders","_id":"42","version":1234567890123456789,"version_type":"external"}}
{"status":"paid","amount":150}
```

* With `version_type: "external"`, Elasticsearch accepts a write only when no live document **or retained delete
  tombstone** for that `(index, _id, routing)` has `_version >=` the submitted version; equal or lower versions return a
  per-item `409 version_conflict_engine_exception`.
* With `version_type: "external_gte"`, Elasticsearch accepts equal or higher versions (`_version <=` the submitted
  version) — including overwriting a live document, deleting at the same version, or recreating a document over an
  equal-version delete tombstone — and returns `409` only when the stored `_version >` the submitted version.

An external-versioned `Delete` (`external` or `external_gte`) against a non-existent ID returns `404 not_found`
(counted as `success`) while still recording a delete tombstone at that external version: lower versions receive `409`
in both modes, while equal versions receive `409` under `external` and are accepted under `external_gte`.

Custom `routing` on `Delete`/`Expiration` must be derived deterministically from `event.Key`: DCP `Expiration`
events arrive with `event.Value == nil`, and Couchbase KV deletes normally carry no document JSON. An unrouted
`Delete` against a routed document targets the wrong shard, receives `404` (counted as success), and leaves the
routed document alive with no tombstone on its shard (consider `_routing.required: true` on routed indices).
Changing a document's routing creates independent `_version` histories across shards.

Unsupported combinations (`DocUpdate`, `ScriptUpdate`, or a non-positive/invalid version) are isolated locally by
`ValidateConcurrency()` at enqueue/send time and routed to `OnError` / `cbes-rejects` (counting on
`action_total_current{result="error"}`, plus `bulk_request_total{result="error"}` for any partition with errors even if
all items failed locally before sending HTTP). An invalid external-version attempt is never downgraded to an
unconditional request.

## 2. Couchbase `uint64` CAS to Elasticsearch `int64` External Version

Couchbase `Event.Cas` is an unsigned 64-bit value, whereas Elasticsearch's `_version` is a signed positive 64-bit
integer (`1..math.MaxInt64` in this connector; `0` is rejected because Couchbase `CAS == 0` indicates an unset value):

```go
func mapper(event couchbase.Event) []document.ESActionDocument {
	if event.IsMutated {
		return []document.ESActionDocument{
			document.NewIndexAction(event.Key, event.Value, nil).
				WithExternalVersionFromCAS(event.Cas),
		}
	}
	if event.IsDeleted || event.IsExpired {
		return []document.ESActionDocument{
			document.NewDeleteAction(event.Key, nil).
				WithExternalVersionFromCAS(event.Cas),
		}
	}
	return nil
}
```

* **No silent drops on overflow:** Because `Mapper` and `BatchMapper` do not return an `error` (and returning `nil`
  acknowledges the skipped event), `WithExternalVersionFromCAS` latches `document.ErrCASVersionOverflow` directly onto
  the returned `ESActionDocument` if `cas == 0` or `cas > math.MaxInt64` (never bit-masking or truncating). The bulk
  processor isolates that action locally and routes it — with its `ID`, `IndexName`, and `Source` intact — to
  `SinkResponseHandler.OnError` (or `cbes-rejects`), or panics fail-stop when no handler is installed. Use
  `document.ExternalVersionFromCAS(cas)` when you also want to inspect `(int64, error)` directly. Note that
  `Mapper`/`BatchMapper` returning `nil` or calling `BatchItem.MarkSkipped()` on a transient enrichment error also
  acknowledges the DCP offset without writing that event.
* **Operational caveats:** read [Before You Enable: Operational Risks & Mitigations](#before-you-enable-operational-risks--mitigations)
  for detection and response. In short:
  * **Both writers must use the same version domain:** Every writer targeting the same `(index, _id, routing)` must
    send comparable external versions (for example, all connectors use `event.Cas` from the same Couchbase document).
    An unversioned writer, or a writer using a different version source, can bypass or invert the protection.
    Every such writer must also emit a semantically complete, deterministic full-document snapshot for **every** CAS,
    not only on equal CAS: a fast-path writer that omits enriched fields on `Index` will silently wipe those fields
    whenever its higher CAS wins, with zero `409` conflict.
  * **Equal versions:** With `version_type: external`, the first successful write wins and a later write with the equal
    version gets `409`. If two mappers produce different payloads for the same version, the result depends on arrival
    order.
  * **HLC & DCP rollbacks:** Couchbase CAS is a Hybrid Logical Clock, not a cross-failover monotonic counter. After an
    unclean failover / DCP rollback, a new active branch can emit authoritative mutations with a lower CAS than writes
    indexed from the orphaned branch; Elasticsearch external versioning rejects those lower versions with `409` until
    the affected documents are reconciled or reindexed.
  * **Expirations have `Value == nil`:** DCP expiration events populate `event.Cas` while `event.Value` is `nil`.
  * **Delete tombstones (`index.gc_deletes`):** Elasticsearch retains delete version tombstones for `index.gc_deletes`
    (default `60s`). Stale mutations arriving after tombstone GC can recreate deleted documents unless `gc_deletes` is
    sized appropriately for your replay window. Having every competing writer emit external-versioned
    `Delete`/`Expiration` actions helps converge if a lagging writer resurrects a document after `index.gc_deletes` and
    then processes the later `Delete`, but does not replace sizing `index.gc_deletes` + periodic source-of-truth
    reconciliation (for example, if a timed-out in-flight request lands after the delete tombstone expires, or during
    index/alias rollover where old writers must be drained/fenced first).

## 3. Conflict Policies, Callbacks & Metrics

Configure cluster-wide external conflict handling via `elasticsearch.versionConflictPolicy` (inherited by named
`elasticsearch.clusters` unless explicitly overridden) and optional per-action overrides via
`WithConflictPolicy(document.ConflictPolicyInherit | ConflictPolicyStrict | ConflictPolicyIgnore)`:

```yaml
elasticsearch:
  urls: ["http://localhost:9200"]
  versionConflictPolicy: ignore_external # "strict" (default) | "ignore_external"
  clusters:
    critical:
      urls: ["http://es-critical:9200"]
      versionConflictPolicy: strict # overrides root ignore_external
```

| Action | Inherit + Cluster `strict` | Inherit + Cluster `ignore_external` | Action `Strict` | Action `Ignore` |
|---|---|---|---|---|
| `Index` / `Delete` + external version | Strict | **Ignore** | Strict | **Ignore** |
| Plain `Index` / `Delete` / `DocUpdate` / `ScriptUpdate` (no external version) | Strict | Strict | Strict | Local validation error (`ErrInvalidConflictPolicy`) |

Policy precedence: action explicit policy → target cluster's effective policy → inherited/default policy → `strict`.

A per-item HTTP `409` is ignored only when **all** of these hold:

1. The action is a valid external-versioned `Index` or `Delete`.
2. Effective policy resolves to **Ignore**.
3. Status is `409` and top-level `error.type` is exactly `version_conflict_engine_exception`.
4. Error metadata is unambiguous (fail-closed: missing/duplicate/conflicting `error` or `type` fields, whole-request
   `409`, or non-external actions are never ignored).

When ignored:

1. The conflict is classified **before** selective retries — ignored conflicts are never retried even if `409` is
   listed in `retry.retryOnStatus`.
2. It increments **`cbgo_elasticsearch_connector_action_conflict_ignored_total{action_type, index_name}`** (`Index`
   maps to `action_type="index"`; `Delete` maps to `"delete"`), leaving
   `cbgo_elasticsearch_connector_action_total_current{result="error"}` untouched.
3. If the registered `SinkResponseHandler` also implements **`elasticsearch.VersionConflictHandler`**, `OnConflict(ctx)`
   is invoked with `ctx.Err` set to `*elasticsearch.VersionConflictError{Status: 409, Type, Reason}`. Handlers that do
   not implement it (including `RejectionLogSinkResponseHandler`) record the metric only; `OnError`, `OnSuccess`, and
   `cbes-rejects` are not used for ignored conflicts.
4. Ignored conflicts do not fail the partition or prevent FIFO DCP acknowledgment by themselves. Other terminal
   failures, callback panics, and shutdown cancellation retain their existing semantics.

> **Response trust boundary:** Like previous releases, the bulk response parser trusts Elasticsearch's top-level
> `errors: false` summary and counts items without inspecting per-item status/error fields in that fast path. Fail-closed
> conflict classification applies to responses that declare `errors: true` (and to malformed/ambiguous error metadata in
> those items). Malformed proxies returning `errors: false` alongside item errors are outside this guarantee.

## 4. Pipelined Ordering & Compatibility Notes

* **Same-key ordering (`concurrentRequest > 1`):** Whenever either a buffered item or an incoming item for the same
  `(ClusterKey, ID, IndexName, Routing)` key uses external versioning (including invalid external-version attempts) or
  an explicit `ConflictPolicyIgnore`, the bulk processor flushes/submits the active batch before appending the new item,
  while `pipeline.activeKeys` serializes in-flight slots for that key and `pendingAcks` preserves FIFO offset
  acknowledgments. `pipeline.activeKeys` only serializes known in-flight bulk requests within a single `*Bulk`
  instance; it is not distributed fencing across connector replicas, client-timed-out requests still executing on
  Elasticsearch, or index alias switches. Ensure mappers emit canonical `(ClusterKey, IndexName, Routing, valid UTF-8 ID)`
  values per target document.
* **Single ingress mode per `*bulk.Bulk`:** `AddActions` and `ProcessBatch` remain supported as before; keep one ingress
  style per `Bulk` instance for predictable ordering.
* **Struct literal note:** `document.ESActionDocument` and `config.Elasticsearch` gained new fields (`concurrency` and
  `VersionConflictPolicy`); non-empty positional (unkeyed) struct literals for either type must be migrated to a
  constructor or a keyed struct literal (`Type: ...`). Per-action external versioning state is stored inline without
  pointers so attaching a version requires no separate heap allocation.
* **Handler consistency:** `BatchItem.Bytes` is encoded at enqueue time before `OnBeforeBulk` runs, while conflict
  classification inspects `BatchItem.Action`. Treat `BatchItems`, `Action`, and `Bytes` as read-only inside
  `OnBeforeBulk`; the only supported mutation is `BatchItem.MarkSkipped()` (document or version changes belong in
  `Mapper`/`BatchMapper`).
* **Default behavior:** Actions without external versioning serialize, retry, and handle `409` exactly as before for
  valid Elasticsearch responses; the default `versionConflictPolicy` is `strict`.

Back to [Tutorial Index](index.md) or [README.md](../README.md).
