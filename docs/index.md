# Tutorial: go-dcp-elasticsearch

`go-dcp-elasticsearch` acts as a **bridge** between Couchbase and Elasticsearch. It streams document changes from a
Couchbase bucket using Couchbase's Database Change Protocol (DCP) via [`go-dcp`](https://github.com/Trendyol/go-dcp)
(`v1.4.2`), transforms them into Elasticsearch actions, writes them efficiently in **batched** requests (with optional
multi-cluster routing and selective per-cluster retries), and advances DCP checkpoints only after Elasticsearch writes
complete.

See [README.md](../README.md) for the quick-start configuration table, benchmarks, and exposed Prometheus metrics.

## Visual Overview

```mermaid
flowchart TD
    A0["Connector (go-dcp v1.4.2)"]
    A1["Config (YAML / Go Struct)"]
    A2["Couchbase Event / Batch"]
    A3["Mapper / BatchMapper"]
    A4["Elasticsearch Action Document"]
    A5["Bulk Processor (Multi-Cluster & Retry)"]
    A6["Elasticsearch Client (fasthttp)"]
    A7["Sink Response Handler"]

    A0 -- "Uses Config" --> A1
    A0 -- "Receives via BatchConsumer (on TypedConsumer)" --> A2
    A0 -- "Invokes" --> A3
    A3 -- "Produces" --> A4
    A0 -- "Flushes via" --> A5
    A4 -- "Partitioned & Deduplicated by" --> A5
    A5 -- "Sends Bulk API Requests via" --> A6
    A5 -- "Calls OnBeforeBulk / OnSuccess / OnConflict / OnError / OnAfterBulk" --> A7
    A7 -- "Optional Rejection Log via" --> A6
    A5 -- "Acks & Commits Checkpoints After Flush" --> A0
```

## Chapters

1. [Couchbase Event](01_couchbase_event_.md)
2. [Elasticsearch Action Document](02_elasticsearch_action_document_.md)
3. [Connector](03_connector_.md)
4. [Config](04_config_.md)
5. [Mapper](05_mapper_.md)
6. [Bulk Processor](06_bulk_processor_.md)
7. [Elasticsearch Client](07_elasticsearch_client_.md)
8. [Sink Response Handler](08_sink_response_handler_.md)
9. [Migrating from Java CBES](09_migration_from_java_cbes_.md)
10. [External Versioning and Conflict Policies](10_concurrency_and_versioning_.md)
