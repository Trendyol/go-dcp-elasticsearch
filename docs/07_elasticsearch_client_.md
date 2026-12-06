# Chapter 7: Elasticsearch Client

The **Elasticsearch Client** package (`elasticsearch/client/`) is a lightweight, zero-bloat REST client built **directly
on `github.com/valyala/fasthttp`** — without `github.com/elastic/go-elasticsearch`. It supports **Elasticsearch `7.x`,
`8.x`, and `9.x`** natively (no implicit `GET /` product check and no `compatible-with=7` media-type header, which was
removed in ES 9.x).

In multi-cluster deployments, `connector.go` builds **one `*client.Client` per cluster** (the primary cluster under key
`""`, plus one per named entry in `elasticsearch.clusters`) and closes all of them in `connector.Close()`.

## Features

* **Direct `fasthttp` execution** — pools `fasthttp.Request`, `fasthttp.Response`, and request body buffers (capping
  pooled buffer capacity at `16 MiB`), sends exact `Content-Length` via `SetBodyRaw`, and converts `GET` requests with
  a body to `POST`.
* **Elasticsearch `7.x`–`9.x` compatibility** — uses standard `Accept: application/json`,
  `Content-Type: application/x-ndjson` for `/_bulk`, and typeless `/_doc` endpoints (`typeName` is omitted when empty,
  required for ES `8.x`/`9.x`).
* **Round-robin node pool & failover (`discovery.go`)** — distributes requests across healthy nodes, marks failing
  nodes dead with exponential backoff (`1m` initial, capped at `30m`), and falls back to round-robin if all nodes are
  marked dead so traffic recovers automatically.
* **Cluster node auto-discovery (`/_nodes/http`)** — discovers HTTP publish addresses on startup (unless
  `disableDiscoverNodesOnStart: true`) and periodically on `discoverNodesInterval`:
  * Queries `GET /_nodes/http?filter_path=nodes.*.roles,nodes.*.http.publish_address` with failover across each unique
    seed node and a default `10s` total deadline across seed attempts (when `ctx` has no deadline), split across
    remaining seeds so one stalled node cannot starve healthy seeds.
  * Strictly parses IPv4 (`10.0.0.12:9200`), IPv6 (`[::1]:9200`), and single-slash `hostname/ip:port`
    (`es-1.local/10.0.0.12:9200`), rejecting userinfo/query/fragment injection, unspecified IPs (`0.0.0.0`, `[::]`),
    link-local targets (unless a seed is link-local), and HTTPS-to-HTTP downgrades.
  * Includes coordinating-only nodes (`roles: []`), `data`, `data_content`, `data_hot`, `data_warm`, `data_cold`,
    `ingest`, etc.; excludes nodes holding **only** non-serving roles (`master`, `voting_only`, `ml`, `data_frozen`) or
    missing `http.publish_address`.
  * On error (for example HTTP `403` lacking monitor privilege) or empty results, logs a warning and **preserves the
    existing active node list**.
* **Gzip compression** — compresses request bodies once before the retry loop (`Content-Encoding: gzip`) when
  `compressionEnabled: true`, and transparently decompresses gzip responses.
* **Basic Auth & URL safety** — supports `username`/`password` or embedded URL userinfo (`https://user:pass@host:9200`),
  stripping credentials from request URIs and `client.URLs()`.
* **TLS / mTLS (`tls.go`)** — enforces `MinVersion: tls.VersionTLS12`, supports `SkipVerify` (logs a warning), custom
  PEM `CaCert` (`RootCAs`), and client `Cert`/`Key` (`Certificates`, rejecting partial cert/key configs). Configuring
  TLS requires `https://` URLs.
* **Clean shutdown & cancellation** — `Close()` stops background discovery, interrupts active TCP sockets via tracked
  dual-stack dialing, cancels pending retries, and closes idle `fasthttp` connections idempotently via `sync.Once`.
  In-flight `fasthttp` calls honor `ctx.Done()` cancellation and cap response bodies (`maxResponseBodySize`, default
  `64 MiB`, including gzip decompression).

## Client Configuration Fields

Each cluster block (`elasticsearch` and each entry in `elasticsearch.clusters`) accepts these client & transport fields:

```yaml
elasticsearch:
  urls:
    - "http://localhost:9200" # or "https://..."
  username: elastic
  password: changeme

  # fasthttp client settings
  maxConnsPerHost: 512            # default: fasthttp.DefaultMaxConnsPerHost (512)
  maxIdleConnDuration: 10s        # default: fasthttp.DefaultMaxIdleConnDuration (10s)
  readTimeout: 30s                # default: 30s
  writeTimeout: 30s               # default: 30s
  dialTimeout: 5s                 # default: 5s (dual-stack IPv4/IPv6)
  maxConnWaitTimeout: 5s          # default: 5s
  maxResponseBodySize: 67108864   # default: 64 MiB (also bounds gzip expansion)
  maxIdemponentCallAttempts: 1    # default: 1 when zero
  compressionEnabled: false       # gzip request body compression

  # Node auto-discovery (GET /_nodes/http)
  disableDiscoverNodesOnStart: false  # default: false (discovers nodes on start)
  discoverNodesInterval: 5m           # default: 5m

  # Client-level retries (selective bulk retries use BulkSlicesOnce per attempt)
  maxRetries: 5                       # default: math.MaxInt via ApplyDefaults (3 in NewClient when 0)

  # TLS (PEM byte fields CaCert/Cert/Key are Go-struct-only, yaml:"-")
  tls:
    skipVerify: false
```

| Config Field | Default | Description |
|---|---|---|
| `urls` | *(required)* | Seed Elasticsearch node URLs. Credentials embedded in URLs are extracted to Basic Auth and redacted in logs / `URLs()`. |
| `username`, `password` | `""` | Basic HTTP authentication credentials (`password` is masked in startup logs). |
| `maxConnsPerHost` | `512` | Max concurrent connections opened to a single host (`fasthttp.DefaultMaxConnsPerHost`). |
| `maxIdleConnDuration` | `10s` | Idle keep-alive timeout before closing connections (`fasthttp.DefaultMaxIdleConnDuration`). |
| `readTimeout` | `30s` | Per-request socket read timeout (positive duration). |
| `writeTimeout` | `30s` | Per-request socket write timeout (positive duration). |
| `dialTimeout` | `5s` | Dual-stack TCP dial timeout (positive duration). |
| `maxConnWaitTimeout` | `5s` | Max wait for a free connection slot before returning `ErrNoFreeConns` (positive duration). |
| `maxResponseBodySize` | `64 MiB` | Upper bound on response body bytes and gzip decompression expansion. |
| `maxIdemponentCallAttempts` | `1` | Passed to `fasthttp.Client.MaxIdemponentCallAttempts`. |
| `compressionEnabled` | `false` | Enables gzip compression on request bodies (`Content-Encoding: gzip`). |
| `disableDiscoverNodesOnStart` | `false` | When `true`, skips initial `/_nodes/http` discovery during client creation. |
| `discoverNodesInterval` | `5m` | Interval for background `/_nodes/http` discovery with `+0..10%` jitter (`0s` disables periodic polling; negative values and `math.MaxInt64` are rejected by `Config.Validate()`). Direct `client.NewClient` callers treat `<= 0` as disabled. |
| `maxRetries` | `math.MaxInt` | Retry count on transport errors and HTTP `502`/`503`/`504` (`NewClient` defaults `0` to `3`). When `retry.enabled` is `true`, selective bulk retries call `BulkSlicesOnce` so non-bulk callers sharing the client retain retry/failover. |
| `tls.skipVerify` | `false` | Sets `tls.Config.InsecureSkipVerify` (dev only). |
| `TLS.CaCert`, `TLS.Cert`, `TLS.Key` | `nil` | PEM-encoded `[]byte` for custom CA / mTLS (**Go struct only**, tagged `yaml:"-" json:"-"`). |

## Client API (`elasticsearch/client/client.go`)

Constructors:

* `client.NewClient(cfg client.Config) (*client.Client, error)` (accepts optional `Transport http.RoundTripper` for unit-test stubbing)
* `client.NewElasticClient(cfg *config.Config) (*client.Client, error)`
* `client.NewElasticClientFromElasticsearch(es *config.Elasticsearch) (*client.Client, error)` — when `es.Retry.Enabled` is `true`, disables client-level retries only on bulk endpoints (`Bulk`, `BulkWithContext`, `BulkSlices`) while preserving client retries/failover for non-bulk calls (and selective bulk retries call `BulkSlicesOnce`).

Methods on `*client.Client`:

* `Bulk(body io.Reader) (*Response, error)` / `BulkWithContext(ctx, body)` / `BulkSlices(ctx, slices [][]byte)` / `BulkSlicesOnce(ctx, slices [][]byte)` — `POST /_bulk?filter_path=errors,items.*.status,items.*.error,items.*._id,items.*._index` (`application/x-ndjson`; `BulkSlices` assembles into one pre-sized pooled buffer without per-slice `io.Reader` overhead; `BulkSlicesOnce` runs a single HTTP attempt without client-level retry)
* `Response.Preview(maxBytes int) string` — UTF-8-safe bounded status/body preview for error logs and panics
* `Index(ctx, index, docID string, body io.Reader, refresh string) (*Response, error)` — `POST /<index>/_doc` or `PUT /<index>/_doc/<docID>`
* `IndicesExists(ctx, index string) (*Response, error)` — `HEAD /<index>`
* `IndicesCreate(ctx, index string, body io.Reader) (*Response, error)` — `PUT /<index>`
* `Count(ctx, index string, body io.Reader) (*Response, error)` — `GET` (or `POST` when `body != nil`) `/<index>/_count` (or `/_count` when `index` is empty)
* `Info(ctx) (*Response, error)` — `GET /`
* `DiscoverNodes(ctx) error` — refreshes pool from `GET /_nodes/http`
* `Do(ctx, method, path, rawQuery string, body io.Reader, contentType string) (*Response, error)` — general REST helper for custom lookups (e.g. `_search`, `_mget`, `_doc/<id>`)
* `URLs() []string` — active node base URLs without credentials
* `Close()` — stops discovery loop and closes idle connections

`Response` exposes `StatusCode`, `Header`, `Body`, `Status()`, `IsError()`, zero-copy `Bytes()`, and repeatable
`String()` (preserving `Body` after reading).

## Accessing Clients in Custom Code

* **`couchbase.Event.ElasticsearchClient`** — default cluster `*client.Client` (`""`) inside `Mapper`.
* **`SinkResponseHandlerInitContext`** — `ElasticsearchClient` (default cluster) and
  `ElasticsearchClients` (`map[string]*client.Client` keyed by normalized cluster name, `""` for default).

## Sequence Diagram

```mermaid
sequenceDiagram
    participant Bulk as Bulk Processor
    participant Client as client.Client (nodePool)
    participant FastHTTP as fasthttp.Client (+ TLS)
    participant ES as Elasticsearch 7.x-9.x

    opt DiscoverNodesOnStart / DiscoverNodesInterval
        Client->>FastHTTP: GET /_nodes/http
        FastHTTP->>ES: Query cluster HTTP nodes
        ES-->>Client: Publish addresses & roles
        Note over Client: Filter serving nodes & update nodePool
    end
    Bulk->>Client: BulkSlices(ctx, slices)
    Note over Client: Buffer payload once (+ optional gzip)
    Client->>FastHTTP: POST /_bulk?filter_path=... to next live node
    FastHTTP->>ES: HTTP request (exact Content-Length)
    ES-->>FastHTTP: HTTP response
    Note over FastHTTP: Copy response bytes before ReleaseResponse
    FastHTTP-->>Client: *client.Response
    Client-->>Bulk: *client.Response, error
```

## Summary

`elasticsearch/client` provides a compact, native `fasthttp` Elasticsearch client compatible with Elasticsearch `7.x`,
`8.x`, and `9.x`, featuring round-robin pooling, dead-node backoff/failover, `/_nodes/http` auto-discovery, gzip
compression, TLS/mTLS, Basic Auth, SSRF-hardened discovery and dial-time IP checks, clean goroutine shutdown, and bulk-only retry coordination with the selective bulk retry layer.

[Next Chapter: Sink Response Handler](08_sink_response_handler_.md)
