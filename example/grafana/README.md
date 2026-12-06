# Grafana & Prometheus Example

Local observability stack running `go-dcp-elasticsearch` with Couchbase Server (`7.6.5`), Elasticsearch (`9.2.1` by
default; override with `ES_VERSION=7.17.28` or `8.18.1`), Prometheus (`v3.16.0`), and Grafana (`13.3.2`) with a
pre-provisioned **Go DCP Elasticsearch Dashboard**. All published ports bind to `127.0.0.1` for local-only access.

## Quick Start

```bash
cd example/grafana
docker compose up --build
```

Once healthy:

* **Grafana:** <http://localhost:3000> (anonymous Admin enabled; opens directly to the dashboard)
* **Prometheus:** <http://localhost:9090>
* **Connector `/metrics`:** <http://localhost:8080/metrics>

To stop and remove volumes:

```bash
docker compose down -v --remove-orphans
```

## Importing `dashboard.json` into an Existing Grafana

Use [grafana/provisioning/dashboards/dashboard.json](grafana/provisioning/dashboards/dashboard.json). The dashboard
uses a `${datasource}` Prometheus variable (no hardcoded datasource UID) plus multi-value filters for `bucket`,
`group`, `instance`, `cluster`, `index`, and `vbId`.

## Dashboard Screenshots

### Overview, Elasticsearch Sink & Latency
![Overview, Elasticsearch Sink & Latency](./grafana/grafana-1.png)

### DCP Throughput, Lag & Checkpoints
![DCP Throughput, Lag & Checkpoints](./grafana/grafana-2.png)

### Membership, Collections & Go Runtime
![Membership, Collections & Go Runtime](./grafana/grafana-3.png)
