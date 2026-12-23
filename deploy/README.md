# deploy/

## Local stack (`docker-compose.yml`)

The backends BAiD sits in front of, plus metrics, for development and benchmarks.

| Service | Image | Ports (127.0.0.1 only) | Used for |
| --- | --- | --- | --- |
| Neo4j | `neo4j:5.26-community` (LTS) | 7474 browser, 7687 Bolt | Graph memory backend (Bolt adapter, T11) |
| SeaweedFS | `chrislusf/seaweedfs:3.97` | 8333 S3 API | Object-store memory backend (S3 adapter, T12) |
| Prometheus | `prom/prometheus:v3.5.0` | 9090 | Scrapes BAiD's admin port `/metrics` |
| Grafana | `grafana/grafana:12.1.1` | 3000 | BAiD engine and memory safety dashboards; anonymous read-only access |

```bash
just up      # start and wait until every service is healthy
just ps      # status
just logs    # follow logs (just logs neo4j for one service)
just down    # stop; data volumes are kept
```

To wipe all local data as well, run `docker compose -f deploy/docker-compose.yml down -v`.
This deletes the Neo4j, SeaweedFS, Prometheus and Grafana volumes.

### Credentials

Development defaults. Neo4j and Grafana can be overridden in `deploy/.env` (copy
`.env.example`; `.env` is not committed); the S3 keys are in `deploy/seaweedfs/s3.json`:

| Service | User | Password |
| --- | --- | --- |
| Neo4j | `neo4j` | `baid-dev-password` |
| SeaweedFS (S3) | access key `baid` | secret key `baid-dev-password` (in `seaweedfs/s3.json`) |
| Grafana | `admin` | `baid-dev-password` |

Every port is bound to `127.0.0.1`, so none of this is reachable from the network.

### Required Neo4j setting: `db.transaction.timeout`

The Bolt adapter never abandons a Bolt exchange halfway: when a caller times out, its
transaction keeps running on its own until it finishes (plan G29). The adapter's driver,
neo4rs 0.8, cannot give a transaction its own timeout, so the server must bound them. Set
`db.transaction.timeout` on **any** Neo4j that BAiD uses, to at most the adapter's
`detached_limit` (60 s). Neo4j's default, `0s`, means unlimited.

The compose file sets it to 30 s (`NEO4J_db_transaction_timeout`). Elsewhere, set it in
`neo4j.conf`, or at runtime with `CALL dbms.setConfigValue('db.transaction.timeout', '30s')`,
which is not persisted across restarts. BAiD reads the setting on first use and logs a warning
when it is unlimited, unreadable or above `detached_limit`. In that case, a transaction that
outlives `detached_limit` is abandoned by the client: the connection pool is replaced, and the
old connection closes. The server only rolls the transaction back once that connection is
closed.

### BAiD itself

BAiD runs on the host (`cargo run -p server -- -c baid.toml`). Prometheus reaches its admin
port's `/metrics` at `host.docker.internal:7071`; the `baid` target shows as down while BAiD
is not running.

Grafana provisions two dashboards from `grafana/dashboards/`:

- **BAiD engine**: recall outcomes (`hit`, `miss`, `partial`, `stale`, `error`), internal
  errors and component trips, reservation endings, stale answers served while the store
  failed, cache bypass and admin flushes, freshness probes, prefetch tasks, what happened to
  prefetched entries (used, left unused, pending; precision and waste), and store batching
  (Neo4j batch statements, S3 requests saved).
- **BAiD memory safety**: stale writes, refusals and stale reads over the selected range and
  as rates, writes the check could not cover, reservations, undo outcomes, the write history,
  and the audit log.

HTTP rejections before the engine runs are visible in request traces. The dashboards work
with any Prometheus that scrapes BAiD's admin `/metrics` as job `baid`: import the JSON files
with a Prometheus data source whose uid is `prometheus`. `cargo test -p server --test dashboards`
checks every query against a real scrape (metric names, counters versus gauges, labels).

The engine dashboard divides total used and wasted entries by total fills across all
BAiD instances. For example, if one instance uses its only fill and another wastes all
nine of its fills, the panel shows 10% precision and 90% waste. Pending fills count
toward the total. Each process resets its counters on restart.

Prometheus also loads `prometheus/alerts.yml`, the alert rules described in
[docs/production.md](../docs/production.md#6-monitoring-and-alerts); the same test checks
their queries.

### Export traces

Build with `cargo build --release -p server --features otlp`. Set the collector address
in the server configuration or in `BAID_TELEMETRY__OTLP_ENDPOINT`.

```toml
[telemetry]
otlp_endpoint = "http://127.0.0.1:4317"
```

BAiD sends OTLP/gRPC batches with service name `baid` and flushes at shutdown. The
collector receives the HTTP method, route template and response status, plus nested recall
and remember operations. Recall spans carry the cache outcome. An incoming W3C
`traceparent` can join the request to a caller's trace. Memory contents, API keys, raw
URLs and session identifiers are excluded from these spans. `BAID_LOG` controls local
log output independently. Omitting the endpoint leaves export off. A binary built
without the feature reports a configuration error if an endpoint is set.

To check the wire output with Lean 4.8, run these commands from the repository root.

```sh
BAID_LOG=off BAID_TEST_TRACE_CAPTURE=/tmp/baid-otlp.json \
  cargo test --locked -p server --features otlp --test otlp
lean --run crates/server/tests/lean/Telemetry.lean /tmp/baid-otlp.json
```

### Why SeaweedFS, not MinIO

The spec names MinIO, but MinIO no longer publishes container images (the `minio/minio`
repository is gone from Docker Hub and quay.io). SeaweedFS is Apache-2.0, runs as one
container and speaks the S3 API, which is all the S3 adapter uses. Any S3-compatible store
works the same way.

## Later

Helm charts for the sidecar and shared-service topologies.
