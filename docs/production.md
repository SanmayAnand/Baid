# Running BAiD in production

This guide takes BAiD from the README's quick start to a server your agents depend on: the
binary, the config and its secrets, the stores, systemd, TLS, monitoring and alerts, and day
two operations. Every step was run against Neo4j 5.26 and SeaweedFS 3.97 from `deploy/`.

## Before you start: one process per tenant

BAiD keeps what each session has read (the ledger), the write history for why and undo, and
its cache in the process's memory. So:

- **Each tenant is served by exactly one BAiD process.** Two replicas would keep two ledgers,
  and a stale write checked by one would never see the reads recorded by the other. Do not
  put a tenant behind a load balancer with several BAiD instances. Different tenants can
  live on different processes.
- **A restart forgets the ledger, the cache and the write history.** It is safe: the cache
  refills from the store, and a session that has not read since the restart has its writes
  reported as `unchecked` instead of being checked. The audit log is on disk and stays.
- **Writes must go through BAiD** (HTTP, the SDK, MCP or a store wrapper). A writer that goes
  straight to the store is never checked, and the cache can answer from before its write for
  up to the tenant's `ttl`. The freshness probe ([below](#find-writers-that-bypass-baid))
  finds such writers.

## 1. Install the binary

From a release (once one is published, see [RELEASING.md](../RELEASING.md)): download the
archive for your platform and `SHA256SUMS` from the GitHub release, then check and unpack it.

```sh
sha256sum --check --ignore-missing SHA256SUMS
tar -xzf baid-v0.1.0-x86_64-unknown-linux-gnu.tar.gz
sudo install -m 0755 baid-v0.1.0-x86_64-unknown-linux-gnu/baid /usr/local/bin/baid
baid --version
```

Or build it: `cargo build --release --locked -p server --bin baid --features otlp` (the
`otlp` feature adds trace export; release builds include it).

## 2. Configuration and secrets

One TOML file; every secret lives in an environment variable that the file names. This config
serves a support team on Neo4j and a research team on S3:

```toml
# /etc/baid/baid.toml
[server]
listen = "127.0.0.1:7070"         # the reverse proxy in front terminates TLS
admin_listen = "127.0.0.1:7071"   # no authentication: keep it off the network

[cache]
ram_bytes = "1GiB"

[audit]
dir = "/var/lib/baid/audit"
retention = "30d"

[[tenants]]
id = "support"
api_key_env = "BAID_KEY_SUPPORT"
adapter = "bolt"
adapter_url = "bolt://neo4j.internal:7687"
adapter_user_env = "NEO4J_USER"
adapter_password_env = "NEO4J_PASSWORD"
guard = "shadow"
freshness_sample = 0.01

[[tenants]]
id = "research"
api_key_env = "BAID_KEY_RESEARCH"
adapter = "s3"
adapter_url = "s3://team-memory/research?region=eu-west-1"
adapter_user_env = "S3_ACCESS_KEY"
adapter_password_env = "S3_SECRET_KEY"
guard = "shadow"
```

```sh
# /etc/baid/baid.env, mode 0600, owned by root
BAID_KEY_SUPPORT=<at least 16 random characters>
BAID_KEY_RESEARCH=<another key>
NEO4J_USER=baid
NEO4J_PASSWORD=<...>
S3_ACCESS_KEY=<...>
S3_SECRET_KEY=<...>
```

Make keys with `openssl rand -hex 24`. Each tenant has its own key; the tenant comes only from
the key, never from the request. Any setting can be overridden from the environment
(`BAID_SERVER__LISTEN=...`; two underscores between levels). The full list of tenant settings
is in the README's [Configuration](../README.md#configuration) section.

Check the file, its secrets and every store before starting:

```sh
set -a; . /etc/baid/baid.env; set +a
baid -c /etc/baid/baid.toml check-config --connect
# baid.toml: ok (2 tenant(s))
# store of support (bolt): reached in 43 ms
# store of research (s3): reached in 34 ms
# audit log: on, in /var/lib/baid/audit, kept 30 days
```

`--connect` makes one round trip to each tenant's store and exits with an error naming any it
could not reach, with the store's own reason (`authentication failed`, `SignatureDoesNotMatch`,
a refused connection...). Without it, `check-config` checks only the file and the secrets,
which is what the service runs before every start (step 4): BAiD should still start while a
store is down, and serve the other tenants.

## 3. The stores

**Neo4j.** Give BAiD its own user with read and write access to the database. BAiD creates
its indexes on first use. Set `db.transaction.timeout` to 60 s or less (in `neo4j.conf`):
Neo4j's default is unlimited, and BAiD needs the server to end a transaction it has stopped
waiting for ([details](../deploy/README.md#required-neo4j-setting-dbtransactiontimeout)).
On a brand-new database, creating the indexes can take longer than the default
`backend_timeout` of 2 s, so the very first call or two may fail with a retryable 503; after
that, and after every later restart, calls are normal.

BAiD connects with `bolt://` or `neo4j://` only, which is **unencrypted**: keep Neo4j and BAiD
on a private network (the same host, a VPC subnet or a VPN).

**S3.** `s3://bucket/prefix`, with `?region=` for AWS and `?endpoint=http://host:port` for an
S3-compatible store (SeaweedFS, Ceph, R2...). Without `adapter_user_env` and
`adapter_password_env`, the standard `AWS_*` variables are used. The credentials need
`GetObject`, `PutObject`, `DeleteObject` and `ListBucket` on the prefix. Unfiltered searches
on S3 scan only the newest 1,000 memories; searches that name entities read just those
entities' markers.

## 4. Run it under systemd

```ini
# /etc/systemd/system/baid.service
[Unit]
Description=BAiD
After=network-online.target
Wants=network-online.target

[Service]
User=baid
Group=baid
EnvironmentFile=/etc/baid/baid.env
Environment=BAID_LOG=info
ExecStartPre=/usr/local/bin/baid -c /etc/baid/baid.toml check-config
ExecStart=/usr/local/bin/baid -c /etc/baid/baid.toml serve
ExecReload=/bin/kill -HUP $MAINPID
Restart=on-failure
RestartSec=5
# SIGTERM: stop accepting, finish in-flight requests, flush the audit log.
KillSignal=SIGTERM
TimeoutStopSec=30
StateDirectory=baid
NoNewPrivileges=true
ProtectSystem=strict
ProtectHome=true
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

```sh
sudo useradd --system --no-create-home baid
sudo systemctl daemon-reload && sudo systemctl enable --now baid
curl -s http://127.0.0.1:7070/readyz    # {"status":"ready"}

# one recall per tenant reaches its store: a wrong password or address fails here
curl -s http://127.0.0.1:7070/v1/recall -H "Authorization: Bearer $BAID_KEY_SUPPORT" \
  -H 'content-type: application/json' -d '{"session_id":"smoke","query":"smoke test"}'
# {"items":[],"tokens":0,"dropped":0,"cache":"miss"}
```

A store problem comes back as `502 backend_error` naming the cause, such as `authentication
failed` for a wrong Neo4j password.

`StateDirectory=baid` creates `/var/lib/baid` for the audit log. Logs go to the journal
(`journalctl -u baid`).

## 5. Network and TLS

- **Public listener (7070):** the API (`/v1/...`) and MCP (`/mcp`), authenticated by API key.
  BAiD speaks plain HTTP, so put TLS in front. With Caddy, which gets the certificate itself:

  ```text
  baid.example.com {
      reverse_proxy 127.0.0.1:7070
  }
  ```

  Agents then use `https://baid.example.com` (SDK `BAID_URL`, MCP URL
  `https://baid.example.com/mcp`).
- **Admin listener (7071):** `/metrics`, `/reload`, `/flush`, `/undo`, `/audit`, and the
  detailed `/readyz`. It has **no authentication**: anyone who reaches it can flush caches and
  undo writes. Keep it on 127.0.0.1, or on a private interface that only Prometheus and your
  operators can reach.
- **Health checks** for the proxy or orchestrator: `GET /healthz` is 200 while the process
  runs. `GET /readyz` is 200 `{"status":"ready"}`, 200 `{"status":"degraded"}` while a
  store's circuit breaker is open or a tenant bypasses its cache (it keeps serving), and 503
  only while shutting down. The admin `/readyz` names the affected tenants and why.

## 6. Monitoring and alerts

Scrape the admin port as job `baid` (the dashboards and alerts select on it):

```yaml
# prometheus.yml
rule_files:
  - /etc/prometheus/baid-alerts.yml
scrape_configs:
  - job_name: baid
    static_configs:
      - targets: ["127.0.0.1:7071"]
```

- **Dashboards:** import `deploy/grafana/dashboards/engine.json` and `guard.json` with a
  Prometheus data source whose uid is `prometheus`. *BAiD engine* covers recalls, errors,
  the cache, freshness probes and prefetch; *BAiD memory safety* covers stale writes,
  refusals, unchecked writes, reservations, undo, the write history and the audit log.
- **Alerts:** copy `deploy/prometheus/alerts.yml` to `/etc/prometheus/baid-alerts.yml`.
  It pages when BAiD is down or more than 5% of recalls fail, opens a ticket when a tenant is
  stuck bypassing its cache, the engine keeps reporting internal errors or the audit log
  drops events, and flags writes made outside BAiD. Check it with
  `promtool check rules baid-alerts.yml`.
- **Logs:** `BAID_LOG` takes `tracing` filters (`info`, `warn`, `server=debug`).
- **Traces:** set `[telemetry] otlp_endpoint = "http://otel-collector:4317"` (needs a build
  with `otlp`, as release builds are). Spans carry the route, status and cache outcome, never
  memory text, keys or session ids.

## 7. Rolling out the guard

1. Start every tenant in `guard = "shadow"`. Writes are never refused; stale ones are reported
   to the caller, counted and written to the audit log.
2. Watch *BAiD memory safety* for a few days. Many `unchecked` writes mean agents write
   entities they never recalled through BAiD, or name no entities: fix that first, since the
   guard can only check what it saw. `baid audit report --tenant support` (or the admin
   `/audit/support/report`) gives a report per day, entity and session.
3. Switch a tenant to `guard = "protect"` and reload. Stale writes are now refused with
   `409 stale_write`, and the SDK, the LangGraph wrapper and the MCP tools tell the agent to
   recall and try again.

### Find writers that bypass BAiD

`freshness_sample = 0.01` re-reads 1% of cache hits from the store in the background. A cached
answer the store contradicts is evicted and counted in `baid_stale_detected_total` (alert
`BaidWritesOutsideBaid`). It costs one store read per sampled hit; set it back to `0` once
every writer goes through BAiD.

## 8. Day two

| Task | How |
| --- | --- |
| Change tenant settings, add or remove a tenant | Edit the file, then `systemctl reload baid` (SIGHUP) or `curl -X POST 127.0.0.1:7071/reload`. The response lists what changed. If the tenant allocations exceed the running cache RAM limit, BAiD refuses the entire reload. Restart to raise that limit. `[server]`, `[cache]`, `[telemetry]` and `[audit]` need a restart. |
| Rotate a tenant's API key | A tenant has one key at a time, and the environment is read only at start. Add the new key to `baid.env` under a new variable name and restart; then point `api_key_env` at it and reload. The old key stops working at that reload, so switch the agents right after. |
| Something wrote to the store directly | `curl -X POST 127.0.0.1:7071/flush/support` drops the tenant's cache (`/flush` for every tenant). |
| Undo a stale write | `why` (SDK, MCP or `GET /v1/entities/{entity}/history`) shows who wrote what on which view; `POST /undo/support` on the admin listener deletes it, with a dry run first ([ADR-020](adr/020-why-and-undo.md)). |
| Upgrade | Install the new binary, `systemctl restart baid`. Shutdown drains in-flight requests and flushes the audit log; sessions start fresh (see [the top](#before-you-start-one-process-per-tenant)). Read the release notes first: config changes are listed at the top. |
| Back up | Your stores hold everything BAiD cannot rebuild. Back up `/var/lib/baid/audit` if you keep the audit log for compliance. |

## Known limits

- One process per tenant; the ledger and the write history are in memory (above).
- No TLS on the connection to Neo4j; plain HTTP on BAiD's own listeners.
- The admin listener has no authentication.
- The guard sees only writes made through BAiD, and checks only entities the writing session
  read through BAiD. Everything it could not check is counted as `unchecked`.
