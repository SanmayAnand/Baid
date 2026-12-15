# Architecture decision records

Each ADR names the trade-off it accepts, so a later contributor can tell whether the reason
still holds before reversing it. New ADRs copy [000-template.md](000-template.md) and take the
next number; a changed decision gets a new ADR that supersedes the old one.

| ADR | Decision | Status |
| --- | --- | --- |
| [001](001-layer-not-db.md) | BAiD is a layer, not a database | Accepted |
| [002](002-rust-with-tokio.md) | Rust with tokio | Accepted |
| [003](003-statistical-predictor-first.md) | Statistical predictor first; no LLM on the request path | Accepted |
| [004](004-write-through-invalidation.md) | Write-through invalidation with entity versions, TTL as backstop | Accepted |
| [005](005-foyer-cache-tiers.md) | foyer for the RAM and NVMe tiers (one LRU cache per tenant, two priority levels) | Accepted |
| [006](006-mcp-main-surface.md) | MCP server as the main adoption surface | Accepted |
| [007](007-one-adapter-trait.md) | One adapter trait with capability flags | Accepted |
| [008](008-tenant-from-api-key.md) | Tenant comes from the API key, never the request body | Accepted |
| [009](009-fail-open.md) | Fail open on any internal error | Accepted; scope stated by [013](013-direction-safety-and-speed.md) |
| [010](010-apache-2-core.md) | Apache-2.0 core; paid managed service later | Proposed |
| [011](011-write-sequence-staleness.md) | Write sequence numbers instead of per-entity version snapshots (amends 004) | Accepted |
| [012](012-guard-stale-writes-shadow.md) | Report stale writes between sessions, shadow mode first | Accepted |
| [013](013-direction-safety-and-speed.md) | Memory safety first, acceleration kept; BAiD Engine only after teams pay (amends 009) | Accepted |
| [014](014-ledger-api-for-wrappers.md) | How BAiD reaches a team's store: proxy for HTTP and MCP, a ledger-only API for wrappers | Accepted |
| [015](015-sdk-behaviour.md) | SDK behaviour: one session per agent, typed errors, no silent retry of a refused write, BAiD unreachable | Accepted |
| [016](016-audit-log.md) | Audit log: an append-only file per tenant and day on the BAiD host, with a report | Accepted |
| [017](017-record-the-write-on-check.md) | Record the write on check: a reservation closes the wrapper's check-to-report window (amends 014) | Accepted |
| [019](019-mcp-server.md) | The MCP server: two tools over stdio, one BAiD session per client, a note on stale writes | Proposed |
| [020](020-why-and-undo.md) | "Why" and "undo": a bounded write history, explained per entity, and undo for proxy writes | Accepted |
