# ADR-014: How BAiD reaches a team's store: proxy for HTTP and MCP, a ledger-only API for wrappers

## Context

Today BAiD's stale-write detection works as a proxy: agents call BAiD's `recall` and `remember`, and BAiD reads
and writes the store through an adapter (Neo4j, S3, in-memory). BAiD sees every write inline.

Most teams that share memory between agents use a store client inside their framework, such
as a LangGraph `BaseStore` on Postgres. Putting BAiD in the proxy path there has two problems:

- **The data model does not match.** LangGraph's `get` is a key lookup, its `search` is a
  namespace prefix with filters and an optional vector query, and its rows live in
  LangGraph's own tables. BAiD's recall is a text search with entity filters over BAiD's own
  layout. A Postgres adapter (plan TG5) would have to reproduce LangGraph's tables and query
  semantics exactly.
- **Fallback becomes risky.** If BAiD is down, a proxy-based wrapper can only keep the agents
  writing by going to the store directly. That works only if BAiD writes exactly the same
  rows the store client would, which ties BAiD to every framework's schema.

## Decision

Two ways to reach the store, for two kinds of client:

1. **Proxy, for HTTP and MCP users.** Unchanged: `recall` and `remember` go through BAiD,
   which calls the store through an adapter and checks writes inline (ADR-012).
2. **A ledger-only API, for store wrappers in the SDK.** The wrapper reads and writes the
   team's own store itself, through the client it wraps. It tells BAiD:
   - what it read: the entities (for LangGraph, derived from namespace and key) and the
     session that read them, recorded as seen at BAiD's current write number;
   - what it is about to write: BAiD checks the entities against the ledger exactly as for
     `remember`, answers with the stale entities (shadow) or a refusal (protect), and the
     wrapper does the write only if allowed;
   - that the write was applied, so BAiD gives it a write number and records who made it.

   No memory content passes through BAiD in this mode, and BAiD's cache is not read; a
   reported write still invalidates BAiD's cached recalls for its entities, so proxy and
   wrapper clients can share a tenant. The endpoints (plan C5, added to `api/openapi.yaml`
   additively) are `POST /v1/ledger/reads`, `POST /v1/ledger/check` and
   `POST /v1/ledger/writes`; ADR-012 lists their limits.

3. **TG5, the Postgres adapter, is deferred** until a team needs the proxy path on Postgres.

## Consequences

- **In wrapper mode, BAiD is never inline on production writes.** The team's store client
  writes to the team's store. If BAiD is slow, down or wrong, the wrapper can always fall back
  to writing directly (ADR-015 decides how that is counted and reported).
- **The window between check and write is wider.** In proxy mode, two writes can both pass the
  check only if both checks run within one store round trip (ADR-012). In wrapper mode the
  window also includes the wrapper's own write and its report back to BAiD, so more
  concurrent stale writes can slip through in protect mode. Shadow-mode reporting is affected
  the same way. Benchmarks must measure this separately from proxy mode. ADR-017 closes this
  window for key reads: a check can reserve the write it lets through.
- Writes the wrapper makes but fails to report (BAiD unreachable after the write) are invisible
  to the ledger, like writes that bypass BAiD today. The wrapper counts them as unguarded.
- Stale-write detection on a new framework needs only a wrapper in the SDK, not a new adapter in the server.
- The proxy path, adapters and cache keep working unchanged for HTTP and MCP users.

**Future work.** A Postgres wrapper could run the check inside the database transaction, for
example by keeping the entity write numbers in a table the wrapper locks or reads with
`SELECT ... FOR UPDATE` in the same transaction as the write. That closes the check-to-write
window for Postgres, search results included. It needs its own ADR (ADR-018).

## Status

Accepted (2026-11-28). Amended by ADR-017 (reservations on check).
