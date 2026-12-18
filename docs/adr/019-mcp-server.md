# ADR-019: The MCP server: two tools over stdio, one BAiD session per client, a note on stale writes

## Context

MCP is BAiD's main adoption surface (ADR-006): an agent that can call MCP tools gets shared
memory without code changes. The code architecture (section 5.2) plans two transports on
rmcp, the official Rust SDK: Streamable HTTP mounted inside the server at `/mcp`, and a
stdio bridge for clients that only launch local processes, forwarding each call to the HTTP
API. Plan task P3 asks for the `recall` and `remember` tools and a short note when a write
was stale, and is done when the stdio bridge works from an MCP client.

Mounting MCP inside the server needs the engine behind a trait the `mcp` crate can call
without depending on the cache or executor (G7: a `MemoryService` trait in baid-core), and
MCP-level authentication for remote clients. The stdio bridge needs neither: it is an HTTP
client, like the Python SDK.

What is left to decide: which transport comes first, what a BAiD session is for an MCP
client, how stale-write findings reach the model, and how failures look.

## Decision

**The stdio bridge first.** `baid mcp` serves the tools over stdin and stdout and forwards
each call to BAiD's public HTTP API (`crates/mcp`, rmcp 3). It holds no logic of its own
beyond turning answers into text, so the stale-write check, the guard mode and every other
rule stay in the server and cannot drift between the MCP, HTTP and SDK surfaces.
Streamable HTTP at `/mcp` waits until a team needs a hosted MCP endpoint; it brings G7 and
MCP authentication with it.

**One session per bridge process.** An MCP client launches one stdio server per connection,
so the bridge makes one session id at start, `<name>-<12 hex digits>` as the SDK does
(ADR-015; `--session <name>`, default `mcp`), uses it for every call, and ends it
(`DELETE /v1/sessions/{id}`, best effort, 2 s) when the client disconnects or on Ctrl-C.
Several agents need several bridges; agents sharing one bridge share one session, which
weakens detection exactly as ADR-015 describes.

**Two tools, few arguments.**

| Tool | Arguments | Maps to |
| --- | --- | --- |
| `recall` | `query`; optional `entities`, `token_budget` | `POST /v1/recall` (`entities` as `entity_ids`) |
| `remember` | `fact`; optional `entities`, `based_on` | `POST /v1/remember`, with a new idempotency key per call |

Unknown arguments are refused by the tool's schema. `recall` is marked read-only. Labels,
`as_of`, `since` and `max_staleness_ms` are left out to keep the choice small for the
model; adding an argument later is backwards compatible.

**What the model reads.** Plain text, short, and every note says what to do next:

- `recall`: the items, most relevant first, each with the entities it is about and its
  `as_of`; how many were left out; a note when the answer is a stale-if-error copy.
- `remember` stored: `Saved (id ...).`, then one note per kind of finding: entities that
  changed after this session last read them (with the session that changed them),
  entities another agent is writing right now (`pending`), `based_on` entities that changed
  (stale reads), unchecked entities (another agent wrote them and this session never
  recalled them), and a tip when the call named no entities. Each note says the fact was
  saved anyway and to recall the named entities and check it still holds.
- `remember` refused (guard = protect, `409 stale_write`): a tool error (`isError: true`)
  that says what changed and by whom, and to recall those entities, rebuild the fact from
  what they say now, and call remember again. The bridge never resends a refused write.

The SDK logs shadow-mode findings rather than returning them to the agent's logic
(ADR-015), so that shadow mode does not change what the agent does. Through MCP the model
*is* the agent's logic, and the tool result is the only channel to it, so the note goes
there: shadow mode still never refuses a write, but the model is told. This follows the
plan's "a short note when a write was stale"; a team that wants shadow mode silent towards
the model would need a flag, not built.

**Failures are tool errors**, so the model sees them and can say so; MCP protocol errors are
kept for malformed calls. Retries follow ADR-015: errors marked `retryable` and no answer
from BAiD, at most 3 tries within 15 s, with full jitter; the idempotency key makes a
retried `remember` safe. A wrong API key says the setup must be fixed; an unreachable BAiD
gives the address tried.

**Configuration.** `--url` (or `BAID_URL`, default `http://localhost:7070`) and the API key
from `BAID_API_KEY` only: a flag would show in process lists. Timeouts as the SDK: 10 s per
request, 2 s to connect. Logs go to stderr, since stdout carries the protocol. At start the
bridge checks the URL and key (`/v1/whoami`) and logs a warning if that fails, but still
starts: the MCP client may launch it before BAiD is up, and each tool call reports the
failure.

## Consequences

- Any MCP client that launches local servers can use BAiD with one config entry
  (`baid mcp`, `BAID_API_KEY`), and gets stale-write detection with no code.
- The model is told about stale writes in both modes; in protect mode it is told what to
  do instead of the write landing. Whether models follow the notes is measured only by the
  tests' wording checks today; the spec's description experiment (memharness running the
  same task with two descriptions) is not built.
- One local HTTP hop per tool call, on top of the client's stdio round trip.
- Clients that only speak remote MCP (Streamable HTTP) cannot use BAiD until `/mcp` exists.
- The bridge cannot tell agents apart behind one connection; a client that runs several
  agents through one bridge reports them as one session.
- Tested (`crates/server/tests/mcp.rs`) with rmcp's own client against a real BAiD on local
  ports, in process and through the `baid` binary over stdio. Also driven by hand: two
  `baid mcp` processes fed raw JSON-RPC lines (protocol 2025-06-18) against a running
  `baid` in protect mode. The first agent's stale write was refused with the note above,
  and after recalling, its write was saved. Every stdout line was JSON, and both sessions
  ended on exit.

## Addendum (2026-12-19, T32): Streamable HTTP at `/mcp`

Clients that only connect to a URL now reach the same three tools at `/mcp` on the public
listener.

**Stateless.** Every POST is answered on its own as JSON (rmcp's stateless mode), with no MCP
session or event stream kept between requests. MCP protocol 2026-07-28 drops sessions
anyway, and nothing has to be cleaned up when a client vanishes.

**Who is calling comes from each request.** `Authorization: Bearer <key>` is the tenant's API
key, checked as on `/v1`, and the `BAiD-Session` header names the BAiD session. The session
header is required and used as given (no random suffix): with no MCP session to hang a
generated id on, the name is the only thing that tells two agents apart, and a shared default
would hide their stale writes from each other exactly as one bridge for several agents does.
A missing or invalid name is `400 invalid_argument` and a bad key `401 unauthorized`, before
any MCP handling, so a misconfigured client fails at connection time. BAiD sessions are not
ended explicitly: they expire after 30 idle minutes, like any session.

**The engine is reached through the public router, in process.** The tools call the same
`/v1` routes the bridge calls over the network, through `mcp::LocalApi` (one request in, one
response out). This settles G7 without a `MemoryService` trait in baid-core: `mcp` still
depends on neither the cache nor the executor, the guard, audit log, metrics and spans see
an MCP call exactly like an HTTP one, and the two transports share one client and one set of
answer texts, so they cannot drift.

**Hosts and origins.** Any `Host` is accepted, since every request needs a key. A request
with an `Origin` header (a web page) is refused with 403: no browser client is expected, and
it closes DNS rebinding against a local BAiD. The listener is plain HTTP; deployments put TLS
in front.

`/mcp` speaks MCP rather than the REST API, so it is not in `api/openapi.yaml` or the
contract test's route list. Tested in `crates/server/tests/mcp_http.rs` with rmcp's own
Streamable HTTP client against a real BAiD on local ports (tools, remember and recall, the
shadow note and protect refusal per session header, counters moving) and over raw HTTP (no
key, wrong key, missing or invalid session, a browser origin).

## Status

Proposed (2026-12-11), with P3. Addendum for `/mcp` with T32 (2026-12-19).
