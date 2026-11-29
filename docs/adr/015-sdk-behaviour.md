# ADR-015: SDK behaviour: sessions, typed errors, no silent retry of a refused write, BAiD unreachable

## Context

The Python SDK (`baid`, in `python/`) is how most teams will meet BAiD. It decides things the
HTTP API leaves to the client, and getting them wrong would quietly defeat stale-write
detection:

- **Sessions.** The ledger (ADR-012) tracks what each *session* has seen. If two agents share
  one session id, BAiD treats them as one reader and cannot see that one of them is writing
  on an outdated view. If an agent changes session id between its recall and its remember,
  every write looks unchecked (C2).
- **Errors.** The API has one error body with a `code` and a `retryable` flag
  (`api/openapi.yaml`). A refusal (`409 stale_write`) is `retryable: false` on purpose: the
  same write sent again is just as stale. A generic HTTP client with automatic retries would
  either resend it or hide it in a generic exception.
- **BAiD unreachable.** ADR-009 covers failures *inside* a running BAiD. It does not cover
  BAiD being down or unreachable, which ADR-013 left to this ADR. The answer differs by mode
  (ADR-014): in proxy mode BAiD is the path to the store, so there is nothing to fall back
  to; in wrapper mode the team's own store client writes, so the wrapper can keep going.

The owner agreed the four points below on 2026-11-28 (plan decisions 6, 9 and 10). This ADR
writes them down with the details the SDK tasks (S3-S6, I1) need.

## Decision

### 1. One session per agent

- An agent gets its session from `client.session(name)`. The SDK generates the id as
  `<name>-<random>` (for example `planner-3f9a1c2e7b4d`), so ids are unique per run and still
  readable where BAiD reports them (`StaleWrite.by`). A caller may pass its own id instead.
- `async with client.session("planner") as s:` ends the session (`DELETE
  /v1/sessions/{id}`) on exit, on success and on error. Ending is best effort: a failure to
  end is logged and never replaces the exception that ended the block. A session that is not
  ended expires after 30 minutes idle (`SESSION_IDLE`).
- The documentation states the rule: never share one session between agents running
  concurrently, and keep one session for the recall and the remember that depends on it.
  The SDK does not try to detect sharing.

### 2. Typed errors

- Every error is a subclass of `BaidError`, which carries `code`, `message`, `retryable` and
  the HTTP status. Each `code` in the `Error` schema maps to exactly one exception:

  | `code` | Exception |
  | --- | --- |
  | `stale_write` | `StaleWriteError` |
  | `unauthorized` | `Unauthorized` |
  | `invalid_argument` | `InvalidArgument` |
  | `budget_too_small` | `BudgetTooSmall` (a subclass of `InvalidArgument`) |
  | `rate_limited` | `RateLimited` |
  | `backend_unavailable` | `BackendUnavailable` |
  | `backend_error` | `BackendError` |
  | `not_found` | `NotFound` |
  | `internal` | `InternalError` |

  A code the SDK does not know (the API grows additively) raises plain `BaidError` with the
  code and `retryable` as sent, so an older SDK still obeys the server's retry flag.
- `StaleWriteError` carries what changed: `stale_writes` and `stale_reads`, each a list of
  `StaleWrite` (`entity`, `seen`, `latest`, `by`), and `entities`, the ids from both, so the
  caller can recall exactly those.
- `BaidUnavailable` means no answer from BAiD: connection refused or reset, DNS failure, a
  timeout, or a response that is not a BAiD `Error` body (for example a 502 from a load
  balancer in front of BAiD). It is distinct from `BackendUnavailable`, where BAiD answered
  and its store did not.
- Shadow-mode findings are **not** errors. `stale_writes`, `stale_reads` and `unchecked` come
  back on the remember result, and the SDK logs a warning on the `baid` logger when any is
  present. Shadow mode must not change what the agent experiences (ADR-012).

### 3. A refused write is never retried silently

- `StaleWriteError` is always raised to the caller. No layer of the SDK resends a refused
  write: not the client, not the session, not the wrappers.
- The SDK retries, with jittered exponential backoff and a bounded number of attempts, only:
  errors whose body says `retryable: true`; and `BaidUnavailable`, for recall and end-session
  (idempotent) and for remember only when it carries an idempotency key. Every other error
  is raised on the first answer.
- `remember` sends an idempotency key on every call, generated if the caller gives none, so a
  retry after a timeout cannot apply the same fact twice. BAiD keeps keys for 24 hours.
- Retrying a refused write is the caller's choice, made in code: `remember_or_rebuild(fact,
  rebuild)` (S6) calls `rebuild(error)` after each refusal, which recalls the changed entities
  and returns a new fact, and gives up after a set number of attempts (default 3) by raising
  the last `StaleWriteError`. The helper never resends a fact unchanged.

### 4. BAiD unreachable

- **The plain client** (proxy mode) raises `BaidUnavailable` once its retries are used up. It
  has no store of its own to fall back to, and writing nowhere while reporting success would
  lose memory.
- **Store wrappers** (wrapper mode, ADR-014; the LangGraph wrapper is I1) fall back to the
  wrapped store:
  - a read whose report to BAiD fails still returns what the store returned;
  - a write whose check cannot reach BAiD is written to the store directly, without a check;
  - a write that was applied but whose report to BAiD fails stays applied.

  Each such write is counted as **unguarded** (`wrapper.stats.unguarded_writes`), and so is
  each such read (`unrecorded_reads`). The first in a run of failures is logged at `warning`,
  then at most one summary line a minute until BAiD answers again. The counters are what a
  team alerts on: they measure how much of its traffic went unchecked.
- A refusal while BAiD *is* reachable is not a fallback case: the wrapper raises
  `StaleWriteError` and does not write.

### Also fixed here

- Configuration: `Client(url=..., api_key=...)`, defaulting to the `BAID_URL` and
  `BAID_API_KEY` environment variables. The API key is never logged or included in an
  exception message.
- Timeouts: one request timeout (default 10 s) and one connect timeout (default 2 s), both
  settable on the client. The retry budget is bounded in attempts and total time.
- Async first, with a sync client of the same shape (S5); both follow this ADR exactly.
- Responses are parsed leniently: unknown fields are ignored and unknown `cache` values are
  kept as strings, as the API requires.

## Consequences

- An agent cannot miss a refusal by accident, and a stale write cannot slip in through an
  automatic retry. The cost is that every protect-mode caller must handle `StaleWriteError`
  or use `remember_or_rebuild`.
- Generated session ids make shared sessions unlikely but do not prevent them: a team that
  passes the same explicit id to two agents gets weaker detection, and BAiD cannot tell.
- In proxy mode an outage of BAiD stops agents from remembering. That is the honest result of
  putting BAiD in the write path. Teams that need writes to continue through an outage use a
  store wrapper.
- In wrapper mode an outage of BAiD never stops writes, but those writes are unchecked; the
  unguarded counters are the only record of them. A team in protect mode that would rather
  stop writing than write unchecked cannot choose that yet: a "refuse when BAiD is down"
  option for wrappers can be added later without changing this default.
- Automatic idempotency keys make remember safe to retry, at the cost of BAiD holding one key
  per write for 24 hours.

## Status

Accepted (2026-11-29).
