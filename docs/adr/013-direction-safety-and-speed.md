# ADR-013: Memory safety first, acceleration kept; BAiD Engine only after teams pay

## Context

BAiD started as a speed layer for agent memory: a cache of recalls, prefetching the next
recall while the model thinks, and packing results to a token budget (ADR-003, build plan
phases 3-5).

Building stale-write detection (ADR-012) showed a second, sharper problem. When several agents
share one memory, one of them can save a change built on an old read and silently overwrite a
teammate's newer work. Developers report it in public, and BAiD's own demo loses most updates
once 50 agents share 5 tasks. BAiD already sits on the recall and remember path and already
numbers every write (ADR-011), so it can see this happen, report it and refuse it.

Both problems sit on the same path: the agent's reads and writes of shared memory. The same
write numbers that keep the cache from serving stale data also tell BAiD when a write was
made on a stale read.

The old README also says BAiD "can make an agent faster, never less available", and ADR-009
says BAiD "can never make an agent less available than its backend". That holds for failures
inside BAiD, not for BAiD being down: an agent that calls BAiD over HTTP cannot write through
it while BAiD is unreachable.

## Decision

1. **BAiD is one product: fast, safe shared memory for teams of agents.** It has two parts on
   one path:
   - **Memory safety:** BAiD records what each session read, catches stale writes and stale
     reads, and per tenant reports them (`guard = "shadow"`, the default) or refuses them
     (`guard = "protect"`).
   - **Memory acceleration:** the RAM cache of recalls with write invalidation and
     read-your-writes (ADR-004, ADR-011) today; prefetch (ADR-003) and packing to a token
     budget next on that track.
2. **Order of work: safety first, acceleration kept.** The current tracks build out memory
   safety (SDK, wrappers, audit). The acceleration track stays in the plan and is not dropped:
   the cache is maintained, and prefetch, packing and their benchmark (T19 onwards) follow.
   ADR-003 stands. The T19 trace generator and replay wait on their own branch
   (`docs/handoff-t19-replay.md`) until that track resumes.
3. **BAiD stays a layer, not a database** (ADR-001). It works on the store a team already
   runs. Nothing migrates.
4. **BAiD Engine**, a database of our own, is a later stage. It is built only after teams pay
   for BAiD. No Engine work happens before then.
5. **Fail open covers failures inside BAiD.** ADR-009 stands, with its scope stated: a failure
   in BAiD's cache, index, packer, session tracker or stale-write check never blocks a read or
   a write that the store could serve. When the BAiD process is down or unreachable, a client
   calling BAiD directly gets an error; a store wrapper (ADR-014) can fall back to the store it
   wraps. ADR-015 decides what the SDK does.
6. **Names.** The product is BAiD, written exactly so. The later stage is BAiD Engine. The
   company is Froth Labs. Stale-write detection is a capability of BAiD, set by the `guard`
   setting, not a separately named product. Code identifiers keep their language's conventions
   (`baid-core`, the `baid` binary, `baid_stale_writes_total`, `BAID_*` variables).

## Consequences

- Work is planned in `docs/guard-build-plan.md`, with a memory-safety track and an
  acceleration track. `docs/build-plan.md` keeps the history (T01-T18) and the gaps table;
  its phases 3-5 become the acceleration track.
- The README, the OpenAPI summary and the CLI help describe both parts.
- The `predict` crate and the `[tenants.prefetch]` config section stay; prefetch is built on
  them when the acceleration track resumes.
- Benchmarks measure both: lost updates found against ground truth and the latency BAiD adds
  for safety; memory wait and tokens per task for acceleration.
- A team can adopt BAiD for either reason. The audit report (TG6) shows the lost updates; the
  benchmark report (T19 onwards) shows the time and tokens saved.

## Status

Accepted (2026-11-28). Amends ADR-009 (scope of fail open).
