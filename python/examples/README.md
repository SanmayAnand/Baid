# Examples

## Five LangGraph agents on one store

[`langgraph_team.py`](langgraph_team.py): five agents (planner, researcher, coder, reviewer,
writer) share one LangGraph `InMemoryStore` and keep updating the same three tasks. Each
update reads a task's notes, thinks for up to 400 ms, then writes the notes back with one line
added. When two agents read the same version and both write, the second write drops the
first agent's line: a lost update.

Each agent is its own compiled graph (read, think, write) with its own `BaidStore` around the
shared store, so each agent is one BAiD session. Nothing else about the graph changes.

### Run it

You need Rust (for the server) and Python 3.10+. From the repository root:

```bash
# 1. A local BAiD with two tenants on the in-process memory backend: one reports stale
#    writes (shadow), one refuses them (protect). See examples/baid.toml.
export BAID_KEY_SHADOW=sk-example-shadow-key BAID_KEY_PROTECT=sk-example-protect-key
cargo run -p server --release -- -c python/examples/baid.toml

# 2. In another shell: the SDK with LangGraph
cd python
pip install -e ".[langgraph]" langgraph

# 3. The same run three ways
python examples/langgraph_team.py --without-baid
BAID_URL=http://127.0.0.1:7070 BAID_API_KEY=sk-example-shadow-key  python examples/langgraph_team.py
BAID_URL=http://127.0.0.1:7070 BAID_API_KEY=sk-example-protect-key python examples/langgraph_team.py
```

In PowerShell, set the variables with `$env:BAID_KEY_SHADOW = "sk-example-shadow-key"` and so
on. The keys are only for this local server.

Flags: `--agents` (5), `--rounds` (20 updates each), `--tasks` (3), `--think-ms` (400, the
longest think time), `--tries` (10 tries per refused update), `--seed`.

### What you see

Four runs of each on a Windows laptop against the release build (2026-12-03), default flags.
The think times are seeded, but which agent's write lands first varies from run to run:

| Run | Writes applied | Updates lost | BAiD | Time |
| --- | --- | --- | --- | --- |
| `--without-baid` | 100 | 56 to 58 | nobody noticed | 5 s |
| shadow | 100 | 55 to 57 | reported 56 to 58 stale writes, all written | 7 to 9 s |
| protect | 100 | 2 to 7 | refused 58 to 76; the agents read again and retried | 10 to 12 s |

Fast agents, `--think-ms 40` (0 to 40 ms between read and write); six protect runs and two
without BAiD:

| Run | Writes applied | Updates lost | BAiD | Time |
| --- | --- | --- | --- | --- |
| `--without-baid` | 100 | 44 to 47 | nobody noticed | 0.6 s |
| protect | 100 | 19 to 32 | refused 27 to 43 | 4.5 s |

At millisecond think times protect stops only about half the lost updates; the rest slip
through the window described under "Why the counts are not exact".

"Updates lost" is the example's own count, not BAiD's: each applied write adds one line, so
every line missing from the final notes was overwritten.

In shadow mode the first few warnings the SDK logs are printed, as a team would see them in
its logs. In protect mode the first few refusals are printed with the agent that changed the
task first:

```text
  refused reviewer's write to task-3: planner changed it after reviewer read it
```

### Why the counts are not exact

- **Protect still loses some.** The wrapper checks with BAiD, writes to the store, then
  reports the write: three steps, not one. Two agents whose checks reach BAiD before either
  write is reported both pass, and the second write overwrites the first (ADR-014, "the
  window between check and write is wider"). The window is a few milliseconds, so the faster
  the agents, the more it lets through (see below). The 2 to 7 lost at 400 ms are the same
  race. It is the main gap left in protect mode; ADR-017 proposes closing it by reserving the
  write at the check (tasks C7 and I5 in `docs/guard-build-plan.md`).
- **Shadow's count is close, not exact.** The same window hides a few lost updates from it.
  And it flags a few writes that lost nothing: BAiD notes a read when the wrapper reports it,
  just before reading the store, so an agent that reads a teammate's write before the
  teammate's report reaches BAiD did see the change, but its next write is flagged anyway.
