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
longest think time), `--tries` (10 tries per refused update), `--seed`, and `--crash-at N`
(below).

### What you see

Runs on a Windows laptop against the release build (2026-12-09): at each think time, six
in protect mode, two in shadow mode and two without BAiD, other flags at their defaults.
The think times are seeded, but which agent's write lands first varies from run to run.
"Refused" counts every refusal, and in brackets those against a teammate's write still
pending; "worst update" is the most refusals one update took, and the longest wait from its
first refusal to its write.

Default, `--think-ms 400`:

| Run | Writes applied | Updates lost | BAiD | Worst update | Time |
| --- | --- | --- | --- | --- | --- |
| `--without-baid` | 100 | 56 to 59 | nobody noticed | | 5 s |
| shadow | 100 | 55 to 57 | reported 59 to 62 stale writes, all written | | 7 s |
| protect | 100 | **0** | refused 70 to 83 (7 to 16 pending) | 4 to 7 refusals, 0.8 to 2.1 s | 10 to 13 s |

Fast agents, `--think-ms 40` (0 to 40 ms between read and write):

| Run | Writes applied | Updates lost | BAiD | Worst update | Time |
| --- | --- | --- | --- | --- | --- |
| `--without-baid` | 100 | 45 to 50 | nobody noticed | | 0.6 s |
| shadow | 100 | 43 to 47 | reported 51 to 54 | | 4 to 5 s |
| protect | 100 | **0** | refused 56 to 84 (28 to 48 pending) | 5 to 9 refusals, 0.2 to 0.6 s | 3 to 5 s |

No thinking, `--think-ms 0`:

| Run | Writes applied | Updates lost | BAiD | Worst update | Time |
| --- | --- | --- | --- | --- | --- |
| `--without-baid` | 100 | 39 to 42 | nobody noticed | | 0.3 s |
| shadow | 100 | 33 to 36 | reported 52 to 53 | | 4.5 to 5 s |
| protect | 99 to 100 | **0** | refused 60 to 96 (26 to 43 pending) | 5 to 10 refusals, 0.3 to 0.8 s | 4 to 6 s |

One protect run at 0 ms gave up one update after its tenth refusal. Before the wrapper
reserved its writes (2026-12-03, same flags), protect lost 2 to 7 updates at 400 ms and 19
to 32 at 40 ms.

**An agent that dies mid-update.** `--crash-at 3` makes the first agent die on its third
write, after BAiD reserved it and before the store write, leaving its session open as a
crashed process would. One protect run at 400 ms, with the tenant's default
`reservation_ttl` of 30 s: 0 updates lost; 80 writes applied (the dead agent's 2 and 78 of
its teammates' 80); the teammates were refused 38 times on that task and blocked on it for
30.1 s, until the reservation expired (`baid_reservations_ended_total{ending="expired"}`
went up by one); two of their updates gave up after 10 refusals; 41 s in all.

"Updates lost" is the example's own count, not BAiD's: each applied write adds one line, so
every line missing from the final notes was overwritten.

In shadow mode the first few warnings the SDK logs are printed, as a team would see them in
its logs. In protect mode the first few refusals are printed with the agent that changed the
task first:

```text
  refused reviewer's write to task-3: planner changed it after reviewer read it
  refused coder's write to task-3: planner is writing it
```

"Is writing it" is a `pending` refusal: the planner's write is reserved but not yet in the
store, so the coder waits `backoff()` before reading again instead of reading the old
version at once.

### Why protect loses nothing, and what it costs

The wrapper checks with BAiD, writes to the store, then reports the write: three steps, not
one. Before ADR-017, two agents whose checks both reached BAiD before either write was
reported both passed, and the second write overwrote the first: the 2 to 7 lost at 400 ms
and 19 to 32 at 40 ms. Now the check reserves the write, so the second agent's check finds
it `pending` and is refused, whatever the order of the store writes.

The cost is in the refusals: more of them than before, and the faster the agents, the more
are `pending`. A dead agent's reservation blocks its task for up to `reservation_ttl`, as
the crash run shows; under that much contention an agent can also run out of tries.

### Why shadow's count is not exact

In every run shadow reported more stale writes than were lost: it also reports writes
that lost nothing. BAiD records a read
when the wrapper reports it, just before reading the store, and a read made while a
teammate's write is reserved counts as made before that write. So an agent that read a
teammate's write between its store write and its report did see the change, but its next
write is reported anyway. The faster the agents, the more often that happens: 52 to 53
reported for 33 to 36 lost at 0 ms.
