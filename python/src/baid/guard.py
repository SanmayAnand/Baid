"""Protect mode: rebuild a refused write and try again, a bounded number of times (ADR-015).

With guard = protect, BAiD refuses a write made on an outdated view (`StaleWriteError`).
The SDK never resends it on its own: the same write sent again is just as stale. Retrying is
the caller's choice, made in code, through `remember_or_rebuild` on a session:

```python
async def rebuild(refused: StaleWriteError) -> Fact:
    now = await planner.recall("When does Acme renew?", entity_ids=refused.entities)
    return Fact(renewal_from(now), entities=["acme"])

await planner.remember_or_rebuild(Fact("Acme renews on 1 March 2027.", entities=["acme"]), rebuild)
```

`rebuild(error)` must recall the entities that changed (`error.entities`) and return the fact
as it follows from what they say now. It is called after each refusal; after `attempts`
writes in all the last `StaleWriteError` is raised. A rebuilt fact equal to the one refused
is an error, never sent: the recall inside `rebuild` brings the session up to date, so the
same fact would now pass the check without having been derived again.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime

from .errors import StaleWriteError

__all__ = ["DEFAULT_ATTEMPTS", "AsyncRebuild", "Fact", "Rebuild"]

DEFAULT_ATTEMPTS = 3
"""Writes `remember_or_rebuild` makes before it gives up (ADR-015)."""


@dataclass(frozen=True)
class Fact:
    """One write: what `remember` takes, without the session and the idempotency key.

    Lists of ids are kept as tuples, so two facts with the same contents are equal however
    they were built. Each write of a fact gets its own idempotency key.
    """

    text: str
    entities: Sequence[str] | None = None
    labels: Sequence[str] | None = None
    as_of: datetime | None = None
    based_on: Sequence[str] | None = None

    def __post_init__(self) -> None:
        for name in ("entities", "labels", "based_on"):
            values = getattr(self, name)
            if isinstance(values, str):
                # A str is a Sequence[str] too: "acme" would become ("a", "c", "m", "e").
                raise TypeError(f"Fact.{name}: expected a list of ids, got the string {values!r}")
            if values is not None:
                object.__setattr__(self, name, tuple(values))


Rebuild = Callable[[StaleWriteError], Fact]
"""Called with the refusal; recalls what changed and returns the fact to write instead."""
AsyncRebuild = Callable[[StaleWriteError], Awaitable[Fact]]
"""`Rebuild` for `AsyncSession`."""


def _check_attempts(attempts: int) -> None:
    if attempts < 1:
        raise ValueError("attempts must be at least 1")


def _rebuilt(refused: Fact, rebuilt: object, error: StaleWriteError) -> Fact:
    """The rebuilt fact, once it is known to be a `Fact` that differs from the refused one."""
    if not isinstance(rebuilt, Fact):
        raise TypeError(f"rebuild must return a Fact, not {type(rebuilt).__name__}")
    if rebuilt == refused:
        raise ValueError(
            "rebuild returned the refused fact unchanged; the SDK never resends a refused "
            f"write (changed: {', '.join(error.entities) or 'unknown'})"
        ) from error
    return rebuilt
