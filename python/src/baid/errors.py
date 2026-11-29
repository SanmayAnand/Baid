"""Typed errors (ADR-015).

Every error the SDK raises for a call to BAiD is a `BaidError`. Each `code` of the API's
`Error` body maps to exactly one subclass (`ERROR_TYPES`); a code this SDK does not know
raises plain `BaidError` and keeps the server's `retryable` flag. `BaidUnavailable` means no
answer from BAiD at all.
"""

from __future__ import annotations

from .models import ErrorDetail, StaleWrite

__all__ = [
    "ERROR_TYPES",
    "BackendError",
    "BackendUnavailable",
    "BaidError",
    "BaidUnavailable",
    "BudgetTooSmall",
    "InternalError",
    "InvalidArgument",
    "NotFound",
    "RateLimited",
    "StaleWriteError",
    "Unauthorized",
    "error_from_body",
]


class BaidError(Exception):
    """An error answer from BAiD, or no answer (`BaidUnavailable`).

    `code` and `retryable` are as BAiD sent them; `status` is the HTTP status, or `None` when
    no response arrived. Messages never contain the API key.
    """

    def __init__(self, code: str, message: str, *, retryable: bool, status: int | None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.status = status

    def __str__(self) -> str:
        where = f"HTTP {self.status}" if self.status is not None else "no response"
        return f"{self.code} ({where}): {self.message}"

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(code={self.code!r}, message={self.message!r}, "
            f"retryable={self.retryable!r}, status={self.status!r})"
        )


class BaidUnavailable(BaidError):
    """No answer from BAiD: connection refused or reset, DNS failure, a timeout, or a response
    that is not a BAiD error body (for example a 502 from a load balancer in front of BAiD).

    Not the same as `BackendUnavailable`, where BAiD answered and its store did not. The
    cause, if any, is chained as `__cause__`.
    """

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__("baid_unavailable", message, retryable=True, status=status)


class StaleWriteError(BaidError):
    """`409 stale_write` (guard = protect): another session changed one or more entities
    after this session last read them. Nothing was written.

    Never retried by the SDK (ADR-015). Recall `entities`, rebuild the fact from what they
    say now, and write again, or use `remember_or_rebuild`.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool,
        status: int | None,
        stale_writes: list[StaleWrite],
        stale_reads: list[StaleWrite],
    ) -> None:
        super().__init__(code, message, retryable=retryable, status=status)
        self.stale_writes = stale_writes
        self.stale_reads = stale_reads

    @property
    def entities(self) -> list[str]:
        """Every entity that changed, from `stale_writes` then `stale_reads`, without repeats."""
        return list(dict.fromkeys(s.entity for s in [*self.stale_writes, *self.stale_reads]))


class Unauthorized(BaidError):
    """Missing, malformed or unknown API key."""


class InvalidArgument(BaidError):
    """The request was malformed."""


class BudgetTooSmall(InvalidArgument):
    """`token_budget` below 64."""


class RateLimited(BaidError):
    """Over the tenant's request rate. Retryable."""


class BackendUnavailable(BaidError):
    """BAiD answered, but its store timed out, is down, or its circuit is open. Retryable."""


class BackendError(BaidError):
    """The store rejected the request. Not retryable."""


class NotFound(BaidError):
    """The resource does not exist."""


class InternalError(BaidError):
    """An unexpected failure inside BAiD. Retryable."""


ERROR_TYPES: dict[str, type[BaidError]] = {
    "stale_write": StaleWriteError,
    "unauthorized": Unauthorized,
    "invalid_argument": InvalidArgument,
    "budget_too_small": BudgetTooSmall,
    "rate_limited": RateLimited,
    "backend_unavailable": BackendUnavailable,
    "backend_error": BackendError,
    "not_found": NotFound,
    "internal": InternalError,
}
"""The exception for each error code the API defines (one per code)."""


def error_from_body(status: int, error: ErrorDetail) -> BaidError:
    """The exception for an error body BAiD sent with HTTP `status`."""
    kind = ERROR_TYPES.get(error.code, BaidError)
    if kind is StaleWriteError:
        return StaleWriteError(
            error.code,
            error.message,
            retryable=error.retryable,
            status=status,
            stale_writes=list(error.stale_writes),
            stale_reads=list(error.stale_reads),
        )
    return kind(error.code, error.message, retryable=error.retryable, status=status)
