"""Python SDK for BAiD: fast, safe shared memory for teams of AI agents.

The clients (`AsyncClient`, and `Client` without async), sessions and typed errors follow
ADR-015 (`docs/adr/015-sdk-behaviour.md`).
"""

import logging

from ._version import __version__
from .client import AsyncClient, Retry
from .errors import (
    BackendError,
    BackendUnavailable,
    BaidError,
    BaidUnavailable,
    BudgetTooSmall,
    InternalError,
    InvalidArgument,
    NotFound,
    RateLimited,
    StaleWriteError,
    Unauthorized,
)
from .guard import Fact
from .models import (
    EntityHistory,
    EntityView,
    MemoryItem,
    RecallResponse,
    RememberResponse,
    StaleWrite,
    WhoAmI,
    WriteRecord,
)
from .session import AsyncSession
from .sync import Client, Session

__all__ = [
    "AsyncClient",
    "AsyncSession",
    "BackendError",
    "BackendUnavailable",
    "BaidError",
    "BaidUnavailable",
    "BudgetTooSmall",
    "Client",
    "EntityHistory",
    "EntityView",
    "Fact",
    "InternalError",
    "InvalidArgument",
    "MemoryItem",
    "NotFound",
    "RateLimited",
    "RecallResponse",
    "RememberResponse",
    "Retry",
    "Session",
    "StaleWrite",
    "StaleWriteError",
    "Unauthorized",
    "WhoAmI",
    "WriteRecord",
    "__version__",
]

# A library never configures logging; the application decides where "baid" records go.
logging.getLogger("baid").addHandler(logging.NullHandler())
