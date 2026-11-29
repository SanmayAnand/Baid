"""Python SDK for BAiD: fast, safe shared memory for teams of AI agents.

The client, sessions and typed errors follow ADR-015 (`docs/adr/015-sdk-behaviour.md`) and
arrive in later releases; this release holds only the package itself.
"""

from importlib.metadata import version as _version

__all__ = ["__version__"]

__version__: str = _version("baid")
