# python/

Will hold the BAiD Python SDK: the `baid` package (distribution name `baid`, import name
`baid`). It is built as its own package, with its own `pyproject.toml`, CI job and pinned
copy of the API contract, so it can move to its own repository later without changes.

Planned (see the S and I tracks in `docs/guard-build-plan.md`):

- Python 3.10+, built with hatchling; httpx; hand-written pydantic v2 models; ruff and mypy.
- An async client first (`recall`, `remember`, ending a session), with a sync wrapper.
- One session per agent, with typed errors, including `StaleWriteError` with the entities
  that changed. A refused write is never retried silently.
- A LangGraph `BaseStore` wrapper (optional extra) that keeps using the team's own store and
  reports reads and writes to BAiD (ADR-014).
- A contract test against a pinned copy of `api/openapi.yaml`.

Not set up yet.
