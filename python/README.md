# python/

Holds the BAiD Python SDK: the `baid` package (distribution name `baid`, import name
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

So far: the package (S1) and the request and response models with their contract test (S2,
see [`contract/`](contract/README.md)). The client comes next and follows the behaviour set
in ADR-015 (`docs/adr/015-sdk-behaviour.md`).

## Development

Needs Python 3.10 or later and pip 25.1 or later (for `--group`). From this directory:

```sh
python -m venv .venv
.venv/bin/python -m pip install --upgrade "pip>=25.1"   # Windows: .venv\Scripts\python
.venv/bin/python -m pip install -e . --group dev
. .venv/bin/activate                                    # Windows: .venv\Scripts\Activate.ps1
ruff check . && ruff format --check . && mypy && pytest
```

From the repository root, `just py-check` runs the same four checks. CI runs them in
`.github/workflows/python.yml` on Python 3.10 and the newest release, only when `python/`
changes. The dev tools are pinned in `pyproject.toml` so results do not drift.
