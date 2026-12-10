# Releasing `baid-sdk`

Publishing to PyPI is the owner's. Everything before the upload can be done by anyone, and
CI already does most of it on every SDK change (`.github/workflows/python.yml`, job
`package`).

1. **Version.** Set `version` in `pyproject.toml` (Semantic Versioning; before 1.0 a minor
   version may change the API). `baid.__version__` reads it from the installed metadata.
2. **Changelog.** In `CHANGELOG.md`, give the version's heading its date, for example
   `## 0.1.0 (2027-01-15)`. Its sections are the release notes.
3. **Licence files.** `LICENSE` and `NOTICE` are copies of the repository's; the unit tests
   fail when they differ.
4. **Build and check**, from `python/` on a clean checkout of `main`:

   ```sh
   rm -rf dist
   pip install --group release
   python -m build                 # the sdist, then the wheel built from the sdist
   twine check --strict dist/*
   ```

5. **Try the wheel** in a fresh virtualenv, against a local BAiD (see the README's quick
   start):

   ```sh
   python -m venv /tmp/try && /tmp/try/bin/pip install dist/baid_sdk-*.whl
   /tmp/try/bin/python examples/quickstart.py
   ```

6. **Upload** (owner): `twine upload dist/*` to PyPI, ideally first to TestPyPI
   (`twine upload --repository testpypi dist/*`). The distribution is `baid-sdk`, the import
   name `baid`: PyPI refused `baid` on 2026-12-10 as too close to the existing project `bald`
   (it reads `i` and `l` alike), which TestPyPI does not check (plan decision 6).
7. **Tag** the commit `python-v0.1.0` and push the tag, so the release can be found from the
   repository, which also holds the server.
