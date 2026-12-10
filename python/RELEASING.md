# Releasing `baid-sdk`

The SDK is published to PyPI as `baid-sdk` (import name `baid`) by the workflow
`.github/workflows/publish-python.yml`, with no token: PyPI trusts that workflow (Trusted
Publishing). Pushing a tag `python-vX.Y.Z` starts it; the upload then waits for the owner's
approval in the `pypi` environment. Publishing is the owner's.

The distribution is `baid-sdk` because PyPI refused `baid` on 2026-12-10 as too close to the
existing project `bald` (it reads `i` and `l` alike); TestPyPI does not check this.

## A release

1. **Version and changelog**, in one PR, merged to `main`:
   - `version` in `pyproject.toml` (Semantic Versioning; before 1.0 a minor version may
     change the API). `baid.__version__` reads it from the installed metadata.
   - in `CHANGELOG.md`, the version's heading with the release date, for example
     `## 0.1.1 (2027-01-15)`. Its sections are the release notes.

   `LICENSE` and `NOTICE` are copies of the repository's; the unit tests fail when they
   differ. CI already builds the sdist and wheel and tests them on every SDK change
   (`.github/workflows/python.yml`, job `package`).
2. **Tag**: create a GitHub release on that merge commit, with the tag `python-v0.1.1`, the
   title `Python SDK 0.1.1 (baid-sdk)` and the changelog section as notes:

   ```sh
   gh release create python-v0.1.1 -R froth-labs/BAiD --target <merge commit> \
     --title "Python SDK 0.1.1 (baid-sdk)" --notes-file notes.md
   ```

3. **Approve**: the workflow checks that the tag matches `pyproject.toml` and that the
   changelog dates the version, builds, runs `twine check --strict`, then waits. Approve the
   `publish to PyPI` job in the run (Actions tab, "Review deployments"). It uploads.
4. **Check**: https://pypi.org/project/baid-sdk/ shows the version, and `pip install
   baid-sdk==0.1.1` works in a fresh virtualenv. Optionally attach the two files from PyPI
   to the GitHub release.

A version can be uploaded only once. If the workflow fails before the upload, fix the cause,
delete the release and the tag, and tag again. If something is wrong after the upload,
release the next patch version (and yank the bad one on PyPI if needed).

## One-time setup (owner)

- **PyPI**: project `baid-sdk` → Manage → Publishing → Add a new publisher → GitHub:
  owner `froth-labs`, repository `BAiD`, workflow `publish-python.yml`, environment `pypi`.
- **GitHub** (done 2026-12-10): repository Settings → Environments → `pypi`, with
  SanmayAnand as required reviewer, and deployments only from tags `python-v*`.
- Once a release has gone out through the workflow, the PyPI API token is no longer needed:
  delete it on PyPI and remove it from `~/.pypirc`.

## By hand (fallback)

If the workflow cannot be used, from `python/` on a clean checkout of the tagged commit:

```sh
rm -rf dist
pip install --group release
python -m build                              # the sdist, then the wheel built from it
twine check --strict dist/*
twine upload --repository testpypi dist/*    # try first; needs a TestPyPI token
twine upload dist/*                          # needs a PyPI token scoped to baid-sdk
```

0.1.0 (2026-12-10) was published this way.
