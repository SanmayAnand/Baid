# Releasing the `baid` server

Server releases are GitHub releases with prebuilt binaries, made by the workflow
`.github/workflows/release.yml`. Pushing a tag `vX.Y.Z` starts it: it builds `baid` (with
OTLP export compiled in) for Linux (x86_64, aarch64), macOS (Intel, Apple silicon) and
Windows (x86_64), and attaches one archive per platform and `SHA256SUMS` to a **draft**
release. Publishing the draft is the owner's. The Python SDK has its own tags and steps
(`python/RELEASING.md`).

## A release

1. **Version**, in one PR merged to `main`: `version` under `[workspace.package]` in
   `Cargo.toml` (Semantic Versioning; before 1.0 a minor version may change the API or the
   config), and `Cargo.lock` updated with it (`cargo check`). `baid --version` prints it.
2. **Tag** that merge commit:

   ```sh
   git tag v0.2.0 <merge commit> && git push upstream v0.2.0
   ```

3. **Check the draft**: the workflow checks the tag against `Cargo.toml`, builds the five
   targets and checks each native binary's `--version` against the tag. The Intel macOS
   cross-build is checked with `file`. The workflow verifies the five downloads and their
   checksums, then creates the draft
   release `BAiD v0.2.0` with notes generated from the merged pull requests. Edit the notes
   (config changes and anything an operator must do first go at the top), then publish.

Pull requests changing `release.yml` or `.github/release/` and manual runs (even on a
matching tag) stop at the `verified-release` artifact. Download it to inspect the five
archives and run `sha256sum --check SHA256SUMS` inside. Only a matching tag push can
create a draft. To test missing builds, damaged downloads and incorrect checksums locally,
run `lean --run .github/release/Archives.lean` from the repository root with Lean 4.8.0
and Python 3.11+ on PATH.

If the workflow fails, fix the cause, delete the tag (`git push upstream :v0.2.0`, and the
draft if one was made), and tag again. A published release is not changed afterwards:
release the next patch version instead.

## Nightly

`.github/workflows/nightly.yml` runs every day at 03:17 UTC: the staleness and isolation
property tests with 4,096 cases each (`BAID_PROPTEST_CASES`), the workspace tests on the
minimum supported Rust (`rust-version` in `Cargo.toml`) and on beta, `cargo deny` for newly
published advisories, and the live adapter contract against Neo4j and S3. Check it before
tagging; a manual run takes the number of cases as input.
