"""Assemble the five server archives from separate Actions artifacts (Python 3.11+)."""

import hashlib
import shutil
import sys
from pathlib import Path

# The published set is a contract. Dropping a row from the build matrix must fail.
TARGETS = (
    "aarch64-apple-darwin",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "x86_64-pc-windows-msvc",
    "x86_64-unknown-linux-gnu",
)


def require_names(directory: Path, expected: set[str]) -> None:
    actual = {entry.name for entry in directory.iterdir()}
    if actual != expected:
        raise SystemExit(f"{directory}: missing {expected - actual}, unexpected {actual - expected}")


def assemble(tag: str, builds: Path, dist: Path) -> None:
    require_names(builds, {f"build-{target}" for target in TARGETS})
    archives = []
    manifest = []
    for target in TARGETS:
        folder = builds / f"build-{target}"
        suffix = "zip" if "windows" in target else "tar.gz"
        name = f"baid-{tag}-{target}.{suffix}"
        require_names(folder, {name, name + ".sha256"})
        archive = folder / name
        if not archive.is_file() or archive.stat().st_size == 0:
            raise SystemExit(f"{archive}: missing or empty archive")
        with archive.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        # Git Bash uses the binary marker '*' on Windows. Bind the digest to this
        # exact basename without interpreting paths supplied by a checksum file.
        lines = (folder / (name + ".sha256")).read_text(encoding="ascii").splitlines()
        if lines != [f"{digest}  {name}"] and lines != [f"{digest} *{name}"]:
            raise SystemExit(f"{archive}: checksum or filename mismatch")
        archives.append(archive)
        manifest.append(f"{digest}  {name}\n")

    # Stage nothing until the entire set has passed.
    dist.mkdir()
    for archive in archives:
        shutil.copyfile(archive, dist / archive.name)
    (dist / "SHA256SUMS").write_text("".join(manifest), encoding="ascii")


if __name__ == "__main__":
    assemble(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]))
