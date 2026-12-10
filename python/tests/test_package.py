import re
from importlib.metadata import version
from importlib.resources import files
from pathlib import Path

import pytest

import baid

PYTHON_DIR = Path(__file__).resolve().parents[1]
README = PYTHON_DIR / "README.md"


def test_version_matches_the_installed_metadata() -> None:
    assert baid.__version__ == version("baid-sdk")


def test_package_ships_its_type_marker() -> None:
    # Without py.typed, users' type checkers ignore the SDK's annotations (PEP 561).
    assert files("baid").joinpath("py.typed").is_file()


def test_readme_quick_start_is_the_example_file() -> None:
    # The README shows examples/quickstart.py, which the integration tests run.
    quickstart = (PYTHON_DIR / "examples" / "quickstart.py").read_text(encoding="utf-8")
    blocks = re.findall(r"```python\n(.*?)```", README.read_text(encoding="utf-8"), re.DOTALL)
    assert quickstart in blocks


def test_readme_links_work_on_pypi() -> None:
    # The README is the package's PyPI page, where links relative to python/ lead nowhere.
    links = re.findall(r"\]\(([^)]+)\)", README.read_text(encoding="utf-8"))
    assert links
    assert [link for link in links if not link.startswith("https://")] == []


@pytest.mark.parametrize("name", ["LICENSE", "NOTICE"])
def test_licence_files_are_the_repositorys(name: str) -> None:
    repository_copy = PYTHON_DIR.parent / name
    if not (PYTHON_DIR.parent / "api" / "openapi.yaml").exists():
        pytest.skip("not inside the BAiD repository")
    ours = (PYTHON_DIR / name).read_bytes().replace(b"\r\n", b"\n")
    assert ours == repository_copy.read_bytes().replace(b"\r\n", b"\n"), (
        f"python/{name} differs from the repository's {name}: copy it over"
    )
