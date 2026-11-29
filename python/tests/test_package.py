from importlib.metadata import version
from importlib.resources import files

import baid


def test_version_matches_the_installed_metadata() -> None:
    assert baid.__version__ == version("baid")


def test_package_ships_its_type_marker() -> None:
    # Without py.typed, users' type checkers ignore the SDK's annotations (PEP 561).
    assert files("baid").joinpath("py.typed").is_file()
