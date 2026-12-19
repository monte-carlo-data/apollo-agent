"""Every directory of agent code under apollo/ is a package the pip package (mcd-agent) ships.

setup.py lists the packages with setuptools' find_packages, which skips a directory without an
__init__.py: its modules work from a checkout or an image (the Dockerfile copies apollo/) but
are missing from `pip install mcd-agent[...]`. Runs in run-linter, whose venv installs a pinned
setuptools for it; setuptools missing is a failure, not a skip.

apollo/interfaces/ is intentionally not packaged: it holds the images' entry points, which the
Dockerfile copies with the rest of apollo/; it has no __init__.py, so find_packages skips it.
"""

import ast
import fnmatch
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SETUP = ROOT / "setup.py"
APOLLO = ROOT / "apollo"
NOT_PACKAGED = ("interfaces",)

if not SETUP.is_file():
    # The `tests` Docker stages copy tests/ and apollo/ but not setup.py.
    pytest.skip("setup.py is not in this checkout", allow_module_level=True)

# A plain import: where setup.py is, a missing setuptools must fail the run, not skip.
import setuptools  # noqa: E402


def _find_packages_call() -> ast.Call:
    for node in ast.walk(ast.parse(SETUP.read_text(), str(SETUP))):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "find_packages"
        ):
            return node
    raise AssertionError("setup.py does not call find_packages")


def shipped_packages() -> set[str]:
    """The packages setup.py lists: its find_packages call, with its own arguments."""
    call = _find_packages_call()
    assert (
        not call.args
    ), "setup.py passes find_packages positional arguments; update this test"
    kwargs = {k.arg: ast.literal_eval(k.value) for k in call.keywords if k.arg}
    assert (
        kwargs.pop("where") == "apollo"
    ), "setup.py's find_packages no longer looks in apollo"
    found = setuptools.find_packages(where=str(APOLLO), **kwargs)
    return {"apollo"} | {f"apollo.{p}" for p in found}


def code_directories() -> list[str]:
    """Dotted names of the directories under apollo/ that hold a .py module."""
    names = {
        ".".join(path.parent.relative_to(ROOT).parts)
        for path in APOLLO.rglob("*.py")
        if "__pycache__" not in path.parts
    }
    return sorted(names)


def _left_out_on_purpose(name: str) -> bool:
    """apollo/interfaces/, and what setup.py's own exclude patterns leave out."""
    relative = name.removeprefix("apollo.")
    if relative.split(".")[0] in NOT_PACKAGED:
        return True
    keywords = _find_packages_call().keywords
    exclude = {k.arg: ast.literal_eval(k.value) for k in keywords if k.arg}.get(
        "exclude", []
    )
    return any(fnmatch.fnmatchcase(relative, pattern) for pattern in exclude)


def test_every_code_directory_is_a_shipped_package():
    shipped = shipped_packages()
    missing = [
        name
        for name in code_directories()
        if not _left_out_on_purpose(name) and name not in shipped
    ]
    assert (
        not missing
    ), f"not shipped in the pip package (add an __init__.py): {', '.join(missing)}"


def test_interfaces_stay_out_of_the_package():
    shipped = shipped_packages()
    assert not [p for p in shipped if p.split(".")[1:2] in ([n] for n in NOT_PACKAGED)]
