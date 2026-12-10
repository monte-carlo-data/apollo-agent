#!/usr/bin/env python3
"""Checks for slim installs of the agent: core only, or core plus one integration's extra.

Run from the repository root, in a virtual environment that holds only what is being checked
(docs/slim-builds-ci.md):

    python scripts/slim_checks/slim_check.py core
        In a core-only install (`pip install . -c requirements.txt`): no integration driver from
        the manifest is installed, and every entry point of the shipped images imports.
    python scripts/slim_checks/slim_check.py extra <name>
        In a core + one extra install (`pip install ".[<name>]" -c requirements.txt`): the
        integration's manifest `imports` and its client modules import (no connection is made).
    python scripts/slim_checks/slim_check.py names [--shard <index>/<total>]
        The manifest's integration names, one per line; with --shard, this node's share.
    python scripts/slim_checks/slim_check.py tests <name>
        The test files of one integration: those that reference its client or driver modules
        and no other integration's.

Every failure is one line: `slim-check <integration or core>: <what is missing or leaking>`.
Exit code 1 when a check fails, 2 on bad arguments (an unknown integration name).

The names, the driver modules and the connection types all come from the integration manifest
(apollo/integrations/integrations.toml); client modules come from the proxy client factory.
"""

from __future__ import annotations

import argparse
import ast
import importlib
import importlib.util
import inspect
import json
import re
import subprocess
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "apollo" / "integrations" / "integrations.toml"
TESTS = ROOT / "tests"

# Entry points of the shipped images. The Cloud Run one needs Google credentials at import
# time, so it is not imported here (tests/test_core_starts_alone.py skips it for the same reason).
ENTRY_POINTS: tuple[str, ...] = (
    "apollo.interfaces.generic.main",
    "apollo.interfaces.aws.main",
    "apollo.interfaces.azure.main",
    "apollo.interfaces.lambda_function.handler",
)
# apig-wsgi is installed only in the Lambda image (requirements-lambda.txt); it is not a driver.
_STAND_INS = """
import importlib.util, sys, types
if importlib.util.find_spec("apig_wsgi") is None:
    stand_in = types.ModuleType("apig_wsgi")
    stand_in.make_lambda_handler = lambda app, **kwargs: app
    sys.modules["apig_wsgi"] = stand_in
"""
_IMPORT_ENTRY_POINT = """
import importlib, json, sys
try:
    importlib.import_module(sys.argv[1])
except BaseException as exc:
    print(json.dumps({"type": type(exc).__name__, "name": getattr(exc, "name", None),
                      "message": str(exc)}))
    sys.exit(1)
"""
# Top-level namespace packages that core libraries and drivers share.
SHARED_NAMESPACES = frozenset({"google", "azure"})
_CLIENT_IMPORT = re.compile(r"from (apollo\.integrations\.[\w.]+) import")
_SHARED_LIBRARY = re.compile(r"([\w.+-]+\.so[\w.]*): cannot open shared object file")
_SHARD = re.compile(r"^(\d+)/(\d+)$")


@dataclass(frozen=True)
class Integration:
    name: str
    connection_types: tuple[str, ...]
    imports: tuple[str, ...]


def load_manifest(path: Path = MANIFEST) -> list[Integration]:
    data = tomllib.loads(path.read_text())
    return [
        Integration(
            name,
            tuple(table.get("connection_types", [])),
            tuple(table.get("imports", [])),
        )
        for name, table in data.get("integrations", {}).items()
    ]


def fail(scope: str, message: str) -> str:
    line = f"slim-check {scope}: {message}"
    print(line, flush=True)
    return line


def shard(names: list[str], spec: str | None) -> list[str]:
    """Round-robin share of ``names`` for node ``<index>/<total>`` (0-based index)."""
    if not spec:
        return names
    match = _SHARD.match(spec)
    if not match or int(match.group(1)) >= int(match.group(2)):
        raise ValueError(
            f"--shard must be <index>/<total> with index < total, got {spec!r}"
        )
    index, total = int(match.group(1)), int(match.group(2))
    return names[index::total]


def owner_of_module(
    missing: str, integrations: list[Integration]
) -> Integration | None:
    """The integration whose driver ``missing`` (a module name from an import error) is.

    A missing namespace root that several libraries share (``google``, ``azure``) is nobody's.
    """
    if missing in SHARED_NAMESPACES:
        return None
    for integration in integrations:
        for module in integration.imports:
            if (
                missing == module
                or module.startswith(missing + ".")
                or missing.startswith(module + ".")
            ):
                return integration
    return None


def is_installed(module: str) -> bool:
    """Whether ``module`` can be imported; a missing parent package means it can't."""
    try:
        return importlib.util.find_spec(module) is not None
    except ModuleNotFoundError:
        return False
    except ImportError:
        # The parent package is there but fails to load: the module ships all the same.
        return True


# --- core -----------------------------------------------------------------------------------


def check_core(
    integrations: list[Integration], python: str = sys.executable
) -> list[str]:
    failures: list[str] = []
    for integration in integrations:
        for module in integration.imports:
            if is_installed(module):
                failures.append(
                    fail(
                        "core",
                        f"driver module {module} (integration {integration.name}) is "
                        "installed without its extra (by core or a platform add-on); its "
                        f"package belongs in requirements/{integration.name}.in only",
                    )
                )
    for entry_point in ENTRY_POINTS:
        failures.extend(check_entry_point(entry_point, integrations, python))
    if not failures:
        print(
            f"slim-check core: ok ({len(ENTRY_POINTS)} entry points import, none of "
            f"{sum(len(i.imports) for i in integrations)} driver modules installed)"
        )
    return failures


def check_entry_point(
    entry_point: str, integrations: list[Integration], python: str
) -> list[str]:
    """Import ``entry_point`` in a fresh interpreter; one line per failure."""
    proc = subprocess.run(
        [python, "-c", _STAND_INS + _IMPORT_ENTRY_POINT, entry_point],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )
    if proc.returncode == 0:
        return []
    error = _last_json_line(proc.stdout)
    if error is None:
        tail = (proc.stderr.strip().splitlines() or ["(no output)"])[-1]
        return [fail("core", f"entry point {entry_point} does not import: {tail}")]
    missing = error.get("name") if error["type"] == "ModuleNotFoundError" else None
    owner = owner_of_module(missing, integrations) if missing else None
    if owner:
        return [
            fail(
                "core",
                f"entry point {entry_point} imports {missing} (integration {owner.name}) "
                "at start-up; import it inside the client that uses it",
            )
        ]
    return [
        fail(
            "core",
            f"entry point {entry_point} does not import: {error['type']}: {error['message']}",
        )
    ]


def _last_json_line(text: str) -> dict | None:
    for line in reversed(text.strip().splitlines()):
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict) and "type" in value:
            return value
    return None


# --- extra ----------------------------------------------------------------------------------


def client_modules() -> dict[str, list[str]]:
    """Connection type -> the client modules its factory method imports (lazily)."""
    sys.path.insert(0, str(ROOT))
    from apollo.agent.proxy_client_factory import _CLIENT_FACTORY_MAPPING

    return {
        connection_type: _CLIENT_IMPORT.findall(inspect.getsource(factory))
        for connection_type, factory in _CLIENT_FACTORY_MAPPING.items()
    }


def check_extra(
    integration: Integration,
    integrations: list[Integration],
    clients: dict[str, list[str]],
) -> list[str]:
    scope = integration.name
    extra = f"mcd-agent[{integration.name}]"
    modules = list(integration.imports)
    for connection_type in integration.connection_types:
        if connection_type not in clients:
            return [
                fail(
                    scope,
                    f"connection type {connection_type} is not in the proxy client factory",
                )
            ]
        modules.extend(m for m in clients[connection_type] if m not in modules)
    failures: list[str] = []
    for module in modules:
        try:
            importlib.import_module(module)
        except ModuleNotFoundError as exc:
            owner = owner_of_module(exc.name or "", integrations)
            if owner and owner.name != integration.name:
                hint = f"the driver of integration {owner.name}; import it lazily or add it"
            else:
                hint = "add its package"
            failures.append(
                fail(
                    scope,
                    f"{module} needs module {exc.name}, which {extra} does not install "
                    f"({hint} to requirements/{integration.name}.in)",
                )
            )
        except ImportError as exc:
            library = _SHARED_LIBRARY.search(str(exc))
            if library:
                message = (
                    f"{module} needs system library {library.group(1)}, which is not "
                    "installed on this host (the images install it; slim-extras installs the "
                    "system libraries drivers load at import)"
                )
            else:
                message = f"{module} does not import: ImportError: {exc}"
            failures.append(fail(scope, message))
        except Exception as exc:  # anything else an import can raise, one line
            failures.append(
                fail(scope, f"{module} does not import: {type(exc).__name__}: {exc}")
            )
    if not failures:
        print(f"slim-check {scope}: ok ({len(modules)} modules import with {extra})")
    return failures


# --- tests ----------------------------------------------------------------------------------


_DOTTED = re.compile(r"^[A-Za-z_]\w*(\.[A-Za-z_]\w*)+$")


def referenced_names(path: Path) -> set[str]:
    """Modules a test file imports (with ``from package import name`` candidates) and the
    dotted names in its strings (``patch("clickhouse_connect.dbapi.connect")``)."""
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(), str(path))):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            found.add(node.module)
            found.update(f"{node.module}.{alias.name}" for alias in node.names)
        elif (
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and _DOTTED.match(node.value)
        ):
            found.add(node.value)
    return found


def _owned_by(name: str, prefixes: dict[str, str]) -> str | None:
    for prefix, owner in prefixes.items():
        if name == prefix or name.startswith(prefix + "."):
            return owner
    return None


def test_files(
    integration: Integration,
    integrations: list[Integration],
    clients: dict[str, list[str]],
    tests_dir: Path = TESTS,
) -> list[Path]:
    """Test files that reference (import, or name in a string such as a patch target) a client
    module or driver module of ``integration`` and of no other integration, so they collect in
    a venv with only core and that integration's extra."""
    owners_by_prefix: dict[str, str] = {}
    for other in integrations:
        for module in other.imports:
            owners_by_prefix.setdefault(module, other.name)
        for connection_type in other.connection_types:
            for module in clients.get(connection_type, []):
                owners_by_prefix.setdefault(module, other.name)
    selected: list[Path] = []
    for path in sorted(tests_dir.rglob("test_*.py")):
        owners = {_owned_by(n, owners_by_prefix) for n in referenced_names(path)}
        owners.discard(None)
        if owners == {integration.name}:
            selected.append(path)
    return selected


# --- cli ------------------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("core", help="check a core-only install")
    extra = sub.add_parser("extra", help="check a core + one extra install")
    extra.add_argument("name")
    names = sub.add_parser("names", help="print the manifest's integration names")
    names.add_argument("--shard", help="<index>/<total>: this node's share")
    tests = sub.add_parser("tests", help="print the test files of one integration")
    tests.add_argument("name")
    args = parser.parse_args(argv)

    integrations = load_manifest()
    by_name = {i.name: i for i in integrations}
    if args.command == "names":
        try:
            print("\n".join(shard(list(by_name), args.shard)))
        except ValueError as exc:
            print(f"slim-check: {exc}", file=sys.stderr)
            return 2
        return 0
    if args.command == "core":
        return 1 if check_core(integrations) else 0
    if args.name not in by_name:
        print(
            f"slim-check: unknown integration {args.name!r}; the manifest has: "
            f"{', '.join(by_name)}",
            file=sys.stderr,
        )
        return 2
    clients = client_modules()
    if args.command == "extra":
        return 1 if check_extra(by_name[args.name], integrations, clients) else 0
    for path in test_files(by_name[args.name], integrations, clients):
        print(path.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    sys.exit(main())
