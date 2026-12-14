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
    python scripts/slim_checks/slim_check.py cloud <name>
        In a core install for one cloud (`pip install ".[cloud-<name>]" -c requirements.txt`, or
        `pip install . -c requirements.txt` for aws, which runs on core): the cloud's SDK
        modules and the agent's credential backend and storage modules for it import, and no
        other cloud's SDK module is installed.
    python scripts/slim_checks/slim_check.py clouds
        The manifest's cloud names, one per line.
    python scripts/slim_checks/slim_check.py names [--only <a,b>] [--shard <index>/<total>]
        The manifest's integration names (or the --only subset), one per line; with --shard,
        this node's share. An empty share is an error.
    python scripts/slim_checks/slim_check.py tests <name>
        The test files of one integration (see test_files); none is an error unless the
        integration is in NO_UNIT_TESTS.
    python scripts/slim_checks/slim_check.py affected <changed file>...
        The integrations whose extra a change can break, comma-separated; `all` when it cannot
        be narrowed down; nothing when no integration is affected. Used by the CI setup.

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
import json
import os
import re
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFEST = Path(
    os.environ.get(
        "SLIM_CHECK_MANIFEST", ROOT / "apollo" / "integrations" / "integrations.toml"
    )
)
FACTORY = ROOT / "apollo" / "agent" / "proxy_client_factory.py"
TESTS = ROOT / "tests"
ALL = "all"

# Integrations with no unit test of their own, and why. Every other integration must select at
# least one test file; tests/test_slim_check.py keeps this list honest.
NO_UNIT_TESTS: dict[str, str] = {}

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
_SHARED_LIBRARY = re.compile(r"([\w.+-]+\.so[\w.]*): cannot open shared object file")
_SHARD = re.compile(r"^(\d+)/(\d+)$")


@dataclass(frozen=True)
class Integration:
    name: str
    connection_types: tuple[str, ...]
    imports: tuple[str, ...]


def load_manifest(path: Path | None = None) -> list[Integration]:
    data = tomllib.loads((path or MANIFEST).read_text())
    return [
        Integration(
            name,
            tuple(table.get("connection_types", [])),
            tuple(table.get("imports", [])),
        )
        for name, table in data.get("integrations", {}).items()
    ]


def core_connection_types(path: Path | None = None) -> tuple[str, ...]:
    data = tomllib.loads((path or MANIFEST).read_text())
    return tuple(data.get("core", {}).get("connection_types", []))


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
    failures.extend(check_installed_package(python))
    for entry_point in ENTRY_POINTS:
        failures.extend(check_entry_point(entry_point, integrations, python))
    if not failures:
        print(
            f"slim-check core: ok (the installed agent and its manifest load, "
            f"{len(ENTRY_POINTS)} entry points import, none of "
            f"{sum(len(i.imports) for i in integrations)} driver modules installed)"
        )
    return failures


_LOAD_INSTALLED = """
import json, tomllib
from apollo.agent import agent, integrations
print(json.dumps({"type": "loaded", "agent": agent.__file__, "manifest": str(integrations.MANIFEST_PATH),
                  "names": len(tomllib.loads(integrations.MANIFEST_PATH.read_text())["integrations"])}))
"""


def check_installed_package(python: str = sys.executable) -> list[str]:
    """The agent and its manifest load from the installed package, not the checkout: run from
    a directory outside the repository. (The entry points live in apollo.interfaces, which the
    package does not ship; check_entry_point imports them from the checkout.)"""
    with tempfile.TemporaryDirectory() as outside:
        proc = subprocess.run(
            [python, "-c", _LOAD_INSTALLED],
            cwd=outside,
            env={k: v for k, v in os.environ.items() if k != "PYTHONPATH"},
            capture_output=True,
            text=True,
            timeout=180,
        )
    if proc.returncode != 0:
        tail = (proc.stderr.strip().splitlines() or ["(no output)"])[-1]
        return [
            fail(
                "core",
                f"the installed package does not load apollo.agent.agent: {tail}",
            )
        ]
    loaded = _last_json_line(proc.stdout)
    if loaded is None or not {"agent", "manifest", "names"} <= set(loaded):
        tail = (proc.stdout.strip().splitlines() or ["(no output)"])[-1]
        return [fail("core", f"the installed package check printed no result: {tail}")]
    for what in ("agent", "manifest"):
        path = Path(loaded[what]).resolve()
        if ROOT in path.parents:
            return [
                fail(
                    "core",
                    f"the {what} loaded from the checkout ({path}), not the installed package",
                )
            ]
    if not loaded["names"]:
        return [fail("core", "the installed package's manifest lists no integration")]
    return []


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


def _from_checkout(scope: str, module: str) -> list[str]:
    """A failure when ``module`` (an apollo one) was imported from the checkout rather than
    from the installed package: the check would not see what the wheel leaves out."""
    path = getattr(sys.modules.get(module), "__file__", None)
    if module.startswith("apollo.") and path and ROOT in Path(path).resolve().parents:
        return [
            fail(
                scope,
                f"{module} was imported from the checkout ({ROOT}), not from the installed "
                "package; run this check from outside the repository",
            )
        ]
    return []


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


def client_modules(factory: Path = FACTORY) -> dict[str, list[str]]:
    """Connection type -> the client modules its factory method imports (lazily).

    Read from the factory's source (no import), so it works without the agent's dependencies:
    the keys of ``_CLIENT_FACTORY_MAPPING`` and the ``from apollo.integrations... import``
    statements in the function each key maps to."""
    tree = ast.parse(factory.read_text(), str(factory))
    functions = {
        node.name: node
        for node in ast.walk(tree)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    mapping: ast.Dict | None = None
    for node in tree.body:
        if isinstance(node, ast.Assign):
            targets = node.targets
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        else:
            continue
        named = any(
            isinstance(t, ast.Name) and t.id == "_CLIENT_FACTORY_MAPPING"
            for t in targets
        )
        if named and isinstance(node.value, ast.Dict):
            mapping = node.value
    if mapping is None:
        raise ValueError(f"no _CLIENT_FACTORY_MAPPING dict in {factory}")
    result: dict[str, list[str]] = {}
    for key, value in zip(mapping.keys, mapping.values):
        if not (isinstance(key, ast.Constant) and isinstance(key.value, str)):
            continue
        modules: list[str] = []
        function = functions.get(value.id) if isinstance(value, ast.Name) else None
        for node in ast.walk(function) if function else ():
            if (
                isinstance(node, ast.ImportFrom)
                and node.module
                and node.module.startswith("apollo.integrations.")
                and node.module not in modules
            ):
                modules.append(node.module)
        result[key.value] = modules
    return result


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
            if (exc.name or "").startswith("apollo."):
                failures.append(
                    fail(
                        scope,
                        f"{module} needs module {exc.name}, which the installed mcd-agent "
                        f"package does not ship (a directory without __init__.py is not a "
                        f"package to setup.py's find_packages)",
                    )
                )
                continue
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
        else:
            failures.extend(_from_checkout(scope, module))
    if not failures:
        print(f"slim-check {scope}: ok ({len(modules)} modules import with {extra})")
    return failures


# --- clouds ---------------------------------------------------------------------------------

# The agent's own modules for each cloud's credential backend and storage (manifest `[clouds]`),
# which import that cloud's SDK. tests/test_slim_check.py keeps it in step with the manifest.
CLOUD_AGENT_MODULES: dict[str, tuple[str, ...]] = {
    "aws": ("apollo.credentials.asm", "apollo.integrations.s3.s3_reader_writer"),
    "gcp": ("apollo.credentials.gsm", "apollo.integrations.gcs.gcs_reader_writer"),
    "azure": (
        "apollo.credentials.akv",
        "apollo.integrations.azure_blob.azure_blob_reader_writer",
    ),
}


def load_clouds(path: Path | None = None) -> dict[str, tuple[str, ...]]:
    """Cloud name -> its SDK modules (the manifest's `[clouds.<name>] imports`)."""
    data = tomllib.loads((path or MANIFEST).read_text())
    return {
        name: tuple(table.get("imports", []))
        for name, table in data.get("clouds", {}).items()
    }


def check_cloud(cloud: str, clouds: dict[str, tuple[str, ...]]) -> list[str]:
    scope = f"cloud-{cloud}"
    install = f"mcd-agent[cloud-{cloud}]" if clouds[cloud] else "mcd-agent (core)"
    modules = [*clouds[cloud], *CLOUD_AGENT_MODULES.get(cloud, ())]
    failures: list[str] = []
    for module in modules:
        try:
            importlib.import_module(module)
        except Exception as exc:  # one line per module, whatever the import raised
            failures.append(
                fail(
                    scope,
                    f"{module} does not import with {install}: {type(exc).__name__}: {exc}"
                    f" (its package belongs in requirements/cloud-{cloud}.in)",
                )
            )
        else:
            failures.extend(_from_checkout(scope, module))
    for other, sdks in clouds.items():
        for module in sdks:
            if other != cloud and module not in clouds[cloud] and is_installed(module):
                failures.append(
                    fail(
                        scope,
                        f"{module} (cloud {other}) is installed by {install}: an image for "
                        f"{cloud} would ship another cloud's SDK; its package belongs in "
                        f"requirements/cloud-{other}.in only",
                    )
                )
    if not failures:
        others = sum(len(m) for name, m in clouds.items() if name != cloud)
        print(
            f"slim-check {scope}: ok ({len(modules)} modules import with {install}, none of "
            f"{others} other clouds' SDK modules installed)"
        )
    return failures


# --- tests and ownership ---------------------------------------------------------------------


@dataclass(frozen=True)
class Ownership:
    """Which integration a module or a test file name belongs to."""

    modules: dict[str, str]  # module (client or driver), prefix-matched -> integration
    names: dict[
        str, str
    ]  # connection type or integration name, with "_" -> integration


def ownership(
    integrations: list[Integration],
    clients: dict[str, list[str]],
    core_types: tuple[str, ...] = (),
) -> Ownership:
    """Client modules of core connection types (http, storage) belong to no integration, even
    when an integration's factory method imports them too (fivetran uses the http client).
    """
    core_modules = {m for t in core_types for m in clients.get(t, [])}
    modules: dict[str, str] = {}
    names: dict[str, str] = {}
    for integration in integrations:
        for module in integration.imports:
            modules.setdefault(module, integration.name)
        for connection_type in integration.connection_types:
            for module in clients.get(connection_type, []):
                if module not in core_modules:
                    modules.setdefault(module, integration.name)
        for name in (integration.name, *integration.connection_types):
            names.setdefault(name.replace("-", "_"), integration.name)
    return Ownership(modules, names)


def _owned_by(name: str, prefixes: dict[str, str]) -> str | None:
    for prefix, owner in prefixes.items():
        if name == prefix or name.startswith(prefix + "."):
            return owner
    return None


_DOTTED = re.compile(r"^apollo(\.[A-Za-z_]\w*)+$")
_TEST_SUFFIXES = ("_proxy_client", "_client", "_ctp")


def referenced_names(path: Path) -> set[str]:
    """Modules a test file imports (with ``from package import name`` candidates) and the
    ``apollo.*`` dotted names in its strings (patch targets such as
    ``"apollo.integrations.db.hive_proxy_client.dbapi.connect"``)."""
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


def dedicated_owner(path: Path, own: Ownership) -> str | None:
    """The integration a test file is named after: ``test_<name>[_client|_proxy_client|_ctp].py``
    with <name> a connection type or integration name (``-`` as ``_``), or the start of exactly
    one integration's names (``test_msk_client.py``, ``test_starburst_client.py``)."""
    stem = path.stem.removeprefix("test_")
    for suffix in _TEST_SUFFIXES:
        if stem.endswith(suffix):
            stem = stem.removesuffix(suffix)
            break
    if stem in own.names:
        return own.names[stem]
    owners = {o for n, o in own.names.items() if n.startswith(stem + "_")}
    return owners.pop() if len(owners) == 1 else None


# Connector templates and transforms, some of them per integration (resolve_databricks_oauth).
_CTP = "apollo.integrations.ctp."


def _named_in(module: str, own: Ownership) -> set[str]:
    """Integrations named, as whole ``_``-separated words, in the last part of a CTP module
    (``ctp.transforms.resolve_databricks_oauth`` -> databricks). Only CTP modules: core code
    such as ``apollo.integrations.s3.s3_reader_writer`` (storage) names no integration even
    when a word matches a connection type."""
    words = module.rsplit(".", 1)[-1].split("_")
    found: set[str] = set()
    for name, owner in own.names.items():
        parts = name.split("_")
        if any(words[i : i + len(parts)] == parts for i in range(len(words))):
            found.add(owner)
    return found


def file_owners(path: Path, own: Ownership) -> set[str]:
    """Integrations a test file is tied to: the owners of the modules it references, those
    named in the agent modules it references that no integration owns, and the one it is
    named after."""
    owners: set[str] = set()
    for name in referenced_names(path):
        owner = _owned_by(name, own.modules)
        if owner:
            owners.add(owner)
        elif name.startswith(_CTP):
            owners.update(_named_in(name, own))
    dedicated = dedicated_owner(path, own)
    if dedicated:
        owners.add(dedicated)
    return owners


def test_paths(tests_dir: Path = TESTS) -> list[Path]:
    return sorted(tests_dir.rglob("test_*.py"))


def test_files(
    integration: Integration, own: Ownership, tests_dir: Path = TESTS
) -> list[Path]:
    """The test files of ``integration``: named after it, or referencing its client or driver
    modules, and tied to no other integration, so they collect in a venv with only core and
    that integration's extra."""
    return [
        p for p in test_paths(tests_dir) if file_owners(p, own) == {integration.name}
    ]


def dedicated_files(
    integration: Integration, own: Ownership, tests_dir: Path = TESTS
) -> list[Path]:
    return [
        p for p in test_paths(tests_dir) if dedicated_owner(p, own) == integration.name
    ]


# --- affected integrations (CI setup) -----------------------------------------------------------


def _named_after(stem: str, own: Ownership) -> str | None:
    """The integration a helper module is named after (``oracle_client_config``,
    ``sql_server_kerberos_env``): the longest integration or connection type name it starts
    with."""
    matches = [n for n in own.names if stem == n or stem.startswith(n + "_")]
    return own.names[max(matches, key=len)] if matches else None


def _imports_of(path: Path, root: Path) -> set[str]:
    """Modules (and ``module.name`` candidates) a file imports, relative imports resolved."""
    package = list(
        path.relative_to(root).parts[:-1]
    )  # the file's package, as dotted parts
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(), str(path))):
        if isinstance(node, ast.ImportFrom):
            # `from ..integrations.aws import kms_proxy_client`: relative to the package.
            base = package[: len(package) - node.level + 1] if node.level else []
            module = ".".join(base + ([node.module] if node.module else []))
            found.add(module)
            found.update(f"{module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
    return found


_FACTORY = "apollo.agent.proxy_client_factory"


def _module_name(relative: Path) -> str:
    """``apollo/integrations/aws/aws_utils.py`` -> ``apollo.integrations.aws.aws_utils``; a
    package's ``__init__.py`` is the package itself (what its importers name)."""
    return ".".join(relative.with_suffix("").parts).removesuffix(".__init__")


def _with_parents(modules: set[str]) -> set[str]:
    """Importing ``a.b.c`` also runs the packages ``a`` and ``a.b``."""
    found = set(modules)
    for module in modules:
        parts = module.split(".")
        found.update(".".join(parts[:i]) for i in range(1, len(parts)))
    return found


def _import_map(root: Path) -> dict[str, set[str]]:
    """Every apollo module and what it imports, parent packages included (parsed once per
    ``affected`` call)."""
    return {
        _module_name(path.relative_to(root)): _with_parents(_imports_of(path, root))
        for path in (root / "apollo").rglob("*.py")
        if "__pycache__" not in path.parts
    }


def _agent_imports(root: Path, imports: dict[str, set[str]] | None = None) -> set[str]:
    """The apollo.integrations modules that agent code outside apollo/integrations/ imports
    (apollo/agent/, apollo/credentials/, apollo/common/; not apollo/interfaces/, nor the proxy
    client factory, which loads each client lazily): a change to one can break every extra,
    whatever integration owns it."""
    found: set[str] = set()
    for module, imported in (imports or _import_map(root)).items():
        parts = module.split(".")
        if len(parts) < 3 or parts[1] in ("integrations", "interfaces"):
            continue
        if module == _FACTORY:
            continue  # loads each client lazily for its own connection type
        found |= imported
    return {m for m in found if m.startswith("apollo.integrations.")}


def _shared_helper(
    module: str, package: str, imports: dict[str, set[str]], agent_imports: set[str]
) -> bool:
    """A helper module (not a client) that code outside its own ``package`` imports, directly
    or through other modules of the package, or that a module agent code imports uses
    (aws/aws_utils.py, aws/base_aws_proxy_client.py, db/sql_server_kerberos_env.py,
    powerbi/msal_auth.py). The proxy client factory does not count: it imports every client.
    """
    seen = {module}
    todo = [module]
    while todo:
        current = todo.pop()
        for importer, imported in imports.items():
            if importer in seen or importer == _FACTORY or current not in imported:
                continue
            if not importer.startswith(package) or importer in agent_imports:
                return True
            seen.add(importer)
            todo.append(importer)
    return False


def affected(changed: list[str], own: Ownership, root: Path = ROOT) -> set[str] | None:
    """Integrations whose extra a change to ``changed`` (repository paths) can break; None for
    all of them. Only client code and tests are narrowed down here; the CI setup decides on
    packaging and CI files itself.

    - a module under apollo/integrations/: its owner; else the one owner of the client modules
      in its package (apollo/integrations/databricks/); shared code (apollo/integrations/db/
      base classes), core code (core storage in apollo/integrations/s3/, no integration's
      client there), a module agent code imports (_agent_imports) and the CTP defaults -> all;
    - a test file: its owners (file_owners); a test helper or fixture -> all;
    - apollo/agent/proxy_client_factory.py and any other agent module the clients can import
      (apollo/**/*.py outside apollo/interfaces/, which slim-core covers) -> all;
    - Markdown files and anything else: none."""
    result: set[str] = set()
    imports: dict[str, set[str]] | None = None
    for path in changed:
        if path.endswith(".md"):
            continue
        if path == "apollo/agent/proxy_client_factory.py":
            return None
        if path.startswith("apollo/integrations/"):
            module = _module_name(Path(path))
            package = path.rsplit("/", 1)[0].replace("/", ".") + "."
            owners = {o for m, o in own.modules.items() if m.startswith(package)}
            if path.startswith("apollo/integrations/ctp/defaults/"):
                return None  # the CTP registry loads every default
            if path.endswith(".py") and imports is None:
                imports = _import_map(root)
            agent_imports = _agent_imports(root, imports) if imports else set()
            if module in agent_imports:
                return None  # also imported by agent code (apollo/agent/, apollo/credentials/)
            owner = _owned_by(module, own.modules) if path.endswith(".py") else None
            if owner is None and path.endswith(".py"):
                if _shared_helper(module, package, imports or {}, agent_imports):
                    return None
            if owner is None and owners and path.endswith(".py"):
                # Named after an integration, in a package of integration clients (core
                # storage, apollo/integrations/s3/, is in none: no name match there).
                owner = _named_after(Path(path).stem, own)
            if owner is None:
                if len(owners) != 1:
                    return None
                owner = owners.pop()
            result.add(owner)
        elif path.startswith("apollo/") and not path.startswith("apollo/interfaces/"):
            # Agent code the clients import (apollo/common/, apollo/agent/): any extra.
            if path.endswith(".py"):
                return None
        elif path.startswith("tests/"):
            file = root / path
            name = Path(path).name
            if not (name.startswith("test_") and name.endswith(".py")):
                return None
            if file.is_file():  # a deleted test file affects nothing
                result.update(file_owners(file, own))
    return result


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
    names.add_argument("--only", default="", help="comma-separated subset (empty: all)")
    names.add_argument("--shard", help="<index>/<total>: this node's share")
    cloud = sub.add_parser("cloud", help="check a core install for one cloud")
    cloud.add_argument("name")
    sub.add_parser("clouds", help="print the manifest's cloud names")
    tests = sub.add_parser("tests", help="print the test files of one integration")
    tests.add_argument("name")
    changed = sub.add_parser("affected", help="integrations a change can break")
    changed.add_argument("files", nargs="*")
    args = parser.parse_args(argv)

    if args.command in ("cloud", "clouds"):
        clouds = load_clouds()
        if args.command == "clouds":
            print("\n".join(clouds))
            return 0
        if args.name not in clouds:
            print(
                f"slim-check: unknown cloud {args.name!r}; the manifest has: "
                f"{', '.join(clouds)}",
                file=sys.stderr,
            )
            return 2
        return 1 if check_cloud(args.name, clouds) else 0

    integrations = load_manifest()
    by_name = {i.name: i for i in integrations}
    if not by_name:
        print(
            f"slim-check: the manifest {MANIFEST} lists no integration", file=sys.stderr
        )
        return 1
    if args.command == "names":
        return _print_names(list(by_name), args.only, args.shard)
    if args.command == "core":
        return 1 if check_core(integrations) else 0
    own = ownership(integrations, client_modules(), core_connection_types())
    if args.command == "affected":
        result = affected(args.files, own)
        print(ALL if result is None else ",".join(n for n in by_name if n in result))
        return 0
    if args.name not in by_name:
        print(
            f"slim-check: unknown integration {args.name!r}; the manifest has: "
            f"{', '.join(by_name)}",
            file=sys.stderr,
        )
        return 2
    if args.command == "extra":
        return (
            1 if check_extra(by_name[args.name], integrations, client_modules()) else 0
        )
    files = test_files(by_name[args.name], own)
    if not files and args.name not in NO_UNIT_TESTS:
        fail(
            args.name,
            "no unit test file is tied to this integration alone (name a test file after it, "
            "or list it in NO_UNIT_TESTS in scripts/slim_checks/slim_check.py with why)",
        )
        return 1
    for path in files:
        print(path.relative_to(ROOT))
    return 0


def _print_names(known: list[str], only: str, spec: str | None) -> int:
    wanted = [n.strip() for n in only.split(",") if n.strip()] if only else []
    unknown = [n for n in wanted if n not in known]
    if unknown:
        print(f"slim-check: unknown integration(s) {unknown}", file=sys.stderr)
        return 2
    selected = [n for n in known if n in wanted] if wanted else known
    try:
        share = shard(selected, spec)
    except ValueError as exc:
        print(f"slim-check: {exc}", file=sys.stderr)
        return 2
    if not share:
        print(
            f"slim-check: no integration for this node ({len(selected)} selected, shard "
            f"{spec}); lower the job's parallelism",
            file=sys.stderr,
        )
        return 1
    print("\n".join(share))
    return 0


if __name__ == "__main__":
    sys.exit(main())
