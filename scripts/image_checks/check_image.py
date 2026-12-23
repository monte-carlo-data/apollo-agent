#!/usr/bin/env python3
"""Contract checks for a built apollo-agent image.

Usage:
    python3 scripts/image_checks/check_image.py --target lambda --image apollo-check:lambda \\
        [--expected-version 1.2.3,456] [--checks version,selection,imports,ldd,health,tls]

Runs on the CI host (stdlib only, Python >= 3.11: it reads the lock with
scripts/select_requirements.py, which needs tomllib) and drives ``docker``. Each check
runs in a fresh container with no network, using the image's own interpreter.
Every failure is printed as one line,
``IMAGE CHECK FAILED: <what> in the <target> image``, followed by the underlying
error indented below it, so a person or a bot reading the CI log sees the cause
first. See docs/image-contract-tests.md.

Images built with only some integrations (Dockerfile ``MCD_INTEGRATIONS``, see
docs/custom-images.md) are checked against their own selection, read from the image: core and
the selected integrations' modules must import, the other integrations' driver modules must be
absent, the custom build marker must list the selection, and the system packages the manifest
gives each integration (``[system_packages]``) must be there for the selected integrations and
absent for the others. An image built with ``all`` must have every one of them.

The same goes for the cloud SDKs (the manifest's ``[clouds]``): a custom image carries the cloud
marker of the cloud its target runs on (lambda and aws_proxied aws, cloudrun gcp, azure azure;
proxied the MCD_CLOUD it was built with), that cloud's SDK modules must import, and the other
clouds' must be absent unless the selection's own packages install them (BigQuery's Google
libraries). A full image has no cloud marker and every cloud's SDK.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
PROBE_SOURCE = (HERE / "in_image.py").read_text()
RESULT_MARKER = "@@IMAGE-CHECK-RESULT@@"
PORT = 8080
DETAIL_LINES = 30

# Native drivers and compiled libraries the agent imports. Importing them with the
# image's interpreter catches missing system libraries and ABI mismatches.
NATIVE_MODULES: tuple[str, ...] = (
    "oracledb",
    "pyodbc",
    "ibm_db",
    "ibm_db_dbi",
    "teradatasql",
    "psycopg2",
    "snowflake.connector",
    "hdbcli.dbapi",
    "duckdb",
    "pymysql",
    "clickhouse_connect.dbapi",
    "databricks.sql",
    "impala.dbapi",
    "trino.dbapi",
    "prestodb",
    "salesforcecdpconnector.connection",
    "pyarrow",
    "pyarrow.flight",
    "pandas",
    "numpy",
    "cryptography.hazmat.bindings._rust",
    "lxml.etree",
    "orjson",
    "grpc",
    "google_crc32c",
    "lz4.frame",
    "zstandard",
    "Crypto.Cipher.AES",
    "bitarray",
    "pydantic_core",
    "git",
)
PROBES: tuple[str, ...] = (
    "oracledb thick mode",
    "SQL Server ODBC driver",
    "Kerberos kinit",
    "Oracle orapki wallet",
    "OpenSSH client",
)
# The integration (apollo/integrations/integrations.toml) whose driver or system package each
# probe loads.
PROBE_OWNERS: dict[str, str] = {
    "oracledb thick mode": "oracle",
    "SQL Server ODBC driver": "sql-server",
    "Kerberos kinit": "sql-server",
    "Oracle orapki wallet": "oracle",
    "OpenSSH client": "looker-git",
}
# Native modules of core (requirements/core.in): required whatever the selection. The other
# NATIVE_MODULES are transitive libraries of some integrations; an image built with a
# selection must import each of them that it ships.
CORE_NATIVE_MODULES: tuple[str, ...] = ("cryptography.hazmat.bindings._rust",)

# The image's integration selection: the Dockerfile bakes the MCD_INTEGRATIONS build argument
# into the image's environment, and writes the canonical selection to the marker, relative to
# the app root (each target's workdir), for a selection only.
SELECTION_ENV = "MCD_INTEGRATIONS"
ALL_INTEGRATIONS = "all"
MARKER_PATH = "apollo/agent/custom_build"
CLOUD_MARKER_PATH = "apollo/agent/custom_build_cloud"
NO_CLOUD = "none"
# System libraries outside site-packages that drivers load.
# Not /opt/oracle-pki: the JRE's libraries reach libjvm.so through the java launcher, not their
# RUNPATH, so ldd can't resolve them; the "Oracle orapki wallet" probe runs the JRE instead.
NATIVE_LIB_DIRS: tuple[str, ...] = ("/opt/oracle/instantclient", "/opt/microsoft")

# Unresolved dependencies that are expected: (path substring, library). Each needs a reason.
LDD_IGNORED: tuple[tuple[str, str], ...] = (
    # Python's Tk bindings; the agent has no GUI and the slim/Lambda bases ship no Tcl/Tk.
    ("/_tkinter.", "libtcl8.6.so"),
    ("/_tkinter.", "libtk8.6.so"),
    # ibm_db's clidriver ships its optional XML support library without the XML4C runtime
    # it links; the DB2 CLI driver itself (libdb2.so) resolves fully.
    ("/clidriver/lib/libdb2clixml4c.so", "libDB2xml4c.so.58"),
    # The azure stage's apt purge (--auto-remove) takes libsqlite3 with it, so the stdlib
    # sqlite3 module can't load there. Nothing in the agent imports sqlite3; zeep, pandas and
    # filelock only import it lazily or optionally. Remove this once the azure stage keeps it.
    ("/lib-dynload/_sqlite3.", "libsqlite3.so.0"),
)

# A placeholder Application Insights key: function_app configures telemetry at import time.
AZURE_ENV = {
    "APPLICATIONINSIGHTS_CONNECTION_STRING": "InstrumentationKey=00000000-0000-0000-0000-000000000000"
}
# cloudrun.main builds a google.cloud.logging Client at import, which needs some
# credentials and a project. An authorized_user file with placeholder values
# satisfies google.auth without contacting Google (containers have no network).
GCP_DUMMY_CREDENTIALS = {
    "type": "authorized_user",
    "client_id": "image-check",
    "client_secret": "image-check",
    "refresh_token": "image-check",
}
GCP_CREDENTIALS_PATH = "/tmp/image-check-gcp-credentials.json"
GCP_ENV = {
    "GOOGLE_APPLICATION_CREDENTIALS": GCP_CREDENTIALS_PATH,
    "GOOGLE_CLOUD_PROJECT": "image-check",
}
# Azure Functions host: storage emulator and a fixed function key, for the health call only.
AZURITE = (
    "mcr.microsoft.com/azure-storage/azurite:3.35.0@sha256:"
    "647c63a91102a9d8e8000aab803436e1fc85fbb285e7ce830a82ee5d6661cf37",
    "azurite",
    "--blobHost",
    "0.0.0.0",
    "--queueHost",
    "0.0.0.0",
    "--tableHost",
    "0.0.0.0",
    "--skipApiVersionCheck",
    "--loose",
)
# Azurite's documented, public development account key.
AZURITE_ACCOUNT_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
AZURE_FUNCTION_KEY = "image-check-function-key"
AZURE_HOST_KEYS = {
    "masterKey": {
        "name": "master",
        "value": "image-check-master-key",
        "encrypted": False,
    },
    "functionKeys": [
        {"name": "default", "value": AZURE_FUNCTION_KEY, "encrypted": False}
    ],
    "systemKeys": [],
    "hostName": None,
    "instanceId": "image-check",
    "source": "runtime",
    "decryptionKeyId": "",
}


def azurite_connection_string(host: str) -> str:
    account = "devstoreaccount1"
    return (
        f"DefaultEndpointsProtocol=http;AccountName={account};AccountKey={AZURITE_ACCOUNT_KEY};"
        f"BlobEndpoint=http://{host}:10000/{account};"
        f"QueueEndpoint=http://{host}:10001/{account};"
        f"TableEndpoint=http://{host}:10002/{account};"
    )


LAMBDA_ENV = {"AWS_REGION": "us-east-1", "AWS_DEFAULT_REGION": "us-east-1"}


@dataclass(frozen=True)
class Server:
    """An HTTP entrypoint to start and probe. ``command`` None means the image's own CMD."""

    name: str
    command: tuple[str, ...] | None = None


@dataclass(frozen=True)
class Target:
    python: str
    workdir: str
    entry_modules: tuple[str, ...]
    env: dict[str, str] = field(default_factory=dict)
    servers: tuple[Server, ...] = ()
    lambda_handler: bool = False
    azure_host: bool = False
    # The image's package manager: the manifest's `core_brings_on` is per manager.
    package_manager: str = "apt"
    # Microsoft ODBC drivers the base image itself ships, with ACCEPT_EULA=Y in its environment
    # (the Azure Functions image). The build can't remove them without replacing the base.
    base_microsoft_odbc: tuple[str, ...] = ()
    # Microsoft's SQL Server command-line tools the base image ships (under /opt).
    base_microsoft_tools: tuple[str, ...] = ()
    # The cloud (manifest `[clouds]`) a custom image of this target is built for; None for
    # proxied, which takes it from the MCD_CLOUD build argument (read from its cloud marker).
    cloud: str | None = None
    # Why the image cannot offer post-quantum key exchange (the tls check is skipped), or None.
    no_post_quantum: str | None = None
    # OPENSSL_CONF values customers may set, checked besides the image's default config.
    openssl_confs: tuple[str, ...] = ()


VENV_PYTHON = "/app/.venv/bin/python"

TARGETS: dict[str, Target] = {
    "proxied": Target(
        python=VENV_PYTHON,
        workdir="/app",
        # aws_proxied is `proxied` with another CMD, so its entry module is checked here.
        entry_modules=("apollo.interfaces.generic.main", "apollo.interfaces.aws.main"),
        servers=(
            Server("proxied"),
            # Mirrors the aws_proxied stage's CMD in the Dockerfile.
            Server(
                "aws_proxied",
                (
                    "sh",
                    "-c",
                    ". $VENV_DIR/bin/activate && exec gunicorn --bind :$PORT"
                    " apollo.interfaces.aws.main:app",
                ),
            ),
        ),
    ),
    # Not built on branches (see "proxied"); the merge queue and releases still publish it.
    "aws_proxied": Target(
        python=VENV_PYTHON,
        workdir="/app",
        entry_modules=("apollo.interfaces.aws.main",),
        servers=(Server("aws_proxied"),),
        cloud="aws",
    ),
    "cloudrun": Target(
        python=VENV_PYTHON,
        workdir="/app",
        entry_modules=("apollo.interfaces.cloudrun.main", "google.cloud.logging"),
        env=GCP_ENV,
        servers=(Server("cloudrun"),),
        cloud="gcp",
    ),
    "lambda": Target(
        python="/var/lang/bin/python3",
        workdir="/var/task",
        entry_modules=("apollo.interfaces.lambda_function.handler",),
        env=LAMBDA_ENV,
        lambda_handler=True,
        package_manager="dnf",
        cloud="aws",
        # The opt-in TLS 1.0 policy, see resources/lambda/openssl.
        openssl_confs=("/var/task/openssl_tls1.cnf",),
    ),
    "azure": Target(
        python="python",
        workdir="/home/site/wwwroot",
        entry_modules=("function_app",),
        env=AZURE_ENV,
        azure_host=True,
        base_microsoft_odbc=("msodbcsql18",),
        base_microsoft_tools=("mssql-tools18",),
        cloud="azure",
        no_post_quantum=(
            "the Azure Functions Python base image (Ubuntu 24.04) links OpenSSL 3.0,"
            " which has no ML-KEM"
        ),
    ),
}

# Old target names, still accepted: `generic` was the proxied target's name (the Dockerfile keeps
# a `generic` stage that builds the same image), and scripts may still pass it.
TARGET_ALIASES: dict[str, str] = {"generic": "proxied"}


def canonical_target(name: str) -> str:
    """The target ``name`` stands for: itself, or the target an old name was renamed to."""
    return TARGET_ALIASES.get(name, name)


ALL_CHECKS = ("version", "selection", "system", "imports", "ldd", "health", "tls")


@dataclass
class Failure:
    headline: str
    detail: str = ""


@dataclass
class Report:
    target: str
    failures: list[Failure] = field(default_factory=list)

    def fail(self, what: str, detail: str = "") -> None:
        failure = Failure(f"{what} in the {self.target} image", detail.strip())
        self.failures.append(failure)
        print(f"IMAGE CHECK FAILED: {failure.headline}", flush=True)
        if failure.detail:
            print(indent(failure.detail), flush=True)

    def ok(self, message: str) -> None:
        print(f"  ok: {message}", flush=True)


def indent(text: str, limit: int = DETAIL_LINES) -> str:
    lines = text.splitlines()
    if len(lines) > limit:
        lines = lines[:limit] + [f"... ({len(lines) - limit} more lines)"]
    return "\n".join(f"    {line}" for line in lines)


class DockerError(Exception):
    pass


def docker(
    *args: str, timeout: int = 600, check: bool = True
) -> subprocess.CompletedProcess:
    try:
        proc = subprocess.run(
            ["docker", *args], capture_output=True, text=True, timeout=timeout
        )
    except subprocess.TimeoutExpired as exc:
        raise DockerError(f"docker {args[0]} timed out after {timeout}s") from exc
    if check and proc.returncode != 0:
        raise DockerError(
            f"docker {args[0]} exited {proc.returncode}: {tail(proc.stderr)}"
        )
    return proc


def tail(text: str, lines: int = DETAIL_LINES) -> str:
    return "\n".join(text.strip().splitlines()[-lines:])


def env_args(env: dict[str, str]) -> list[str]:
    return [arg for key, value in env.items() for arg in ("-e", f"{key}={value}")]


def parse_result(stdout: str) -> dict[str, Any] | None:
    for line in reversed(stdout.splitlines()):
        if line.startswith(RESULT_MARKER):
            return json.loads(line[len(RESULT_MARKER) :])
    return None


MIN_PYTHON = (3, 11)


def require_python(version: Any = sys.version_info) -> None:
    """Exit with one line on a Python too old for these checks: never run a weaker check."""
    if tuple(version[:2]) < MIN_PYTHON:
        found = ".".join(str(part) for part in version[:3])
        wanted = ".".join(str(part) for part in MIN_PYTHON)
        raise SystemExit(
            f"check_image.py needs Python {wanted} or newer (this is {found}): run it with a"
            " newer python3"
        )


def normalize(name: str) -> str:
    """PEP 503 distribution name."""
    return re.sub(r"[-_.]+", "-", name).lower()


def load_select_requirements() -> Any:
    """scripts/select_requirements.py of this checkout, or None when it can't be loaded (the
    checks copied elsewhere); main() has already required Python 3.11 for its tomllib.
    """
    path = HERE.parents[1] / "scripts" / "select_requirements.py"
    if not path.exists():
        return None
    try:
        spec = importlib.util.spec_from_file_location("_image_check_select", path)
        if spec is None or spec.loader is None:
            return None
        module = importlib.util.module_from_spec(spec)
        sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        return module
    except Exception:  # an unloadable script: fall back to the strict check
        return None


def selection_packages(selection: list[str]) -> set[str] | None:
    """Normalized names of the packages the selection's locked subset installs (the same
    subset the build installs, from this checkout's requirements.txt); None if unknown.

    The lock is the checkout's, so check an image from the checkout it was built from: another
    version's lock may give the selection other packages.
    """
    select_requirements = load_select_requirements()
    lock = HERE.parents[1] / "requirements.txt"
    if select_requirements is None or not lock.exists():
        return None
    try:
        packages = select_requirements.parse_lock(lock.read_text())
        selected = select_requirements.select(packages, selection)
    except Exception:  # an unreadable lock: fall back to the strict check
        return None
    return {normalize(p.name) for p in selected}


def judge_absent(item: dict[str, Any], shipped: set[str] | None) -> str:
    """``absent``, ``shipped`` (present, but every distribution providing it is one the
    selection installs, e.g. dremio's pyarrow.flight in a databricks image, which needs
    pyarrow) or ``present`` (a failure)."""
    if item["ok"]:
        return "absent"
    providers = item.get("providers") or []
    if (
        shipped is not None
        and providers
        and all(normalize(p) in shipped for p in providers)
    ):
        return "shipped"
    return "present"


def parse_selection(value: str | None, known: list[str] | None) -> list[str] | None:
    """The sorted integration names of an image's MCD_INTEGRATIONS; None for every integration.

    Unset (an image from before selections) and ``all`` mean every integration. Raises
    ValueError on an empty value, ``all`` with names, or a name ``known`` doesn't list.
    """
    if value is None:
        return None
    names = sorted({name.strip().lower() for name in value.split(",") if name.strip()})
    if names == [ALL_INTEGRATIONS]:
        return None
    if not names:
        raise ValueError(f"{SELECTION_ENV} is set but empty")
    if ALL_INTEGRATIONS in names:
        raise ValueError(
            f"{SELECTION_ENV}={value!r} combines {ALL_INTEGRATIONS!r} with names"
        )
    if known is None:
        raise ValueError(
            f"{SELECTION_ENV}={value!r} but the image has no integration manifest"
        )
    unknown = [name for name in names if name not in known]
    if unknown:
        raise ValueError(
            f"{SELECTION_ENV}={value!r} names integrations the image's manifest doesn't"
            f" list: {', '.join(unknown)}"
        )
    return names


@dataclass
class ImportPlan:
    """What the imports check expects of an image."""

    modules: list[str]  # must import
    probes: list[str]  # must load
    if_installed: list[str] = field(default_factory=list)  # must import when present
    absent: dict[str, str] = field(
        default_factory=dict
    )  # module -> integration left out


def cloud_requirements(
    cloud: str | None, clouds: dict[str, list[str]] | None
) -> list[str]:
    """The requirement name (scripts/select_requirements.py) the cloud's SDKs add: cloud-<name>
    for a cloud with SDKs of its own, none for one that runs on core (aws) or no cloud.
    """
    if cloud is None or not clouds or not clouds.get(cloud):
        return []
    return [f"cloud-{cloud}"]


def import_plan(
    selection: list[str] | None,
    integrations: dict[str, list[str]] | None,
    entry_modules: tuple[str, ...],
    clouds: dict[str, list[str]] | None = None,
    cloud: str | None = None,
) -> ImportPlan:
    """Every native module, cloud SDK module and probe for a full image; for a selection, core,
    the selected integrations' modules and its cloud's SDK modules, and the other integrations'
    driver modules and the other clouds' SDK modules (owner ``cloud-<name>``) as absent.
    ``clouds`` is the manifest's cloud -> SDK modules (None: an image from before the cloud
    split), ``cloud`` the image's cloud (``none`` for no cloud)."""
    if selection is None or integrations is None:
        every_cloud = [m for modules in (clouds or {}).values() for m in modules]
        return ImportPlan(
            list(dict.fromkeys([*NATIVE_MODULES, *every_cloud, *entry_modules])),
            list(PROBES),
        )
    selected = [m for name in selection for m in integrations.get(name, [])]
    absent = {
        module: name
        for name, modules in integrations.items()
        if name not in selection
        for module in modules
    }
    own_cloud = list((clouds or {}).get(cloud or "", []))
    absent.update(
        {
            module: f"cloud-{name}"
            for name, modules in (clouds or {}).items()
            if name != cloud
            for module in modules
            if module not in own_cloud
        }
    )
    modules = list(
        dict.fromkeys([*CORE_NATIVE_MODULES, *selected, *own_cloud, *entry_modules])
    )
    return ImportPlan(
        modules=modules,
        probes=[p for p in PROBES if PROBE_OWNERS[p] in selection],
        if_installed=[
            m for m in NATIVE_MODULES if m not in modules and m not in absent
        ],
        absent=absent,
    )


def release_version(found: str) -> bool:
    """Whether a version file (``<code_version>,<build_number>``) is shaped like a release's:
    not the Dockerfile's ``local`` default, no leading ``v``, and a positive integer build.
    """
    code_version, _, build = found.partition(",")
    return (
        code_version != "local"
        and re.fullmatch(r"[^\s,v][^\s,]*", code_version) is not None
        and re.fullmatch(r"[1-9][0-9]*", build) is not None
    )


class Checker:
    def __init__(self, target: str, image: str, expected_version: str | None) -> None:
        target = canonical_target(target)
        self.name = target
        self.target = TARGETS[target]
        self.image = image
        self.expected_version = expected_version
        self.report = Report(target)
        self._tmp = tempfile.TemporaryDirectory(prefix="image-check-")
        self._mounts: list[str] = []
        self._build_info: dict[str, Any] | None = None
        if self.target.env.get("GOOGLE_APPLICATION_CREDENTIALS"):
            creds = Path(self._tmp.name) / "gcp.json"
            creds.write_text(json.dumps(GCP_DUMMY_CREDENTIALS))
            creds.chmod(0o644)
            self._mounts = ["-v", f"{creds}:{GCP_CREDENTIALS_PATH}:ro"]

    def run_args(self) -> list[str]:
        args = ["run", "--rm", "--platform", "linux/amd64", "--network", "none"]
        args += ["-w", self.target.workdir]
        return args + env_args(self.target.env) + self._mounts

    def probe(
        self, request: dict[str, Any], timeout: int = 600
    ) -> tuple[dict[str, Any] | None, str]:
        """Run in_image.py in a fresh container; returns (result, combined output)."""
        proc = docker(
            *self.run_args(),
            "--entrypoint",
            self.target.python,
            self.image,
            "-c",
            PROBE_SOURCE,
            json.dumps(request),
            timeout=timeout,
            check=False,
        )
        return parse_result(proc.stdout), (proc.stdout + proc.stderr)

    # -- checks ---------------------------------------------------------------------------

    def check_version(self) -> None:
        """The version file is the expected one, and a custom build's is a release's."""
        # A selection the probe can't read fails the selection check, once: here the image
        # counts as full (compared when --expected-version is given, else skipped).
        try:
            custom = self.selection()[1] is not None
        except (DockerError, ValueError):
            custom = False
        if not custom and not self.expected_version:
            print("  skip: version (no --expected-version given)")
            return
        proc = docker(
            *self.run_args(),
            "--entrypoint",
            self.target.python,
            self.image,
            "apollo/agent/settings.py",
            check=False,
        )
        found = proc.stdout.strip()
        if proc.returncode != 0 or (
            self.expected_version and found != self.expected_version
        ):
            self.report.fail(
                "version file check failed",
                f"expected {self.expected_version!r}, found {found!r}\n{tail(proc.stderr, 10)}",
            )
        elif custom and not release_version(found):
            self.report.fail(
                f"custom build reports version {found!r}",
                "build a selection with --build-arg code_version=<release version> and "
                "--build-arg build_number=<that release's build number>: Monte Carlo decides "
                "what the agent supports from its build number (docs/custom-images.md)",
            )
        else:
            self.report.ok(f"version file is {found}")

    def build_info(self) -> dict[str, Any]:
        """The image's selection, manifest and marker (in_image.py build-info), once.

        Raises DockerError when the probe can't run, which fails the calling check.
        """
        if self._build_info is None:
            result, output = self.probe({"mode": "build-info"})
            if result is None or "fatal" in result:
                raise DockerError(
                    "could not read the image's integration selection: "
                    + ((result or {}).get("fatal") or tail(output))
                )
            self._build_info = result
        return self._build_info

    def selection(self) -> tuple[str | None, list[str] | None]:
        """(raw MCD_INTEGRATIONS, sorted names or None for every integration); ValueError
        when the image's value is not valid."""
        info = self.build_info()
        raw = info.get("selection")
        return raw, parse_selection(raw, _names(info.get("integrations")))

    def _checked_selection(
        self, what: str
    ) -> tuple[str | None, list[str] | None] | None:
        """``selection()``, or None after reporting why ``what`` could not run."""
        try:
            return self.selection()
        except DockerError as exc:
            self.report.fail(f"{what} could not run ({self.target.python})", str(exc))
        except ValueError as exc:
            self.report.fail("integration selection is not valid", str(exc))
        return None

    def check_selection(self) -> None:
        """The custom build marker agrees with the image's selection."""
        checked = self._checked_selection("selection check")
        if checked is None:
            return
        raw, selection = checked
        marker = self.build_info().get("marker") or {}
        label = (
            f"{SELECTION_ENV}={raw}" if raw is not None else f"{SELECTION_ENV} unset"
        )
        if selection is None:
            if marker.get("exists"):
                self.report.fail(
                    f"custom build marker {MARKER_PATH} found in a full image ({label})",
                    repr(marker.get("content", marker.get("error", ""))),
                )
            else:
                self.report.ok(f"{label}: full image, no custom build marker")
            self._check_cloud_marker(selection, label)
            return
        expected = ",".join(selection)
        if not marker.get("exists"):
            self.report.fail(
                f"custom build marker {MARKER_PATH} missing ({label})",
                "an image built with a selection must carry the marker",
            )
        elif "error" in marker:
            self.report.fail(
                f"custom build marker {MARKER_PATH} is not readable", marker["error"]
            )
        elif marker.get("content", "").strip() != expected:
            self.report.fail(
                f"custom build marker {MARKER_PATH} does not match {label}",
                f"expected {expected!r}, found {marker.get('content')!r}",
            )
        else:
            self.report.ok(f"{label}: custom build marker lists {expected}")
        self._check_cloud_marker(selection, label)

    def image_cloud(self) -> str | None:
        """The cloud the image's cloud marker names, stripped and lowercase; None without one."""
        marker = self.build_info().get("cloud_marker") or {}
        if not marker.get("exists") or "error" in marker:
            return None
        return str(marker.get("content", "")).strip().lower()

    def _check_cloud_marker(self, selection: list[str] | None, label: str) -> None:
        info = self.build_info()
        clouds = info.get("clouds")
        if clouds is None:
            return  # an image from before the cloud split
        marker = info.get("cloud_marker") or {}
        if selection is None:
            if marker.get("exists"):
                self.report.fail(
                    f"cloud marker {CLOUD_MARKER_PATH} found in a full image ({label})",
                    repr(marker.get("content", marker.get("error", ""))),
                )
            else:
                self.report.ok(f"{label}: full image, no cloud marker, every cloud")
            return
        if not marker.get("exists"):
            self.report.fail(
                f"cloud marker {CLOUD_MARKER_PATH} missing ({label})",
                "an image built with a selection must carry the cloud it was built for",
            )
            return
        if "error" in marker:
            self.report.fail(
                f"cloud marker {CLOUD_MARKER_PATH} is not readable", marker["error"]
            )
            return
        found = self.image_cloud()
        known = [*clouds, NO_CLOUD]
        expected = self.target.cloud
        if found not in known:
            self.report.fail(
                f"cloud marker {CLOUD_MARKER_PATH} names an unknown cloud",
                f"found {marker.get('content')!r}, known: {', '.join(known)}",
            )
        elif expected is not None and found != expected:
            self.report.fail(
                f"cloud marker {CLOUD_MARKER_PATH} does not match the {self.name} target",
                f"expected {expected!r}, found {found!r}",
            )
        else:
            self.report.ok(f"{label}: cloud marker names {found}")

    def check_system(self) -> None:
        """The manifest's system packages with ``paths`` are in the image exactly when core or a
        selected integration owns them (every integration for a full image), except where a core
        package brings them anyway (``core_brings_on``). And the image accepts Microsoft's
        licence terms and has a Microsoft ODBC driver only with ``sql-server``, or where its base
        image brings them (``Target.base_microsoft_odbc``)."""
        checked = self._checked_selection("system package check")
        if checked is None:
            return
        raw, selection = checked
        system = self.build_info().get("system")
        if system is None:
            print(
                "  skip: system packages (the image's manifest has no [system_packages])"
            )
            return
        owners: dict[str, list[str]] = system["owners"]
        wanted = set(system["core"]).union(
            *(owners[name] for name in (owners if selection is None else selection))
        )
        label = f"{SELECTION_ENV}={raw}" if selection is not None else "full image"
        brought = {
            piece
            for piece, managers in system.get("core_brings_on", {}).items()
            if self.target.package_manager in managers
        }
        problems = self._check_licence(system, wanted, owners, label)
        for piece, paths in sorted(system["paths"].items()):
            for path, exists in sorted(paths.items()):
                if piece in wanted and not exists:
                    problems += 1
                    self.report.fail(f"{path} ({piece}) missing ({label})")
                elif piece not in wanted and exists and piece not in brought:
                    problems += 1
                    owner = ", ".join(
                        n for n, pieces in owners.items() if piece in pieces
                    )
                    self.report.fail(
                        f"{path} ({piece}) found although {label} leaves out {owner}"
                    )
        if not problems:
            present = sorted(
                p for p in system["paths"] if p in wanted and system["paths"][p]
            )
            absent = sorted(
                p for p in system["paths"] if p not in wanted and p not in brought
            )
            anyway = sorted(p for p in brought if p not in wanted)
            self.report.ok(
                f"{label}: system packages present: {', '.join(present) or 'none'};"
                f" absent: {', '.join(absent) or 'none'}"
                + (f"; there through core: {', '.join(anyway)}" if anyway else "")
            )

    def _check_licence(
        self,
        system: dict[str, Any],
        wanted: set[str],
        owners: dict[str, list[str]],
        label: str,
    ) -> int:
        """Failures: ACCEPT_EULA in the environment, or a Microsoft ODBC driver or Microsoft
        SQL Server tools that the selection and the base image don't account for. Where the
        base image brings some, reports what is actually there."""
        if "microsoft_odbc" not in system:  # an image from before this check
            return 0
        base_odbc = set(self.target.base_microsoft_odbc)
        base_tools = set(self.target.base_microsoft_tools)
        selected = "msodbcsql17" in wanted
        allowed = base_odbc | ({"msodbcsql17"} if selected else set())
        driver_owner = ", ".join(
            n for n, pieces in owners.items() if "msodbcsql17" in pieces
        )
        why = (
            f"({label})" if selected else f"although {label} leaves out {driver_owner}"
        )
        problems = 0
        for driver in system["microsoft_odbc"]:
            if driver not in allowed:
                problems += 1
                self.report.fail(
                    f"Microsoft ODBC driver /opt/microsoft/{driver} found {why}"
                )
        tools = system.get("microsoft_tools", [])
        for tool in tools:
            if tool not in base_tools:  # the build never installs them
                problems += 1
                self.report.fail(f"Microsoft tools /opt/{tool} found {why}")
        eula = system["accept_eula"]
        exception = base_odbc or base_tools
        if eula and not exception:
            problems += 1
            self.report.fail(f"ACCEPT_EULA={eula} in the environment ({label})")
        if exception and not problems:
            brought = sorted(
                d for d in system["microsoft_odbc"] if d in base_odbc
            ) + sorted(t for t in tools if t in base_tools)
            what = ", ".join(brought) if brought else "no Microsoft driver or tools"
            accepts = (
                f" and sets ACCEPT_EULA={eula}"
                if eula
                else " and doesn't set ACCEPT_EULA"
            )
            self.report.ok(
                f"{label}: the base image brings {what}{accepts}"
                " (documented exception, docs/custom-images.md)"
            )
        return problems

    def check_imports(self) -> None:
        checked = self._checked_selection("import check")
        if checked is None:
            return
        raw, selection = checked
        integrations = self.build_info().get("integrations")
        clouds = self.build_info().get("clouds")
        cloud = self.image_cloud() if selection is not None else None
        plan = import_plan(
            selection, integrations, self.target.entry_modules, clouds, cloud
        )
        request: dict[str, Any] = {
            "mode": "imports",
            "modules": plan.modules,
            "probes": plan.probes,
        }
        if selection is not None:
            request["if_installed"] = plan.if_installed
            request["absent"] = list(plan.absent)
        result, output = self.probe(request)
        if result is None or "fatal" in result:
            self.report.fail(
                f"import check could not run ({self.target.python})",
                (result or {}).get("fatal") or tail(output),
            )
            return
        for item in result["imports"]:
            if not item["ok"]:
                self.report.fail(f"{item['name']} import failed", item["error"])
        for item in result["probes"]:
            if not item["ok"]:
                self.report.fail(f"{item['name']} failed to load", item["error"])
        shipped = (
            selection_packages(selection + cloud_requirements(cloud, clouds))
            if selection is not None
            else None
        )
        shared = []
        for item in result.get("absent", []):
            verdict = judge_absent(item, shipped)
            if verdict == "shipped":
                shared.append(item["name"])
                if item.get("import_error"):
                    self.report.fail(
                        f"{item['name']} import failed", item["import_error"]
                    )
            elif verdict == "present":
                owner = plan.absent.get(item["name"], "?")
                providers = ", ".join(item.get("providers") or []) or "unknown package"
                if shipped is None:
                    why = (
                        f"from {providers}; could not read this checkout's requirements.txt"
                        " with scripts/select_requirements.py to tell whether the selection"
                        " installs it"
                    )
                else:
                    why = f"from {providers}, which the selection's locked requirements do not install"
                if owner.startswith("cloud-"):
                    headline = (
                        f"{item['name']} ({owner}) is not absent although the image is"
                        f" built for cloud {cloud} ({SELECTION_ENV}={raw})"
                    )
                else:
                    headline = (
                        f"{item['name']} ({owner}) is not absent although"
                        f" {SELECTION_ENV}={raw} leaves {owner} out"
                    )
                self.report.fail(headline, f"{item['error']} ({why})")
        checked = [i for i in result["imports"] if not i.get("skipped")]
        passed = sum(i["ok"] for i in checked + result["probes"])
        message = f"{passed}/{len(checked) + len(result['probes'])} imports and probes"
        if selection is not None:
            skipped = len(result["imports"]) - len(checked)
            gone = sum(i["ok"] for i in result.get("absent", []))
            message = (
                f"{SELECTION_ENV}={raw}: {message} ({skipped} not shipped),"
                f" {gone}/{len(plan.absent)} driver and SDK modules of the other integrations"
                f" and clouds absent (cloud {cloud})"
            )
            if shared:
                message += (
                    f", {len(shared)} shipped by the selection's packages"
                    f" ({', '.join(sorted(shared))})"
                )
            if shipped is None:
                message += (
                    " (requirements.txt not available: shared modules not allowed)"
                )
        self.report.ok(message)

    def check_ldd(self) -> None:
        result, output = self.probe(
            {"mode": "ldd", "extra_dirs": list(NATIVE_LIB_DIRS)}
        )
        if result is None or "fatal" in result:
            self.report.fail(
                "ldd check could not run", (result or {}).get("fatal") or tail(output)
            )
            return
        problems = 0
        for item in result["missing"]:
            libs = [
                lib
                for lib in item["libs"]
                if not any(
                    part in item["file"] and lib == ignored
                    for part, ignored in LDD_IGNORED
                )
            ]
            for lib in libs:
                problems += 1
                self.report.fail(f"{lib} not found for {item['file']} (ldd)")
        if not problems:
            self.report.ok(
                f"ldd: {result['scanned']} shared objects resolve ({result['tool']})"
            )

    def check_tls(self) -> None:
        """The default SSL contexts complete a TLS 1.3 handshake with a server that accepts
        only the hybrid post-quantum group X25519MLKEM768 (classical groups stay as fallback:
        the image's policy only puts the hybrid group first)."""
        if self.target.no_post_quantum:
            print(f"  skip: tls ({self.target.no_post_quantum})")
            return
        confs = ["", *self.target.openssl_confs]
        result, output = self.probe({"mode": "tls", "client_confs": confs}, timeout=300)
        if result is None or "fatal" in result:
            self.report.fail(
                "tls check could not run", (result or {}).get("fatal") or tail(output)
            )
            return
        # Only the server's refusal proves it is X25519MLKEM768-only: a control client that
        # connected, crashed or could not load its config proves nothing.
        control = result["control"]
        if not control or not all(
            "HANDSHAKE_FAILURE" in value for value in control.values()
        ):
            self.report.fail(
                "tls check is not valid: the X25519MLKEM768-only test server did not refuse"
                " a client limited to classical groups",
                json.dumps(control, indent=2),
            )
            return
        retry = result.get("retry") or {}
        if not retry or not all(
            "HelloRetryRequest" in value for value in retry.values()
        ):
            self.report.fail(
                "tls check is not valid: a client with no X25519MLKEM768 key share was not"
                " reported as a HelloRetryRequest",
                json.dumps(retry, indent=2),
            )
            return
        failed = False
        for conf, handshakes in result["clients"].items():
            label = f"OPENSSL_CONF={conf}" if conf else "the default OpenSSL config"
            for client, outcome in handshakes.items():
                if outcome != "ok":
                    failed = True
                    self.report.fail(
                        f"{client} with {label} fails the X25519MLKEM768-only handshake",
                        f"{result['openssl']}: {outcome}",
                    )
        if not failed:
            self.report.ok(
                f"tls: X25519MLKEM768 handshake ok for {len(confs)} OpenSSL config(s);"
                " controls: classical-only refused, no key share retried"
                f" ({result['openssl']})"
            )

    def check_health(self) -> None:
        for server in self.target.servers:
            self._check_http_server(server)
        if self.target.lambda_handler:
            self._check_lambda_handler()
        if self.target.azure_host:
            self._check_azure_host()

    def _check_health_result(
        self, what: str, result: dict[str, Any] | None, logs: str
    ) -> None:
        if result is None or "fatal" in result or result.get("status") != 200:
            reason = (
                (result or {}).get("fatal")
                or (result or {}).get("error")
                or "no result"
            )
            self.report.fail(
                f"{what} health check failed", f"{reason}\n--- output ---\n{tail(logs)}"
            )
            return
        found = f"{result.get('version')},{result.get('build')}"
        if self.expected_version and found != self.expected_version:
            self.report.fail(
                f"{what} health reported the wrong version",
                f"expected {self.expected_version!r}, found {found!r}",
            )
            return
        self.report.ok(f"{what} health: HTTP 200, version {found}")

    def _serve_and_probe(
        self,
        what: str,
        run_args: list[str],
        command: tuple[str, ...] | None = None,
        headers: dict[str, str] | None = None,
        timeout: int = 90,
    ) -> None:
        """Start the image's server detached, then poll health from inside the container."""
        run = ["run", "-d", "--platform", "linux/amd64", "-e", f"PORT={PORT}"]
        run += run_args + env_args(self.target.env) + self._mounts + [self.image]
        container = docker(*run, *(command or ())).stdout.strip()
        try:
            request = {
                "mode": "http-health",
                "url": f"http://127.0.0.1:{PORT}/api/v1/test/health",
                "headers": headers or {},
                "timeout": timeout,
            }
            proc = docker(
                "exec",
                container,
                self.target.python,
                "-c",
                PROBE_SOURCE,
                json.dumps(request),
                timeout=timeout + 90,
                check=False,
            )
            result = parse_result(proc.stdout)
            if result is None:
                # exec fails outright when the server died and took the container with it
                result = {
                    "error": tail(proc.stdout + proc.stderr, 10) or "container exited"
                }
            logs = docker("logs", container, check=False)
            self._check_health_result(what, result, logs.stdout + logs.stderr)
        finally:
            docker("rm", "-f", container, check=False)

    def _check_http_server(self, server: Server) -> None:
        self._serve_and_probe(
            f"{server.name} entrypoint", ["--network", "none"], command=server.command
        )

    def _check_lambda_handler(self) -> None:
        inspect = docker("image", "inspect", "-f", "{{json .Config.Cmd}}", self.image)
        cmd = json.loads(inspect.stdout) or []
        if len(cmd) != 1:
            self.report.fail(
                "lambda CMD is not a single handler path", f"CMD is {cmd!r}"
            )
            return
        result, output = self.probe({"mode": "lambda-health", "handler": cmd[0]})
        self._check_health_result(f"lambda handler {cmd[0]}", result, output)

    def _check_azure_host(self) -> None:
        """Start the Functions host with its real entrypoint and call health through it.

        A host that can't start, or a worker that can't load function_app, leaves a
        deployed agent answering 503 and unable to upgrade itself. The host needs a
        storage account (Durable Functions) and a function key (the route's auth level):
        an Azurite container on a private network, and a pre-seeded file-based key.
        Both networks allow outbound traffic: the host may fetch its extension bundle.
        """
        suffix = f"{os.getpid()}-{int(time.time())}"
        network, azurite = f"image-check-{suffix}", f"image-check-azurite-{suffix}"
        keys = Path(self._tmp.name) / "host.json"
        keys.write_text(json.dumps(AZURE_HOST_KEYS))
        keys.chmod(0o644)
        docker("network", "create", network)
        try:
            docker(
                "run", "-d", "--rm", "--name", azurite, "--network", network, *AZURITE
            )
            self._serve_and_probe(
                "Azure Functions host",
                [
                    "--network",
                    network,
                    "-e",
                    f"AzureWebJobsStorage={azurite_connection_string(azurite)}",
                    "-e",
                    "AzureWebJobsSecretStorageType=files",
                    "-v",
                    f"{keys}:/azure-functions-host/Secrets/host.json:ro",
                ],
                headers={"x-functions-key": AZURE_FUNCTION_KEY},
                timeout=180,
            )
        finally:
            docker("rm", "-f", azurite, check=False)
            docker("network", "rm", network, check=False)

    def run(self, checks: list[str]) -> Report:
        print(
            f"==> image checks for the {self.name} image ({self.image}): {', '.join(checks)}"
        )
        for check in checks:
            started = time.monotonic()
            print(f"--- {check}", flush=True)
            try:
                getattr(self, f"check_{check}")()
            except DockerError as exc:
                self.report.fail(f"{check} check could not run docker", str(exc))
            except Exception as exc:  # keep going, and keep the failure readable
                self.report.fail(
                    f"{check} check crashed", f"{type(exc).__name__}: {exc}"
                )
            print(f"    ({time.monotonic() - started:.0f}s)", flush=True)
        self._tmp.cleanup()
        return self.report


def _names(integrations: dict[str, list[str]] | None) -> list[str] | None:
    return None if integrations is None else list(integrations)


def summarize(report: Report) -> int:
    if not report.failures:
        print(f"==> all image checks passed for the {report.target} image")
        return 0
    print(
        f"==> {len(report.failures)} image check(s) failed for the {report.target} image:"
    )
    for failure in report.failures:
        print(f"  - {failure.headline}")
    return 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--target",
        required=True,
        choices=sorted([*TARGETS, *TARGET_ALIASES]),
        help="the Dockerfile target (generic is the old name of proxied)",
    )
    parser.add_argument(
        "--image", help="image to check (default: apollo-check:<target>)"
    )
    parser.add_argument(
        "--expected-version", help="expected '<code_version>,<build_number>'"
    )
    parser.add_argument(
        "--checks",
        default=",".join(ALL_CHECKS),
        help=f"comma-separated subset of {','.join(ALL_CHECKS)}",
    )
    args = parser.parse_args(argv)
    # The default image name keeps the name given (apollo-check:generic for --target generic).
    args.target_name = args.target
    args.target = canonical_target(args.target)
    args.checks = [c for c in args.checks.split(",") if c]
    unknown = sorted(set(args.checks) - set(ALL_CHECKS))
    if unknown:
        parser.error(f"unknown checks: {', '.join(unknown)}")
    return args


def main(argv: list[str] | None = None) -> int:
    require_python()
    args = parse_args(sys.argv[1:] if argv is None else argv)
    image = args.image or f"apollo-check:{args.target_name}"
    report = Checker(args.target, image, args.expected_version).run(args.checks)
    return summarize(report)


if __name__ == "__main__":
    sys.exit(main())
