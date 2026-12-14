"""
The agent's core must import and serve requests with no integration installed.

Each test runs a fresh interpreter, because this test session has already imported most drivers.
"""

import json
import os
import subprocess
import sys
from pathlib import Path
from unittest import TestCase

from apollo.agent.integrations import MCD_INTEGRATIONS_ENV_VAR, get_manifest

_REPO_ROOT = Path(__file__).resolve().parent.parent

# Entry points of the shipped images. The Cloud Run one needs Google credentials at import time,
# so it is not checked here.
_ENTRY_POINTS = [
    "apollo.interfaces.generic.main",
    "apollo.interfaces.aws.main",
    "apollo.interfaces.azure.main",
    "apollo.interfaces.lambda_function.handler",
]

# The Lambda handler imports apig-wsgi, which only the Lambda image installs (not the test image):
# where it is missing, a stand-in lets the handler import. It is not a driver.
_PRELUDE = """
import importlib.util, sys, types
if importlib.util.find_spec("apig_wsgi") is None:
    stand_in = types.ModuleType("apig_wsgi")
    stand_in.make_lambda_handler = lambda app, **kwargs: app
    sys.modules["apig_wsgi"] = stand_in
"""

# The entry point of the Azure image, which has the Azure SDK (cloud-azure): its platform code
# uses it. The others run on images of any cloud.
_AZURE_ENTRY_POINT = "apollo.interfaces.azure.main"
_ANY_CLOUD_ENTRY_POINTS = [e for e in _ENTRY_POINTS if e != _AZURE_ENTRY_POINT]


def _cloud_modules(*clouds: str) -> list[str]:
    """The SDK modules of these clouds (manifest `[clouds]`); every cloud's when none given."""
    return [
        module
        for name, cloud in get_manifest().clouds.items()
        if not clouds or name in clouds
        for module in cloud.imports
    ]


def _driver_modules() -> list[str]:
    """Every integration's driver modules and every cloud's SDK modules: what a custom image for
    AWS (or no cloud) with no integration would not have."""
    modules = [
        module
        for integration in get_manifest().integrations.values()
        for module in integration.imports
    ]
    return modules + _cloud_modules()


def _blocked_packages() -> list[str]:
    """
    What a slim image would not have: the top-level package of each driver module, except in
    the `google` and `azure` namespaces, which other libraries share: there only the driver's own
    subpackage is left out.
    """
    blocked = set()
    for module in _driver_modules():
        root = module.split(".")[0]
        blocked.add(module if root in ("google", "azure") else root)
    return sorted(blocked)


_IMPORTED_DRIVERS_SCRIPT = """
import importlib, json, sys
entry_points, drivers = json.loads(sys.argv[1]), json.loads(sys.argv[2])
for entry_point in entry_points:
    importlib.import_module(entry_point)
print(json.dumps(sorted(m for m in drivers if m in sys.modules)))
"""

_WITHOUT_DRIVERS_SCRIPT = """
import importlib, importlib.abc, json, sys
entry_points, blocked = json.loads(sys.argv[1]), json.loads(sys.argv[2])

class NotInstalled(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        if any(name == b or name.startswith(b + ".") for b in blocked):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None

sys.meta_path.insert(0, NotInstalled())
for entry_point in entry_points:
    importlib.import_module(entry_point)

from apollo.interfaces.generic.main import app
client = app.test_client()
health = client.get("/api/v1/test/health")
types = client.post("/api/v1/agent/connectors/types", json={})
execute = client.post(
    "/api/v1/agent/execute/snowflake/test_operation",
    json={
        "credentials": {"connect_args": {"user": "fake-user", "account": "fake-account"}},
        "operation": {"trace_id": "1", "commands": [{"method": "cursor"}]},
    },
)
key_vault = client.post(
    "/api/v1/agent/execute/snowflake/test_operation",
    json={
        "credentials": {
            "self_hosted_credentials_type": "azure_key_vault",
            "vault_name": "fake-vault",
            "secret_name": "fake-secret",
        },
        "operation": {"trace_id": "1", "commands": [{"method": "cursor"}]},
    },
)
print(json.dumps({
    "health": health.status_code,
    "types": [types.status_code, types.get_json()],
    "execute": [execute.status_code, execute.get_json()],
    "key_vault": [key_vault.status_code, key_vault.get_json()],
}))
"""


def _import_path() -> str:
    return os.pathsep.join([str(_REPO_ROOT), *(p for p in sys.path if p)])


def _run(script: str, *args: list[str], env: dict[str, str] | None = None) -> str:
    result = subprocess.run(
        [sys.executable, "-c", _PRELUDE + script, *(json.dumps(a) for a in args)],
        cwd=_REPO_ROOT,
        # the same import path as this process: some test images install packages outside
        # site-packages and point PYTHONPATH at them
        env={**os.environ, "PYTHONPATH": _import_path(), **(env or {})},
        capture_output=True,
        text=True,
        timeout=180,
    )
    if result.returncode != 0:
        raise AssertionError(f"subprocess failed:\n{result.stderr[-4000:]}")
    # the last line is the result; the agent may log before it
    return result.stdout.strip().splitlines()[-1]


class CoreStartsAloneTests(TestCase):
    def test_entry_points_import_no_driver(self):
        imported = json.loads(
            _run(_IMPORTED_DRIVERS_SCRIPT, _ANY_CLOUD_ENTRY_POINTS, _driver_modules())
        )
        self.assertEqual([], imported)

    def test_azure_entry_point_imports_no_driver_nor_another_clouds_sdk(self):
        modules = [m for m in _driver_modules() if m not in _cloud_modules("azure")]
        imported = json.loads(
            _run(_IMPORTED_DRIVERS_SCRIPT, [_AZURE_ENTRY_POINT], modules)
        )
        self.assertEqual([], imported)

    def test_agent_serves_requests_without_any_driver(self):
        output = json.loads(
            _run(
                _WITHOUT_DRIVERS_SCRIPT,
                _ANY_CLOUD_ENTRY_POINTS,
                _blocked_packages(),
                env={MCD_INTEGRATIONS_ENV_VAR: ""},
            )
        )
        self.assertEqual(200, output["health"])

        status, types = output["types"]
        self.assertEqual(200, status)
        self.assertIn("snowflake", types["__mcd_result__"]["connector_types"]["native"])

        # Not refused by a selection (there is none), but the driver is not installed.
        status, execute = output["execute"]
        self.assertEqual(200, status)
        self.assertEqual("IntegrationNotAvailableError", execute["__mcd_error_type__"])
        self.assertIn("built without snowflake", execute["__mcd_error__"])
        # The driver is what is missing, not a cloud SDK the credential pipeline (CTP) imports
        # for some other connector (the Postgres Azure managed identity step).
        self.assertTrue(
            execute["__mcd_error_attrs__"]["missing_module"].startswith("snowflake"),
            execute["__mcd_error_attrs__"],
        )

        # A credential backend whose cloud SDK is not installed: the clear error, not a
        # ModuleNotFoundError naming a Python module.
        status, key_vault = output["key_vault"]
        self.assertEqual(400, status)
        self.assertEqual(
            "IntegrationNotAvailableError", key_vault["__mcd_error_type__"]
        )
        self.assertIn("built without Azure support", key_vault["__mcd_error__"])

    def test_blocked_packages_cover_every_driver(self):
        # Guards the test above: blocking must leave none of the driver modules importable.
        blocked = _blocked_packages()
        for module in _driver_modules():
            self.assertTrue(
                any(module == b or module.startswith(b + ".") for b in blocked), module
            )
