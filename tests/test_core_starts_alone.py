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

# Cloud SDKs used only by the optional Azure Key Vault and GCP Secret Manager credential backends.
_CREDENTIAL_BACKEND_MODULES = ["azure.keyvault", "google.cloud.secretmanager"]


def _driver_modules() -> list[str]:
    modules = [
        module
        for integration in get_manifest().integrations.values()
        for module in integration.imports
    ]
    return modules + _CREDENTIAL_BACKEND_MODULES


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
print(json.dumps({
    "health": health.status_code,
    "types": [types.status_code, types.get_json()],
    "execute": [execute.status_code, execute.get_json()],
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
            _run(_IMPORTED_DRIVERS_SCRIPT, _ENTRY_POINTS, _driver_modules())
        )
        self.assertEqual([], imported)

    def test_agent_serves_requests_without_any_driver(self):
        output = json.loads(
            _run(
                _WITHOUT_DRIVERS_SCRIPT,
                _ENTRY_POINTS,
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

    def test_blocked_packages_cover_every_driver(self):
        # Guards the test above: blocking must leave none of the driver modules importable.
        blocked = _blocked_packages()
        for module in _driver_modules():
            self.assertTrue(
                any(module == b or module.startswith(b + ".") for b in blocked), module
            )
