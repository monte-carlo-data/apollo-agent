"""scripts/slim_checks/slim_check.py: the slim install checks (docs/slim-builds-ci.md).

Run by the slim-core CI job in a core-only venv (no driver installed), with --noconftest.
"""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "slim_checks" / "slim_check.py"
if not SCRIPT.is_file():
    # The `tests` Docker stages copy tests/ but not scripts/; the slim-core job runs these.
    pytest.skip("scripts/ is not in this checkout", allow_module_level=True)

_spec = importlib.util.spec_from_file_location("slim_check", SCRIPT)
assert _spec and _spec.loader
slim_check = importlib.util.module_from_spec(_spec)
sys.modules["slim_check"] = slim_check
_spec.loader.exec_module(slim_check)
Integration = slim_check.Integration

FAKES = [
    Integration("alpha", ("alpha",), ("slim_fake_alpha_driver",)),
    Integration("beta", ("beta", "beta-two"), ("slim_fake_ns.beta_driver",)),
    Integration("gamma", ("gamma",), ()),
]


def _write(path: Path, text: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def test_manifest_names_match_the_manifest_file():
    import tomllib

    manifest = tomllib.loads(
        (ROOT / "apollo/integrations/integrations.toml").read_text()
    )
    names = [i.name for i in slim_check.load_manifest()]
    assert names == list(manifest["integrations"])
    assert "snowflake" in names and "aws-services" in names


def test_shards_cover_every_name_once():
    names = [f"n{i}" for i in range(29)]
    shards = [slim_check.shard(names, f"{i}/4") for i in range(4)]
    assert sorted(sum(shards, [])) == sorted(names)
    assert all(shards)
    assert slim_check.shard(names, None) == names


@pytest.mark.parametrize("spec", ["4/4", "x/2", "1", "-1/2"])
def test_bad_shard_spec(spec):
    with pytest.raises(ValueError):
        slim_check.shard(["a"], spec)


@pytest.mark.parametrize(
    "missing, owner",
    [
        ("slim_fake_alpha_driver", "alpha"),
        ("slim_fake_alpha_driver.sub", "alpha"),
        ("slim_fake_ns", "beta"),
        ("slim_fake_ns.beta_driver", "beta"),
        ("unrelated", None),
        ("google", None),
        ("azure", None),
    ],
)
def test_owner_of_module(missing, owner):
    found = slim_check.owner_of_module(missing, FAKES)
    assert (found.name if found else None) == owner


def test_core_reports_an_installed_driver_as_a_leak(tmp_path, monkeypatch, capsys):
    _write(tmp_path / "slim_fake_alpha_driver.py", "")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(slim_check, "ENTRY_POINTS", ())
    monkeypatch.setattr(slim_check, "check_installed_package", lambda *a: [])
    failures = slim_check.check_core(FAKES)
    assert failures == [
        "slim-check core: driver module slim_fake_alpha_driver (integration alpha) is "
        "installed without its extra (by core or a platform add-on); its package belongs in "
        "requirements/alpha.in only"
    ]
    assert capsys.readouterr().out.strip() == failures[0]


def test_parent_package_failing_to_load_counts_as_installed(tmp_path, monkeypatch):
    _write(
        tmp_path / "slim_fake_ns" / "__init__.py",
        "raise ImportError('libx.so: nope')\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert slim_check.is_installed("slim_fake_ns.beta_driver")
    assert not slim_check.is_installed("slim_fake_absent.beta_driver")


def test_core_passes_when_no_driver_is_installed(monkeypatch, capsys):
    monkeypatch.setattr(slim_check, "ENTRY_POINTS", ())
    monkeypatch.setattr(slim_check, "check_installed_package", lambda *a: [])
    assert slim_check.check_core(FAKES) == []
    assert "slim-check core: ok" in capsys.readouterr().out


def _completed(returncode, stdout="", stderr=""):
    return subprocess.CompletedProcess([], returncode, stdout, stderr)


@pytest.mark.parametrize(
    "result, failure",
    [
        (
            _completed(
                1, stderr="Traceback...\nModuleNotFoundError: No module named 'apollo'"
            ),
            "slim-check core: the installed package does not load apollo.agent.agent: "
            "ModuleNotFoundError: No module named 'apollo'",
        ),
        (
            _completed(0, "a log line\n"),
            "slim-check core: the installed package check printed no result: a log line",
        ),
        (
            _completed(
                0,
                json.dumps(
                    {
                        "type": "loaded",
                        "agent": str(ROOT / "apollo/agent/agent.py"),
                        "manifest": "/x",
                        "names": 3,
                    }
                ),
            ),
            f"slim-check core: the agent loaded from the checkout "
            f"({ROOT / 'apollo/agent/agent.py'}), not the installed package",
        ),
        (
            _completed(
                0,
                json.dumps(
                    {
                        "type": "loaded",
                        "agent": "/site/a.py",
                        "manifest": "/site/m.toml",
                        "names": 0,
                    }
                ),
            ),
            "slim-check core: the installed package's manifest lists no integration",
        ),
        (
            _completed(
                0,
                json.dumps(
                    {
                        "type": "loaded",
                        "agent": "/site/a.py",
                        "manifest": "/site/m.toml",
                        "names": 3,
                    }
                ),
            ),
            None,
        ),
    ],
)
def test_installed_package_check(monkeypatch, result, failure):
    calls = []

    def run(args, **kwargs):
        calls.append(kwargs)
        return result

    monkeypatch.setattr(slim_check.subprocess, "run", run)
    assert slim_check.check_installed_package() == ([failure] if failure else [])
    # Run from outside the checkout, without PYTHONPATH.
    assert ROOT not in Path(calls[0]["cwd"]).resolve().parents
    assert "PYTHONPATH" not in calls[0]["env"]


def test_entry_point_importing_a_driver_names_the_integration(tmp_path, monkeypatch):
    _write(tmp_path / "slim_fake_entry.py", "import slim_fake_ns.beta_driver\n")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    failures = slim_check.check_entry_point("slim_fake_entry", FAKES, sys.executable)
    assert failures == [
        "slim-check core: entry point slim_fake_entry imports slim_fake_ns (integration beta) "
        "at start-up; import it inside the client that uses it"
    ]


def test_entry_point_failing_otherwise_is_one_line(tmp_path, monkeypatch):
    _write(tmp_path / "slim_fake_broken.py", "raise RuntimeError('boom')\n")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    failures = slim_check.check_entry_point("slim_fake_broken", FAKES, sys.executable)
    assert failures == [
        "slim-check core: entry point slim_fake_broken does not import: RuntimeError: boom"
    ]


def test_entry_point_that_imports(tmp_path, monkeypatch):
    _write(tmp_path / "slim_fake_fine.py", "import json\n")
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))
    assert slim_check.check_entry_point("slim_fake_fine", FAKES, sys.executable) == []


def test_extra_reports_the_module_its_extra_does_not_install(tmp_path, monkeypatch):
    _write(tmp_path / "slim_fake_alpha_driver.py", "import slim_fake_missing_dep\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    failures = slim_check.check_extra(FAKES[0], FAKES, {"alpha": []})
    assert failures == [
        "slim-check alpha: slim_fake_alpha_driver needs module slim_fake_missing_dep, which "
        "mcd-agent[alpha] does not install (add its package to requirements/alpha.in)"
    ]


def test_extra_names_an_agent_module_the_package_does_not_ship(monkeypatch):
    def missing(name):
        raise ModuleNotFoundError(
            f"No module named {name!r}", name="apollo.slim_fake_pkg"
        )

    monkeypatch.setattr(slim_check.importlib, "import_module", missing)
    failures = slim_check.check_extra(
        FAKES[2], FAKES, {"gamma": ["apollo.slim_fake_pkg.client"]}
    )
    assert failures == [
        "slim-check gamma: apollo.slim_fake_pkg.client needs module apollo.slim_fake_pkg, "
        "which the installed mcd-agent package does not ship (a directory without "
        "__init__.py is not a package to setup.py's find_packages)"
    ]


def test_extra_names_another_integrations_driver(tmp_path, monkeypatch):
    _write(tmp_path / "slim_fake_client.py", "import slim_fake_alpha_driver\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    gamma = FAKES[2]
    failures = slim_check.check_extra(gamma, FAKES, {"gamma": ["slim_fake_client"]})
    assert failures == [
        "slim-check gamma: slim_fake_client needs module slim_fake_alpha_driver, which "
        "mcd-agent[gamma] does not install (the driver of integration alpha; import it "
        "lazily or add it to requirements/gamma.in)"
    ]


def test_extra_passes(tmp_path, monkeypatch, capsys):
    _write(tmp_path / "slim_fake_ns" / "beta_driver.py", "")
    _write(tmp_path / "slim_fake_beta_client.py", "import slim_fake_ns.beta_driver\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    clients = {"beta": ["slim_fake_beta_client"], "beta-two": ["slim_fake_beta_client"]}
    assert slim_check.check_extra(FAKES[1], FAKES, clients) == []
    assert "slim-check beta: ok (2 modules import with mcd-agent[beta])" in (
        capsys.readouterr().out
    )


def test_extra_missing_a_system_library_names_it(tmp_path, monkeypatch):
    _write(
        tmp_path / "slim_fake_alpha_driver.py",
        "raise ImportError('libfake.so.2: cannot open shared object file: No such file')\n",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    failures = slim_check.check_extra(FAKES[0], FAKES, {"alpha": []})
    assert failures == [
        "slim-check alpha: slim_fake_alpha_driver needs system library libfake.so.2, which is "
        "not installed on this host (the images install it; slim-extras installs the system "
        "libraries drivers load at import)"
    ]


def test_extra_with_a_connection_type_the_factory_lacks():
    failures = slim_check.check_extra(FAKES[0], FAKES, {})
    assert failures == [
        "slim-check alpha: connection type alpha is not in the proxy client factory"
    ]


FAKE_CLIENTS = {
    "alpha": ["apollo.integrations.db.alpha_client", "apollo.integrations.http.client"],
    "beta": ["apollo.integrations.beta.client"],
    "beta-two": ["apollo.integrations.beta.client"],
    "gamma": ["apollo.integrations.gamma.client"],
    "http": ["apollo.integrations.http.client"],
}
FAKE_OWN = slim_check.ownership(FAKES, FAKE_CLIENTS, ("http",))


def test_test_files_are_those_tied_to_only_this_integration(tmp_path):
    _write(
        tmp_path / "test_alpha_thing.py",
        "from apollo.integrations.db.alpha_client import AlphaClient\n",
    )
    _write(
        tmp_path / "test_from.py", "from apollo.integrations.db import alpha_client\n"
    )
    _write(
        tmp_path / "test_mixed.py",
        "import apollo.integrations.db.alpha_client\nimport apollo.integrations.beta.client\n",
    )
    _write(tmp_path / "sub" / "test_two.py", "import apollo.integrations.beta.client\n")
    _write(tmp_path / "test_core.py", "from apollo.agent import agent\n")
    _write(tmp_path / "test_patch.py", "X = 'slim_fake_alpha_driver.connect'\n")
    _write(
        tmp_path / "test_target.py",
        'TARGET = "apollo.integrations.gamma.client.Thing"\n',
    )
    # Named after beta-two, importing nothing of it: its dedicated file all the same.
    _write(tmp_path / "test_beta_two_ctp.py", "from apollo.agent import agent\n")
    # Core's http client is no integration's, though alpha's factory method imports it.
    _write(tmp_path / "test_http.py", "import apollo.integrations.http.client\n")
    # An unused driver import of another integration ties a file to it too.
    _write(
        tmp_path / "test_gamma_client.py",
        "import slim_fake_alpha_driver  # noqa\nimport apollo.integrations.gamma.client\n",
    )
    # A driver import plus an agent module named after another integration: tied to both.
    _write(
        tmp_path / "test_transforms.py",
        "import slim_fake_alpha_driver\n"
        "from apollo.integrations.ctp.transforms.resolve_beta_two_auth import f\n",
    )
    # Core code whose name holds a connection type's name ties a file to nothing.
    _write(
        tmp_path / "test_storage.py",
        "import slim_fake_alpha_driver\nimport apollo.integrations.s3.beta_reader_writer\n",
    )
    _write(tmp_path / "helper.py", "import apollo.integrations.db.alpha_client\n")

    def names(integration):
        files = slim_check.test_files(integration, FAKE_OWN, tmp_path)
        return [p.relative_to(tmp_path).as_posix() for p in files]

    assert names(FAKES[0]) == ["test_alpha_thing.py", "test_from.py", "test_storage.py"]
    assert names(FAKES[1]) == ["sub/test_two.py", "test_beta_two_ctp.py"]
    assert names(FAKES[2]) == ["test_target.py"]


@pytest.mark.parametrize(
    "stem, owner",
    [
        ("test_alpha", "alpha"),
        ("test_alpha_client", "alpha"),
        ("test_beta_two_proxy_client", "beta"),
        ("test_gam", None),  # not a whole name
        ("test_bet", None),
        ("test_core", None),
    ],
)
def test_dedicated_owner(stem, owner):
    assert slim_check.dedicated_owner(Path(f"{stem}.py"), FAKE_OWN) == owner


# -- the real repository --------------------------------------------------------------------

REAL = slim_check.load_manifest()
REAL_OWN = slim_check.ownership(
    REAL, slim_check.client_modules(), slim_check.core_connection_types()
)


@pytest.mark.parametrize("integration", REAL, ids=lambda i: i.name)
def test_every_integration_selects_its_dedicated_test_files(integration):
    selected = slim_check.test_files(integration, REAL_OWN)
    dedicated = slim_check.dedicated_files(integration, REAL_OWN)
    missing = [p.name for p in dedicated if p not in selected]
    assert not missing, (
        f"{integration.name}: test files named after it are not selected, because they also "
        f"reference another integration: {missing}"
    )
    if integration.name not in slim_check.NO_UNIT_TESTS:
        assert selected, (
            f"{integration.name} selects no unit test; name one after it or list it in "
            "NO_UNIT_TESTS with why"
        )


def test_no_unit_tests_entries_are_still_needed():
    by_name = {i.name: i for i in REAL}
    for name, why in slim_check.NO_UNIT_TESTS.items():
        assert name in by_name, f"NO_UNIT_TESTS lists {name}, not in the manifest"
        assert why.strip(), f"NO_UNIT_TESTS[{name!r}] says no why"
        assert not slim_check.test_files(
            by_name[name], REAL_OWN
        ), f"{name} selects unit tests now; drop it from NO_UNIT_TESTS"


def test_static_client_modules_match_the_factory():
    try:
        from apollo.agent import proxy_client_factory
    except (
        ImportError
    ) as exc:  # pragma: no cover - only without the agent's dependencies
        pytest.skip(f"the agent does not import here: {exc}")
    static = slim_check.client_modules()
    assert set(static) == set(proxy_client_factory._CLIENT_FACTORY_MAPPING)
    for connection_type, modules in static.items():
        assert (
            modules
        ), f"{connection_type}: no apollo.integrations import in its factory method"


@pytest.mark.parametrize(
    "changed, expected",
    [
        (["apollo/integrations/snowflake/snowflake_proxy_client.py"], {"snowflake"}),
        (["apollo/integrations/db/oracle_client_config.py"], {"oracle"}),
        (["tests/test_snowflake_client.py"], {"snowflake"}),
        (["tests/ctp/test_fivetran_ctp.py"], {"fivetran"}),
        (["tests/test_http_client.py", "apollo/interfaces/generic/main.py"], set()),
        (["docs/x.md", "apollo/integrations/db/CLAUDE.md", "tests/README.md"], set()),
        (["apollo/agent/agent.py"], None),
        (["apollo/common/agent/redact.py"], None),
        (["tests/test_deleted_file.py"], set()),
        (
            [
                "apollo/integrations/snowflake/snowflake_proxy_client.py",
                "tests/test_snowflake_client.py",
                "apollo/integrations/db/oracle_client_config.py",
            ],
            {"snowflake", "oracle"},
        ),
        (["apollo/integrations/db/base_db_proxy_client.py"], None),
        (["apollo/agent/proxy_client_factory.py"], None),
        # Core storage: no integration's client lives in these packages.
        (["apollo/integrations/s3/s3_reader_writer.py"], None),
        (["apollo/integrations/s3/s3_base_reader_writer.py"], None),
        (["apollo/integrations/s3_compatible/s3_compatible_reader_writer.py"], None),
        # Imported by agent code outside apollo/integrations/ (apollo/agent, apollo/credentials).
        (["apollo/integrations/aws/asm_proxy_client.py"], None),
        (["apollo/integrations/aws/kms_proxy_client.py"], None),
        (["apollo/integrations/db/clickhouse_proxy_client.py"], None),
        (["apollo/integrations/db/salesforce_data_cloud_proxy_client.py"], None),
        # The CTP registry loads every default.
        (["apollo/integrations/ctp/defaults/bigquery.py"], None),
        # Shared helpers another package (or a client agent code imports) uses.
        (["apollo/integrations/aws/aws_utils.py"], None),
        (["apollo/integrations/aws/base_aws_proxy_client.py"], None),
        (["apollo/integrations/db/sql_server_kerberos_env.py"], None),
        (["apollo/integrations/powerbi/msal_auth.py"], None),
        # Still narrowed: a client nothing outside the integrations imports.
        (["apollo/integrations/aws/glue_proxy_client.py"], {"aws-services"}),
        (["tests/conftest.py"], None),
        (["apollo/integrations/ctp/registry.py"], None),
    ],
)
def test_affected(changed, expected):
    assert slim_check.affected(changed, REAL_OWN) == expected


def test_cli_fails_an_integration_without_tests(monkeypatch, capsys):
    monkeypatch.setattr(slim_check, "test_files", lambda *a, **k: [])
    assert slim_check.main(["tests", "snowflake"]) == 1
    assert capsys.readouterr().out.startswith(
        "slim-check snowflake: no unit test file is tied to this integration alone"
    )
    monkeypatch.setitem(slim_check.NO_UNIT_TESTS, "snowflake", "because")
    assert slim_check.main(["tests", "snowflake"]) == 0
    assert capsys.readouterr().out == ""


def test_cli_names_only_and_empty_share(capsys):
    assert slim_check.main(["names", "--only", "postgres,snowflake"]) == 0
    order = [i.name for i in REAL if i.name in ("postgres", "snowflake")]
    assert capsys.readouterr().out.split() == order
    assert slim_check.main(["names", "--only", "snowflake", "--shard", "1/2"]) == 1
    assert slim_check.main(["names", "--only", "nope"]) == 2


def test_cli_fails_on_an_empty_manifest(tmp_path, monkeypatch, capsys):
    empty = _write(tmp_path / "empty.toml", "[core]\nconnection_types = []\n")
    monkeypatch.setattr(slim_check, "MANIFEST", empty)
    assert slim_check.main(["names"]) == 1
    assert "lists no integration" in capsys.readouterr().err


# -- run.sh ---------------------------------------------------------------------------------

RUN_SH = ROOT / "scripts" / "slim_checks" / "run.sh"


def _bash(script: str, **env: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["bash", "-c", f'source "{RUN_SH}"\n{script}'],
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHON": sys.executable, **env},
    )


def test_run_sh_records_failure_lines_but_not_the_ok_summary():
    proc = _bash(
        """
        fake() { printf '%s\n' "$@"; return "$STATUS"; }
        STATUS=1 check fake x 'slim-check a: a.client needs module b: ok, not ok' 'other'
        STATUS=0 check fake x 'slim-check a: ok (2 modules import with mcd-agent[a])'
        STATUS=3 check fake x 'no slim line'
        STATUS=0 check fake x 'slim-check core: driver module m (integration a) is installed'
        printf 'F:%s\n' "${FAILURES[@]}"
        """
    )
    failures = [l[2:] for l in proc.stdout.splitlines() if l.startswith("F:")]
    assert failures == [
        "slim-check a: a.client needs module b: ok, not ok",
        "slim-check: x no slim line exited 3 (see above)",
        "slim-check core: driver module m (integration a) is installed",
    ]


def test_run_sh_fails_when_there_is_nothing_to_check(tmp_path):
    empty = _write(tmp_path / "empty.toml", "[core]\nconnection_types = []\n")
    proc = _bash(
        'main extras --shard 0/4; echo "status=$?"', SLIM_CHECK_MANIFEST=str(empty)
    )
    assert "slim-check: no integration to check" in proc.stdout
    assert proc.stdout.rstrip().endswith("status=1")


def test_run_sh_fails_a_node_with_no_share():
    proc = _bash('main extras --only snowflake --shard 1/2; echo "status=$?"')
    assert "no integration for this node" in proc.stderr
    assert proc.stdout.rstrip().endswith("status=1")


@pytest.mark.parametrize("nodes", [1, 2, 4])
def test_run_sh_shards_cover_every_integration_once(nodes):
    names: list[str] = []
    for node in range(nodes):
        proc = _bash(f"extra_names --shard {node}/{nodes}")
        assert proc.returncode == 0, proc.stderr
        names += proc.stdout.split()
    assert sorted(names) == sorted(i.name for i in REAL)
    assert len(names) == len(REAL) == len(set(names))


def test_cli_rejects_an_unknown_integration(capsys):
    assert slim_check.main(["extra", "not-an-integration"]) == 2
    assert "unknown integration 'not-an-integration'" in capsys.readouterr().err


def test_cli_prints_a_shard(capsys):
    assert slim_check.main(["names", "--shard", "0/1"]) == 0
    printed = capsys.readouterr().out.split()
    assert printed == [i.name for i in slim_check.load_manifest()]


def test_run_sh_extra_records_the_check_failures_of_its_venv(tmp_path):
    # Stand-ins for pip and the venv's python: `extra` fails with one line, `tests` lists none.
    fake_python = (
        "#!/bin/sh\n"
        'case "$2" in\n'
        "  extra) echo 'slim-check alpha: alpha.client needs module x'; exit 1 ;;\n"
        "  tests) exit 0 ;;\n"
        "esac\n"
    )
    proc = _bash(
        f"""
        build_wheel() {{ WHEEL=fake.whl; }}
        new_venv() {{
          mkdir -p "$VENVS/$1/bin"
          printf '#!/bin/sh\\nexit 0\\n' > "$VENVS/$1/bin/pip"
          cat > "$VENVS/$1/bin/python" <<'PY'
{fake_python}PY
          chmod +x "$VENVS/$1/bin/pip" "$VENVS/$1/bin/python"
        }}
        run_extra alpha
        printf 'F:%s\\n' "${{FAILURES[@]}}"
        """,
        SLIM_VENVS=str(tmp_path),
    )
    failures = [l[2:] for l in proc.stdout.splitlines() if l.startswith("F:")]
    assert failures == ["slim-check alpha: alpha.client needs module x"], proc.stdout


@pytest.mark.parametrize("with_git", [True, False])
def test_run_sh_builds_the_wheel_from_a_clean_copy(tmp_path, with_git):
    # A stale build/ or egg-info in the checkout must not reach the wheel (setuptools reuses
    # build/lib, which would hide a package that lost its __init__.py).
    root = tmp_path / "checkout"
    _write(root / "setup.py", "")
    _write(root / "apollo" / "x.py", "")
    _write(root / "build" / "lib" / "apollo" / "stale.py", "")
    _write(root / "mcd_agent.egg-info" / "SOURCES.txt", "")
    _write(root / ".gitignore", "build/\n*.egg-info/\n")
    if with_git:
        subprocess.run(["git", "init", "-q", str(root)], check=True)
        subprocess.run(
            ["git", "-C", str(root), "add", "setup.py", ".gitignore"], check=True
        )
    fake = _write(
        tmp_path / "fake-python",
        "#!/bin/sh\n"
        'pwd > "$SLIM_VENVS/cwd"\n'
        'find . -mindepth 1 | sort > "$SLIM_VENVS/listing"\n'
        'touch "$SLIM_VENVS/wheel/mcd_agent-0.0.0-py3-none-any.whl"\n',
    )
    fake.chmod(0o755)
    venvs = tmp_path / "venvs"
    venvs.mkdir()
    proc = _bash(f'ROOT="{root}"; build_wheel', SLIM_VENVS=str(venvs), PYTHON=str(fake))
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert Path((venvs / "cwd").read_text().strip()).resolve() != root.resolve()
    listing = (venvs / "listing").read_text().split()
    assert "./setup.py" in listing and "./apollo/x.py" in listing  # untracked files too
    assert not [f for f in listing if f.startswith(("./build", "./mcd_agent.egg-info"))]


def test_agent_imports_resolve_relative_imports_and_skip_the_factory(tmp_path):
    _write(tmp_path / "apollo" / "__init__.py", "")  # directly under apollo/: skipped
    _write(
        tmp_path / "apollo" / "credentials" / "loader.py",
        "from ..integrations.aws import kms_proxy_client\n"
        "from apollo.integrations.db.mysql_proxy_client import MySqlProxyClient\n"
        "import json\n",
    )
    _write(
        tmp_path / "apollo" / "agent" / "proxy_client_factory.py",
        "def f():\n    from apollo.integrations.snowflake import snowflake_proxy_client\n",
    )
    _write(
        tmp_path / "apollo" / "integrations" / "x.py", "import apollo.integrations.y\n"
    )
    found = slim_check._agent_imports(tmp_path)
    assert "apollo.integrations.aws.kms_proxy_client" in found
    assert "apollo.integrations.db.mysql_proxy_client" in found
    assert not [m for m in found if "snowflake" in m or m == "apollo.integrations.y"]


def test_run_sh_copy_skips_deleted_files_and_the_venvs(tmp_path):
    root = tmp_path / "checkout"
    _write(root / "setup.py", "")
    _write(root / "zz_last.py", "")
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    subprocess.run(
        ["git", "-C", str(root), "add", "setup.py", "zz_last.py"], check=True
    )
    (root / "zz_last.py").unlink()  # tracked, deleted, and last in the listing
    venvs = root / "slim-venvs"
    _write(venvs / "old" / "junk.py", "")
    proc = _bash(
        f'ROOT="{root}"; copy_source "{tmp_path / "src"}"', SLIM_VENVS=str(venvs)
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    copied = sorted(
        p.relative_to(tmp_path / "src").as_posix()
        for p in (tmp_path / "src").rglob("*")
    )
    assert copied == ["setup.py"]


def _helper_tree(root):
    gamma = root / "apollo" / "integrations" / "gamma"
    _write(gamma / "__init__.py", "DEFAULT = 1\n")
    _write(gamma / "client.py", "from . import util\n")
    _write(gamma / "util.py", "from .retry import retry\n")
    _write(gamma / "retry.py", "def retry(): ...\n")
    _write(gamma / "private.py", "")
    _write(
        root / "apollo" / "integrations" / "beta" / "client.py",
        "from apollo.integrations.gamma.util import x\n",
    )


@pytest.mark.parametrize(
    "path, expected",
    [
        ("apollo/integrations/gamma/client.py", {"gamma"}),
        ("apollo/integrations/gamma/private.py", {"gamma"}),
        # Imported by another package's client.
        ("apollo/integrations/gamma/util.py", None),
        # Reaches another package only through util.py.
        ("apollo/integrations/gamma/retry.py", None),
        # The package itself, imported (and run) by `from apollo.integrations.gamma.util ...`.
        ("apollo/integrations/gamma/__init__.py", None),
    ],
)
def test_affected_shared_helpers(tmp_path, path, expected):
    _helper_tree(tmp_path)
    assert slim_check.affected([path], FAKE_OWN, tmp_path) == expected


# --- clouds ----------------------------------------------------------------------------------

FAKE_CLOUDS = {
    "aws": (),
    "gcp": ("slim_fake_gcp_sdk",),
    "azure": ("slim_fake_azure_sdk",),
}


@pytest.fixture(autouse=True)
def _forget_fake_cloud_sdks(monkeypatch):
    """Each test sees only the fake cloud SDKs it writes: none stays imported across tests."""
    for module in ("slim_fake_gcp_sdk", "slim_fake_azure_sdk"):
        monkeypatch.delitem(sys.modules, module, raising=False)
    yield
    for module in ("slim_fake_gcp_sdk", "slim_fake_azure_sdk"):
        sys.modules.pop(module, None)


def test_cloud_agent_modules_cover_the_manifest_clouds():
    clouds = slim_check.load_clouds()
    assert set(slim_check.CLOUD_AGENT_MODULES) == set(clouds)
    for modules in slim_check.CLOUD_AGENT_MODULES.values():
        for module in modules:
            path = ROOT / (module.replace(".", "/") + ".py")
            assert path.is_file(), module


def test_cloud_passes_with_its_sdk_and_without_the_others(
    tmp_path, monkeypatch, capsys
):
    (tmp_path / "slim_fake_gcp_sdk.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(slim_check, "CLOUD_AGENT_MODULES", {})
    assert slim_check.check_cloud("gcp", FAKE_CLOUDS) == []
    assert "slim-check cloud-gcp: ok (1 modules import" in capsys.readouterr().out


def test_cloud_reports_its_missing_sdk(monkeypatch):
    monkeypatch.setattr(slim_check, "CLOUD_AGENT_MODULES", {})
    failures = slim_check.check_cloud("gcp", FAKE_CLOUDS)
    assert len(failures) == 1
    assert failures[0].startswith(
        "slim-check cloud-gcp: slim_fake_gcp_sdk does not import"
    )
    assert "requirements/cloud-gcp.in" in failures[0]


def test_cloud_reports_another_clouds_sdk(tmp_path, monkeypatch):
    (tmp_path / "slim_fake_azure_sdk.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(slim_check, "CLOUD_AGENT_MODULES", {})
    failures = slim_check.check_cloud("aws", FAKE_CLOUDS)
    assert failures == [
        "slim-check cloud-aws: slim_fake_azure_sdk (cloud azure) is installed by mcd-agent "
        "(core): an image for aws would ship another cloud's SDK; its package belongs in "
        "requirements/cloud-azure.in only"
    ]


def test_clouds_command_lists_the_manifest_clouds():
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "clouds"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.split() == list(slim_check.load_clouds())


def test_unknown_cloud_exits_2():
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "cloud", "mars"], capture_output=True, text=True
    )
    assert result.returncode == 2
    assert "unknown cloud 'mars'" in result.stderr
