"""scripts/slim_checks/slim_check.py: the slim install checks (docs/slim-builds-ci.md).

Run by the slim-core CI job in a core-only venv (no driver installed), with --noconftest.
"""

import importlib.util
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
    assert slim_check.check_core(FAKES) == []
    assert "slim-check core: ok" in capsys.readouterr().out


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


def test_test_files_are_those_referencing_only_this_integration(tmp_path):
    clients = {
        "alpha": ["apollo.integrations.db.alpha_client"],
        "beta": ["apollo.integrations.beta.client"],
        "beta-two": ["apollo.integrations.beta.client"],
        "gamma": ["apollo.integrations.gamma.client"],
    }
    _write(
        tmp_path / "test_alpha.py",
        "from apollo.integrations.db.alpha_client import AlphaClient\n",
    )
    _write(
        tmp_path / "test_alpha_from.py",
        "from apollo.integrations.db import alpha_client\n",
    )
    _write(
        tmp_path / "test_mixed.py",
        "import apollo.integrations.db.alpha_client\nimport apollo.integrations.beta.client\n",
    )
    _write(
        tmp_path / "sub" / "test_beta.py", "import apollo.integrations.beta.client\n"
    )
    _write(tmp_path / "test_core.py", "from apollo.agent import agent\n")
    _write(
        tmp_path / "test_alpha_patch.py",
        "from unittest.mock import patch\n@patch('slim_fake_alpha_driver.connect')\ndef f(): ...\n",
    )
    _write(
        tmp_path / "test_gamma_patch.py",
        'TARGET = "apollo.integrations.gamma.client.Thing"\n',
    )
    _write(tmp_path / "helper.py", "import apollo.integrations.db.alpha_client\n")

    def names(integration):
        files = slim_check.test_files(integration, FAKES, clients, tmp_path)
        return [p.relative_to(tmp_path).as_posix() for p in files]

    assert names(FAKES[0]) == [
        "test_alpha.py",
        "test_alpha_from.py",
        "test_alpha_patch.py",
    ]
    assert names(FAKES[1]) == ["sub/test_beta.py"]
    assert names(FAKES[2]) == ["test_gamma_patch.py"]


def test_cli_rejects_an_unknown_integration(capsys):
    assert slim_check.main(["extra", "not-an-integration"]) == 2
    assert "unknown integration 'not-an-integration'" in capsys.readouterr().err


def test_cli_prints_a_shard(capsys):
    assert slim_check.main(["names", "--shard", "0/1"]) == 0
    printed = capsys.readouterr().out.split()
    assert printed == [i.name for i in slim_check.load_manifest()]
