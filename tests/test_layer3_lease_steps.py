"""The Layer 3 lease steps of .circleci/continue_config.yml, run the way CircleCI runs them.

CircleCI runs a step as `/bin/bash -eo pipefail -c '<the whole command>'`, so the command
line of a step's shell contains every word of its script. These tests start the real step
commands with real processes, with a stand-in for scripts/layer3/agent_lease.py.
"""

import os
import re
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CONTINUE = ROOT / ".circleci" / "continue_config.yml"
if not CONTINUE.is_file() or os.name != "posix":
    # The `tests` Docker stages copy tests/ but not .circleci/; run-linter runs these.
    pytest.skip("needs .circleci/ and a POSIX shell", allow_module_level=True)

HOLD = "Hold the lease (background)"
RELEASE = "Release the test agent lease"

# Stand-in for agent_lease.py: `hold` records its PID and sleeps (or exits with
# $STUB_HOLD_EXIT), `release` records that it was called.
STUB = """\
import os, sys, time
from pathlib import Path

out = Path(os.environ["STUB_DIR"])
if sys.argv[1] == "hold":
    (out / "hold.tmp").write_text(str(os.getpid()))
    (out / "hold.tmp").rename(out / "hold.started")
    if os.environ.get("STUB_HOLD_EXIT"):
        sys.exit(int(os.environ["STUB_HOLD_EXIT"]))
    time.sleep(120)
elif sys.argv[1] == "release":
    (out / "release.called").write_text(" ".join(sys.argv[1:]))
"""


def _job(config, name):
    start = config.index(f"\n  {name}:\n")
    end = re.search(r"\n  \S[^\n]*:\n", config[start + 1 :])
    return config[start : start + 1 + (end.start() if end else len(config))]


def _command(name):
    """The `command: |` script of the layer3-run step with this name, as CircleCI gets it."""
    lines = _job(CONTINUE.read_text(), "layer3-run").split("\n")
    at = next(i for i, line in enumerate(lines) if line.strip() == f"name: {name}")
    at = next(i for i in range(at, len(lines)) if lines[i].strip() == "command: |")
    indent = len(lines[at]) - len(lines[at].lstrip())
    block = []
    for line in lines[at + 1 :]:
        if line.strip() and len(line) - len(line.lstrip()) <= indent:
            break
        block.append(line)
    command = textwrap.dedent("\n".join(block)).strip("\n") + "\n"
    assert "<<" not in command, "the step now has CircleCI parameters: expand them here"
    return command


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _wait_until(condition, what, timeout=10.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.02)


class Job:
    """A checkout with the stand-in script, and the steps' environment."""

    def __init__(self, path):
        self.path = path
        self.l3 = path / ".l3"
        self.l3.mkdir()
        (self.l3 / "lease.json").write_text("{}\n")
        script = path / "scripts" / "layer3" / "agent_lease.py"
        script.parent.mkdir(parents=True)
        script.write_text(STUB)
        self.env = {
            "PATH": os.environ["PATH"],
            "L3_PY": sys.executable,
            "L3_DIR": ".l3",  # relative, as in the job
            "L3_LEASE_TABLE": "table",
            "STUB_DIR": str(path),
        }
        self.started = []

    def step(self, name, **env):
        process = subprocess.Popen(
            ["/bin/bash", "-eo", "pipefail", "-c", _command(name)],
            cwd=self.path,
            env={**self.env, **env},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        self.started.append(process)
        return process

    def start_hold(self, **env):
        """Start the hold step and wait for the stand-in holder; returns (step, holder PID)."""
        step = self.step(HOLD, **env)
        started = self.path / "hold.started"
        _wait_until(started.exists, "the stand-in holder")
        return step, int(started.read_text())

    def run_release(self):
        step = self.step(RELEASE)
        output, _ = step.communicate(timeout=20)
        return step.returncode, output

    @property
    def release_called(self):
        return (self.path / "release.called").exists()

    def cleanup(self):
        for process in self.started:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            process.communicate()


@pytest.fixture
def job(tmp_path):
    job = Job(tmp_path)
    yield job
    job.cleanup()


def test_step_commands_match_the_parsed_yaml():
    yaml = pytest.importorskip("yaml")  # not in the run-linter bare venv
    steps = yaml.safe_load(CONTINUE.read_text())["jobs"]["layer3-run"]["steps"]
    runs = {
        s["run"]["name"]: s["run"]
        for s in steps
        if isinstance(s, dict) and isinstance(s.get("run"), dict)
    }
    assert runs[HOLD]["command"] == _command(HOLD)
    assert runs[HOLD]["background"] is True
    assert runs[RELEASE]["command"] == _command(RELEASE)
    assert runs[RELEASE]["when"] == "always"


def test_release_stops_only_the_holder_and_releases(job):
    hold, holder = job.start_hold()

    code, output = job.run_release()

    assert code == 0, f"release step: {code}\n{output}"
    assert job.release_called, output
    _wait_until(lambda: not _alive(holder), "the holder to stop")
    hold_output, _ = hold.communicate(timeout=10)
    assert hold.returncode == 0, f"hold step: {hold.returncode}\n{hold_output}"


def test_release_without_a_holder_still_releases(job):
    code, output = job.run_release()
    assert code == 0, output
    assert job.release_called, output


def test_release_with_a_holder_that_is_already_gone(job):
    gone = subprocess.Popen([sys.executable, "-c", "pass"])
    gone.wait()
    (job.l3 / "hold.pid").write_text(f"{gone.pid}\n")
    code, output = job.run_release()
    assert code == 0, output
    assert job.release_called, output


def test_release_without_a_lease_file_does_nothing(job):
    (job.l3 / "lease.json").unlink()
    code, output = job.run_release()
    assert code == 0, output
    assert "no lease held" in output and not job.release_called


def test_hold_step_fails_when_the_holder_exits_on_its_own(job):
    hold, _ = job.start_hold(STUB_HOLD_EXIT="4")
    output, _ = hold.communicate(timeout=10)
    assert hold.returncode == 4, output
    assert not (job.l3 / "released").exists()


@pytest.mark.parametrize("job_name", ["layer3-build-push", "layer3-run"])
def test_layer3_jobs_never_match_processes_by_pattern(job_name):
    """`pkill -f <words of the step>` matches the step's own shell (and any other step's)."""
    config = CONTINUE.read_text()
    body = (
        _job(config, job_name)
        + config[config.index("\n  layer3-lease-check:\n") :][:400]
    )
    assert "layer3/agent_lease.py check" in body
    assert not re.search(r"\b(pkill|pgrep|killall)\b", body)
