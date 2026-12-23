"""Tests for scripts/golden_agent/upgrade_failure.py (pure text classification, no network)."""

import importlib.util
import io
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "golden_agent" / "upgrade_failure.py"
if not (ROOT / "scripts" / "golden_agent").is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip("scripts/golden_agent is not in this checkout", allow_module_level=True)

spec = importlib.util.spec_from_file_location("golden_agent_upgrade_failure", SCRIPT)
upgrade_failure = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = upgrade_failure
spec.loader.exec_module(upgrade_failure)

IMAGE = "montecarlodata/pre-release-agent:1.14.8rc4014-cloudrun"

# `montecarlo agents upgrade` output as CircleCI captured it on dev (pipelines 4011, 4014, 4020).
IMPORT_FAILED = f"""Upgrading agent with image 'docker.io/{IMAGE}'
GraphQL request timed out
GraphQL request failed with 1 errors
Error - Update failed: 400 Container import failed. 3: Container import failed.
Aborted!
"""
NOT_FOUND = f"""Upgrading agent with image 'docker.io/{IMAGE}'
GraphQL request failed with 1 errors
Error - Update failed: 404 Image 'mirror.gcr.io/{IMAGE}' not found. 5: Image 'mirror.gcr.io/{IMAGE}' not found.
Aborted!
"""
REVISION_NOT_READY = (
    "Error - Update failed: 404 Revision 'mcd-dev-golden-agent-00621-xtb' is not ready and"
    f" cannot serve traffic. Image 'mirror.gcr.io/{IMAGE}' not found.\nAborted!\n"
)
RATE_LIMITED = "Error - Update failed: 429 Too many requests.\nAborted!\n"


def test_container_import_failed_is_its_own_decision():
    assert upgrade_failure.classify(IMPORT_FAILED) == upgrade_failure.IMPORT_FAILED


@pytest.mark.parametrize(
    "output",
    [
        NOT_FOUND,
        REVISION_NOT_READY,
        RATE_LIMITED,
        # Any 404/429 is retried on the HTTP code alone, whatever the wording.
        "Error - Update failed: 404 Container import failed.\n",
        "Error - Update failed: 429 Container import failed.\n",
    ],
)
def test_image_not_resolvable_yet_is_retried(output):
    assert upgrade_failure.classify(output) == upgrade_failure.RETRY


@pytest.mark.parametrize(
    "output",
    [
        "",
        "montecarlo agents upgrade did not finish within 300s\n",
        "Error - Update failed: downgrade blocked\n",
        "Error - Update failed: 400 Invalid image reference.\n",
        "Error - Update failed: 500 Internal error.\n",
        "Error - Update failed: 4040 something\n",  # the code is a whole word
        "Error - Agent not found\n",
    ],
)
def test_anything_else_fails(output):
    assert upgrade_failure.classify(output) == upgrade_failure.FAIL


def test_import_failure_wins_over_a_retryable_line():
    assert (
        upgrade_failure.classify(NOT_FOUND + IMPORT_FAILED)
        == upgrade_failure.IMPORT_FAILED
    )


def _run(monkeypatch, capsys, output: bytes) -> tuple[list[str], list[str]]:
    """Run main with `output` on stdin; returns its stdout and stderr lines."""
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(output), "ascii"))
    assert upgrade_failure.main([]) == 0
    captured = capsys.readouterr()
    return captured.out.splitlines(), captured.err.splitlines()


def test_main_explains_import_failure(monkeypatch, capsys):
    out, err = _run(monkeypatch, capsys, IMPORT_FAILED.encode())
    # stdout carries the decision alone: the job reads it and doesn't copy it to the log.
    assert out == [upgrade_failure.IMPORT_FAILED]
    # stderr, which the job log shows: the whole message, exactly as written in the script.
    assert err == upgrade_failure.EXPLANATION.splitlines()
    assert err[0].startswith("golden-agent-import-failed: ")
    assert sum("golden-agent-import-failed" in line for line in err) == 1
    # What the reader must know: a rerun is useless, a new pipeline is the way out.
    text = "\n".join(err)
    assert "Rerunning this job cannot help" in text
    assert "A new pipeline is needed" in text


@pytest.mark.parametrize(
    "output, decision",
    [
        (NOT_FOUND, "retry"),
        (RATE_LIMITED, "retry"),
        ("Error - Update failed: downgrade blocked\n", "fail"),
        ("", "fail"),
    ],
)
def test_main_other_decisions_print_nothing_else(monkeypatch, capsys, output, decision):
    assert _run(monkeypatch, capsys, output.encode()) == ([decision], [])


def test_main_survives_undecodable_output(monkeypatch, capsys):
    # A byte that is no valid UTF-8 (or ASCII, the stdin encoding here) must not cost the retry.
    raw = b"\xff\xfe caf\xc3\xa9\n" + NOT_FOUND.encode()
    assert _run(monkeypatch, capsys, raw) == (["retry"], [])


def _update_agent_step() -> str:
    """The `Update agent` step of the golden job in continue_config.yml, as text."""
    text = (ROOT / ".circleci" / "continue_config.yml").read_text()
    start = text.index("name: Update agent\n")
    return text[start : text.index("name: Run Agent Health - Validate version", start)]


def test_update_agent_step_fails_at_once_on_import_failure():
    step = _update_agent_step()
    assert "scripts/golden_agent/upgrade_failure.py" in step
    # The 400 used to exit 0 and surface 5 minutes later as "Failed to find expected version".
    assert "leaving it to the version health check" not in step
    assert 'if [ "$decision" != "retry" ]' in step
    # Only the decision is captured; the explanation reaches the log through stderr.
    assert "upgrade_failure.py) || decision=fail" in step
