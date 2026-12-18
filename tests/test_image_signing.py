"""Tests for the image signing scripts and sign jobs, with cosign, docker, aws and the registry faked."""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
import urllib.error
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT_DIR = ROOT / "scripts" / "image_signing"
SCRIPT = SCRIPT_DIR / "sign_image.py"
VERIFY_SCRIPT = SCRIPT_DIR / "verify_image_signatures.py"
if not SCRIPT_DIR.is_dir():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip(
        "scripts/image_signing is not in this checkout", allow_module_level=True
    )


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


sign_image = load("sign_image", SCRIPT)
verify_image = load("verify_image", VERIFY_SCRIPT)

DIGEST = "sha256:" + "ab" * 32
# A P-256 SubjectPublicKeyInfo; its DER sha256 is FINGERPRINT.
PUB = """-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEua1HBp8N7b5D/uAToTi8yPoF2YND
Q7AnypnKq32jJCw70QDUMvIla+nAhYd7RaV+pJrNZGngAMv1o/b0XX63dw==
-----END PUBLIC KEY-----
"""
FINGERPRINT = "4953d67d6e8d8544366df70e8a0927a564c37916ddc32ebc96405243efd4f5ea"
OTHER_PUB = """-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6NH/C8M2ib/k4bXuma2kxf6PVQ40
N7sSQ/ldbkpQuJgA9ZSFsjsYMisgbipaxMT0vM53CqNBmL+XUIjnWAtQNw==
-----END PUBLIC KEY-----
"""
CHILDREN = ["sha256:" + "c1" * 32, "sha256:" + "c2" * 32]
INDEX = json.dumps({"manifests": [{"digest": d} for d in CHILDREN]})


class FakeRun:
    """Records commands and answers each tool from its own list of (code, stdout, stderr).

    The last answer in a list repeats once the earlier ones are used up.
    """

    def __init__(self, responses):
        self.responses = responses
        self.calls = []
        self.kwargs = []

    def __call__(self, cmd, **kwargs):
        self.calls.append(cmd)
        self.kwargs.append(kwargs)
        if cmd[0] == "cosign":
            key = tuple(cmd[:2])
        elif cmd[0] == "docker" and "--raw" in cmd:
            key = ("docker", "--raw")
        else:
            key = cmd[0]
        answers = self.responses[key]
        code, out, err = answers.pop(0) if len(answers) > 1 else answers[0]
        return subprocess.CompletedProcess(cmd, code, out, err)

    def commands(self, prefix):
        return [c for c in self.calls if c[: len(prefix)] == prefix]


def fake(monkeypatch, overrides=None):
    responses = {
        "docker": [(0, f'"{DIGEST}"\n', "")],
        ("docker", "--raw"): [(0, INDEX, "")],
        "aws": [(0, f"{DIGEST}\n", "")],
        ("cosign", "public-key"): [(0, PUB, "")],
        ("cosign", "sign"): [(0, "", "")],
        ("cosign", "verify"): [(0, "[]", "")],
    }
    responses.update(overrides or {})
    runner = FakeRun(responses)
    monkeypatch.setattr(sign_image, "run", runner)
    monkeypatch.setattr(sign_image.time, "sleep", lambda s: None)
    return runner


def main(tmp_path, *args):
    return sign_image.main(
        [*args, "--key", "awskms:///alias/k", "--pub-out", str(tmp_path / "s.pub")]
    )


def test_signs_the_dockerhub_digest_in_the_legacy_format(monkeypatch, tmp_path):
    runner = fake(monkeypatch)
    assert (
        main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure", "--recursive")
        == 0
    )
    assert runner.commands(["docker"])[0][-3:] == [
        "montecarlodata/agent:1.2.3-azure",
        "--format",
        "{{json .Manifest.Digest}}",
    ]
    (sign,) = runner.commands(["cosign", "sign"])
    assert sign[-1] == f"montecarlodata/agent@{DIGEST}"
    assert {
        "--new-bundle-format=false",
        "--use-signing-config=false",
        "--recursive",
    } <= set(sign)
    assert "--tlog-upload=false" not in sign
    verifies = runner.commands(["cosign", "verify"])
    assert verifies[0] == [
        "cosign",
        "verify",
        "--key",
        str(tmp_path / "s.pub"),
        f"montecarlodata/agent@{DIGEST}",
    ]
    assert [v[-1] for v in verifies[1:]] == [
        f"montecarlodata/agent@{c}" for c in CHILDREN
    ]
    assert runner.commands(["docker"])[1][-2:] == [
        f"montecarlodata/agent@{DIGEST}",
        "--raw",
    ]
    assert (tmp_path / "s.pub").read_text() == PUB


def test_without_recursive_only_the_digest_is_verified(monkeypatch, tmp_path):
    runner = fake(monkeypatch)
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 0
    assert len(runner.commands(["cosign", "verify"])) == 1
    assert not [c for c in runner.calls if "--raw" in c]


def test_a_single_manifest_has_no_children_to_verify(monkeypatch, tmp_path):
    runner = fake(monkeypatch, {("docker", "--raw"): [(0, "{}", "")]})
    args = ["--image", "montecarlodata/agent:1.2.3-azure", "--recursive"]
    assert main(tmp_path, *args) == 0
    assert len(runner.commands(["cosign", "verify"])) == 1


def test_an_unsigned_child_fails(monkeypatch, tmp_path, capsys):
    error = (1, "", "Error: no matching signatures: invalid signature")
    verify = [(0, "[]", ""), (0, "[]", ""), error]
    runner = fake(monkeypatch, {("cosign", "verify"): verify})
    args = ["--image", "montecarlodata/agent:1.2.3-azure", "--recursive"]
    assert main(tmp_path, *args) == 1
    assert runner.commands(["cosign", "verify"])[-1][-1].endswith(CHILDREN[1])
    assert CHILDREN[1] in capsys.readouterr().err


@pytest.mark.parametrize(
    "raw",
    [
        (1, "", "ERROR: not found"),
        (0, "not json", ""),
        (0, "[]", ""),
        (0, '{"manifests": [{}]}', ""),
        (0, json.dumps({"manifests": CHILDREN}), ""),
        (0, '{"manifests": {"digest": "x"}}', ""),
        (0, '{"manifests": null}', ""),
        (0, '{"manifests": [{"digest": 1}]}', ""),
    ],
)
def test_an_unreadable_index_fails(monkeypatch, tmp_path, capsys, raw):
    fake(monkeypatch, {("docker", "--raw"): [raw]})
    args = ["--image", "montecarlodata/agent:1.2.3-azure", "--recursive"]
    assert main(tmp_path, *args) == 1
    assert capsys.readouterr().err.startswith("IMAGE SIGNING FAILED:")


def test_ecr_digest_comes_from_describe_images_in_the_image_region(
    monkeypatch, tmp_path
):
    runner = fake(monkeypatch)
    image = "590183797493.dkr.ecr.us-east-1.amazonaws.com/mcd-agent:1.2.3"
    assert main(tmp_path, "--image", image, "--registry", "ecr") == 0
    (aws,) = runner.commands(["aws"])
    assert aws[aws.index("--repository-name") + 1] == "mcd-agent"
    assert "imageTag=1.2.3" in aws
    assert aws[aws.index("--region") + 1] == "us-east-1"
    (sign,) = runner.commands(["cosign", "sign"])
    assert (
        sign[-1] == f"590183797493.dkr.ecr.us-east-1.amazonaws.com/mcd-agent@{DIGEST}"
    )
    assert "--recursive" not in sign
    assert runner.commands(["docker"]) == []
    assert len(runner.commands(["cosign", "verify"])) == 1


def test_no_key_signs_nothing(monkeypatch, capsys):
    runner = fake(monkeypatch)
    monkeypatch.delenv("COSIGN_KMS_KEY", raising=False)
    assert sign_image.main(["--image", "montecarlodata/agent:1.2.3-azure"]) == 0
    assert runner.calls == []
    assert "not signing" in capsys.readouterr().out


def test_missing_key_with_expected_pub_fails_loud(monkeypatch, tmp_path, capsys):
    runner = fake(monkeypatch)
    monkeypatch.delenv("COSIGN_KMS_KEY", raising=False)
    monkeypatch.delenv("COSIGN_SIGNING_DISABLED", raising=False)
    (tmp_path / "cosign.pub").write_text(PUB)
    args = ["--image", "montecarlodata/agent:1.2.3-azure"]
    args += ["--expected-pub", str(tmp_path / "cosign.pub")]
    assert sign_image.main(args) == 1
    assert runner.calls == []
    err = capsys.readouterr().err
    assert err.startswith("IMAGE SIGNING FAILED:")
    assert "COSIGN_KMS_KEY" in err


def test_signing_can_be_disabled_explicitly(monkeypatch, tmp_path, capsys):
    runner = fake(monkeypatch)
    monkeypatch.setenv("COSIGN_SIGNING_DISABLED", "true")
    (tmp_path / "cosign.pub").write_text(PUB)
    args = ["--image", "montecarlodata/agent:1.2.3-azure"]
    args += ["--expected-pub", str(tmp_path / "cosign.pub")]
    assert main(tmp_path, *args) == 0
    assert runner.calls == []
    assert "COSIGN_SIGNING_DISABLED" in capsys.readouterr().out


def test_expected_pub_matches(monkeypatch, tmp_path):
    fake(monkeypatch)
    (tmp_path / "cosign.pub").write_text(PUB)
    args = [
        "--image",
        "montecarlodata/agent:1.2.3-azure",
        "--expected-pub",
        str(tmp_path / "cosign.pub"),
    ]
    assert main(tmp_path, *args) == 0


@pytest.mark.parametrize("content", [OTHER_PUB, None])
def test_wrong_or_missing_expected_pub_fails_before_signing(
    monkeypatch, tmp_path, capsys, content
):
    runner = fake(monkeypatch)
    expected = tmp_path / "cosign.pub"
    if content:
        expected.write_text(content)
    args = [
        "--image",
        "montecarlodata/agent:1.2.3-azure",
        "--expected-pub",
        str(expected),
    ]
    assert main(tmp_path, *args) == 1
    assert runner.commands(["cosign", "sign"]) == []
    err = capsys.readouterr().err
    assert err.startswith("IMAGE SIGNING FAILED:")
    assert ("does not match" if content else "is missing") in err


@pytest.mark.parametrize(
    "docker",
    [(1, "", "ERROR: not found"), (0, '"latest"\n', ""), (0, "", "")],
)
def test_unresolvable_tag_fails_before_signing(monkeypatch, tmp_path, docker):
    runner = fake(monkeypatch, {"docker": [docker]})
    assert main(tmp_path, "--image", "montecarlodata/agent:nope") == 1
    assert runner.commands(["cosign"]) == []


@pytest.mark.parametrize(
    "image",
    ["montecarlodata/agent", f"montecarlodata/agent@{DIGEST}", "localhost:5000/agent"],
)
def test_image_must_be_given_by_tag(monkeypatch, tmp_path, image):
    runner = fake(monkeypatch)
    assert main(tmp_path, "--image", image) == 1
    assert runner.calls == []


def test_sign_failure_fails(monkeypatch, tmp_path):
    runner = fake(monkeypatch, {("cosign", "sign"): [(1, "", "kms: AccessDenied")]})
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 1
    assert runner.commands(["cosign", "verify"]) == []


def test_verify_retries_transient_errors(monkeypatch, tmp_path):
    flaky = [(1, "", "GET https://index.docker.io: 503"), (0, "[]", "")]
    runner = fake(monkeypatch, {("cosign", "verify"): flaky})
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 0
    assert len(runner.commands(["cosign", "verify"])) == 2


def test_verify_gives_up_after_three_attempts(monkeypatch, tmp_path):
    runner = fake(monkeypatch, {("cosign", "verify"): [(1, "", "timeout")]})
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 1
    assert len(runner.commands(["cosign", "verify"])) == 3


def test_a_signature_not_yet_readable_is_retried(monkeypatch, tmp_path):
    lagging = [(1, "", "Error: no signatures found"), (0, "[]", "")]
    runner = fake(monkeypatch, {("cosign", "verify"): lagging})
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 0
    assert len(runner.commands(["cosign", "verify"])) == 2


def test_signature_failures_are_not_retried(monkeypatch, tmp_path):
    runner = fake(
        monkeypatch,
        {
            ("cosign", "verify"): [
                (1, "", "Error: no matching signatures: invalid signature")
            ]
        },
    )
    assert main(tmp_path, "--image", "montecarlodata/agent:1.2.3-azure") == 1
    assert len(runner.commands(["cosign", "verify"])) == 1


def test_no_tlog_skips_rekor_on_sign_and_verify(monkeypatch, tmp_path):
    runner = fake(monkeypatch)
    assert main(tmp_path, "--image", "localhost:5000/t:one", "--no-tlog") == 0
    assert "--tlog-upload=false" in runner.commands(["cosign", "sign"])[0]
    assert "--insecure-ignore-tlog" in runner.commands(["cosign", "verify"])[0]


def test_der_fingerprint_matches_openssl():
    # openssl pkey -pubin -outform DER | sha256sum
    assert sign_image.der_fingerprint(PUB) == FINGERPRINT


CONFIG_PATH = ROOT / ".circleci" / "continue_config.yml"


def config_text():
    if not CONFIG_PATH.is_file():
        pytest.skip(".circleci/ is not in this checkout")
    return CONFIG_PATH.read_text()


def sign_entries():
    """{name: entry text} for every workflow entry (sign, publish and others)."""
    workflow = config_text().split("\nworkflows:\n", 1)[1]
    entries = {}
    for chunk in re.split(r"(?m)^      - ", workflow)[1:]:
        name = re.search(r"(?m)^          name: (\S+)$", chunk)
        if name:
            entries[name.group(1)] = chunk
    return entries


def param(entry, key):
    match = re.search(rf"(?m)^          {key}: (\S+)$", entry)
    return match.group(1) if match else None


def requires(entry):
    block = entry.split("requires:", 1)[1].split("filters:", 1)[0]
    return re.findall(r"(?m)^\s+- (\S+)", block)


def published(env):
    """([(suffix, publish job, Docker Hub repo)], aliases, ECR repo) of one env."""
    entries = sign_entries()
    images, aliases = [], set()
    for name, entry in entries.items():
        if name.startswith(f"build-and-push-{env}-") and param(entry, "tag_suffix"):
            images.append(
                (
                    param(entry, "tag_suffix"),
                    name,
                    param(entry, "docker_hub_repository"),
                )
            )
            if param(entry, "alias_tag_suffix"):
                aliases.add(param(entry, "alias_tag_suffix"))
    base = entries[f"build-and-push-{env}-base-images"]
    for suffix in ("system-base", "oracle-pki"):
        images.append(
            (
                suffix,
                f"build-and-push-{env}-base-images",
                param(base, "docker_hub_repository"),
            )
        )
    lam = entries[f"build-and-push-lambda-{env}"]
    images.append(
        ("lambda", f"build-and-push-lambda-{env}", param(lam, "docker_hub_repository"))
    )
    return images, aliases, param(lam, "aws_ecr_repository")


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_every_published_image_has_a_sign_job(env):
    entries = sign_entries()
    images, _, ecr_repository = published(env)
    assert {s for s, _, _ in images} >= {"system-base", "oracle-pki", "lambda"}
    for suffix, publish_job, repository in images:
        assert repository, publish_job
        entry = entries[f"sign-{env}-{suffix}"]
        assert entry.startswith("sign-image:"), suffix
        assert publish_job in requires(entry), suffix
        assert param(entry, "image").startswith(f"montecarlodata/{repository}:"), suffix
    ecr = entries[f"sign-{env}-lambda-ecr"]
    assert ecr.startswith("sign-image:")
    assert f"build-and-push-lambda-{env}" in requires(ecr)
    assert param(ecr, "registry") == "ecr"
    assert f"/{ecr_repository}:" in param(ecr, "image")


def test_queue_publishes_need_no_sign_job():
    entries = sign_entries()
    queue = [n for n in entries if re.match(r"build-and-push-(lambda-)?queue", n)]
    assert queue
    for env in ("dev", "prod"):
        images, _, _ = published(env)
        assert not any("queue" in job for _, job, _ in images)
    assert not [n for n in entries if n.startswith("sign-") and "queue" in n]


def test_verify_targets_are_the_published_suffixes_and_aliases():
    images, aliases, _ = published("prod")
    assert aliases
    assert set(verify_image.HUB_TARGETS) == {s for s, _, _ in images} | aliases


def test_dev_sign_jobs_run_only_on_dev():
    for name, entry in sign_entries().items():
        if name.startswith("sign-dev-"):
            assert re.search(r"branches:\n\s+only:\n\s+- dev\n", entry), name
            assert "gh-readonly-queue" not in entry, name
            assert "- agent-publish-dev\n" in entry, name


def test_prod_sign_jobs_run_only_on_v_tags_and_check_the_committed_key():
    for name, entry in sign_entries().items():
        if name.startswith("sign-prod-"):
            assert "only: /^v.*/" in entry and "ignore: /.*/" in entry, name
            assert "expected_pub: cosign.pub" in entry, name
            assert "- agent-publish-prod\n" in entry, name


def test_nothing_waits_on_a_sign_job():
    for name, entry in sign_entries().items():
        requires = entry.split("requires:", 1)[1] if "requires:" in entry else ""
        assert not re.search(r"- sign-", requires), name


@pytest.mark.parametrize(
    "job, context", [("dev", "dev"), ("prod", "prod"), ("queue", "dev")]
)
def test_lambda_publish_uses_the_signing_context(job, context):
    entry = sign_entries()[f"build-and-push-lambda-{job}"]
    assert f"- agent-publish-{context}\n" in entry
    assert "- aether-" not in entry


def sign_job():
    match = re.search(r"(?ms)^  sign-image:\n.*?(?=^  [a-z#])", config_text())
    assert match
    return match.group(0)


def sign_step(containing):
    (step,) = [c for c in re.split(r"(?m)^      - ", sign_job()) if containing in c]
    return step


def test_tag_signing_is_refused_off_main():
    step = sign_step('git merge-base --is-ancestor "$CIRCLE_SHA1"')
    check = step.index('git merge-base --is-ancestor "$CIRCLE_SHA1"')
    assert step.index('if [ -n "${CIRCLE_TAG:-}" ]') < check < step.index("exit 1")


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash not found")
@pytest.mark.parametrize(
    "recursive, expected_pub",
    [("true", "cosign.pub"), ("false", "")],
)
def test_sign_step_passes_its_parameters_to_the_script(
    tmp_path, recursive, expected_pub
):
    step = sign_step("Sign and verify << parameters.image >>")
    block = re.search(r"command: \|\n((?:            .*\n?)+)", step).group(1)
    script = textwrap.dedent(block)
    for key, value in {
        "image": "montecarlodata/agent:1.2.3-azure",
        "registry": "dockerhub",
        "recursive": recursive,
        "expected_pub": expected_pub,
    }.items():
        script = script.replace(f"<< parameters.{key} >>", value)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    argv_file = tmp_path / "argv"
    python3 = bindir / "python3"
    python3.write_text(f"#!/bin/sh\nprintf '%s\\n' \"$@\" > {argv_file}\n")
    python3.chmod(0o755)
    (tmp_path / "run.sh").write_text(script)
    env = {**os.environ, "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}"}
    result = subprocess.run(
        ["bash", str(tmp_path / "run.sh")], env=env, cwd=tmp_path, capture_output=True
    )
    assert result.returncode == 0, result.stderr
    argv = argv_file.read_text().splitlines()
    assert argv[0] == "scripts/image_signing/sign_image.py"
    assert argv[argv.index("--image") + 1] == "montecarlodata/agent:1.2.3-azure"
    assert argv[argv.index("--registry") + 1] == "dockerhub"
    assert ("--recursive" in argv) == (recursive == "true")
    if expected_pub:
        assert argv[argv.index("--expected-pub") + 1] == expected_pub
    else:
        assert "--expected-pub" not in argv


HUB = "https://registry-1.docker.io/v2/montecarlodata/agent/manifests/"
ECR_HOST = "590183797493.dkr.ecr.us-east-1.amazonaws.com"
ECR = f"https://{ECR_HOST}/v2/mcd-agent/manifests/"
SIG = DIGEST.replace(":", "-") + ".sig"


class FakeRegistry:
    """Answers registry HEADs from {url: [digest, ...]}; the last answer repeats."""

    def __init__(self, manifests):
        self.manifests = manifests
        self.headers = []

    def __call__(self, url, headers):
        self.headers.append(headers)
        answers = self.manifests.get(url, [None])
        return answers.pop(0) if len(answers) > 1 else answers[0]


def fake_verify(monkeypatch, manifests, cosign=(0, "", "")):
    registry = FakeRegistry(manifests)
    runner = FakeRun(
        {
            "aws": [(0, "ecr-password\n", "")],
            ("cosign", "login"): [(0, "", "")],
            ("cosign", "verify"): [cosign],
        }
    )
    monkeypatch.setattr(verify_image, "http_head", registry)
    monkeypatch.setattr(verify_image, "http_get_json", lambda url: {"token": "t"})
    monkeypatch.setattr(verify_image, "run", runner)
    monkeypatch.setattr(verify_image.time, "sleep", lambda s: None)
    return registry, runner


def verify_main(tmp_path, *args):
    (tmp_path / "cosign.pub").write_text(PUB)
    return verify_image.main(
        ["--version", "1.2.3", "--key", str(tmp_path / "cosign.pub"), *args]
    )


def all_hub_tags(digest=DIGEST, latest=DIGEST):
    tags = {f"{HUB}1.2.3-{t}": [digest] for t in verify_image.HUB_TARGETS}
    tags.update({f"{HUB}latest-{t}": [latest] for t in verify_image.HUB_TARGETS})
    return tags


def test_verify_checks_every_hub_target_by_digest(monkeypatch, tmp_path, capsys):
    registry, runner = fake_verify(monkeypatch, all_hub_tags())
    assert verify_main(tmp_path, "--check-latest") == 0
    verifies = runner.commands(["cosign", "verify"])
    assert len(verifies) == len(verify_image.HUB_TARGETS)
    assert {v[-1] for v in verifies} == {f"montecarlodata/agent@{DIGEST}"}
    assert all("--insecure-ignore-tlog" not in v for v in verifies)
    assert registry.headers[0]["Authorization"] == "Bearer t"
    assert capsys.readouterr().out.endswith("all signatures verified\n")


def test_verify_reports_each_failure_and_keeps_going(monkeypatch, tmp_path, capsys):
    tags = all_hub_tags()
    del tags[f"{HUB}1.2.3-azure"]
    fake_verify(monkeypatch, tags, cosign=(1, "", "Error: no signatures found"))
    assert verify_main(tmp_path) == 1
    out = capsys.readouterr().out
    assert "FAIL  montecarlodata/agent:1.2.3-azure  tag not found" in out
    assert out.count("no signatures found") == len(verify_image.HUB_TARGETS) - 1


def test_latest_is_checked_only_when_asked(monkeypatch, tmp_path, capsys):
    other = "sha256:" + "cd" * 32
    fake_verify(monkeypatch, all_hub_tags(latest=other))
    assert verify_main(tmp_path) == 0
    fake_verify(monkeypatch, all_hub_tags(latest=other))
    assert verify_main(tmp_path, "--check-latest") == 1
    assert f"latest-azure points to {other}" in capsys.readouterr().out


def test_ecr_waits_for_the_signature_to_replicate(monkeypatch, tmp_path):
    registry, runner = fake_verify(
        monkeypatch, {f"{ECR}1.2.3": [DIGEST], f"{ECR}{SIG}": [None, None, DIGEST]}
    )
    assert verify_main(tmp_path, "--no-hub", "--ecr-regions", "us-east-1") == 0
    assert len(registry.headers) == 4  # the tag, then three .sig polls
    assert registry.headers[0]["Authorization"].startswith("Basic ")
    (verify,) = runner.commands(["cosign", "verify"])
    assert verify[-1] == f"{ECR_HOST}/mcd-agent@{DIGEST}"
    # cosign gets the ECR login through a private DOCKER_CONFIG, password on stdin.
    login_at = runner.calls.index(runner.commands(["cosign", "login"])[0])
    verify_at = runner.calls.index(verify)
    assert runner.calls[login_at][2] == ECR_HOST
    assert runner.kwargs[login_at]["stdin"] == "ecr-password"
    config = runner.kwargs[login_at]["env"]["DOCKER_CONFIG"]
    assert runner.kwargs[verify_at]["env"]["DOCKER_CONFIG"] == config


def test_ecr_signature_that_never_arrives_fails(monkeypatch, tmp_path, capsys):
    _, runner = fake_verify(monkeypatch, {f"{ECR}1.2.3": [DIGEST]})
    monkeypatch.setattr(verify_image, "SIG_POLL_SECONDS", 0)
    args = ["--no-hub", "--ecr-regions", "us-east-1", "--wait-seconds", "0"]
    assert verify_main(tmp_path, *args) == 1
    assert runner.commands(["cosign", "verify"]) == []
    assert "no signature in this region" in capsys.readouterr().out


def test_insecure_ignore_tlog_is_passed_to_cosign(monkeypatch, tmp_path):
    _, runner = fake_verify(monkeypatch, all_hub_tags())
    assert verify_main(tmp_path, "--targets", "azure", "--insecure-ignore-tlog") == 0
    assert "--insecure-ignore-tlog" in runner.commands(["cosign", "verify"])[0]


def test_missing_key_is_a_usage_error(tmp_path):
    assert verify_image.main(["--version", "1.2.3", "--key", str(tmp_path / "x")]) == 2


def test_nothing_to_verify_is_a_usage_error(tmp_path, capsys):
    (tmp_path / "cosign.pub").write_text(PUB)
    args = ["--version", "1.2.3", "--key", str(tmp_path / "cosign.pub"), "--no-hub"]
    assert verify_image.main(args) == 2
    out = capsys.readouterr()
    assert "nothing to verify" in out.out + out.err


def test_empty_targets_verify_nothing_and_fail(monkeypatch, tmp_path, capsys):
    fake_verify(monkeypatch, all_hub_tags())
    assert verify_main(tmp_path, "--targets", ",") == 2
    out = capsys.readouterr()
    assert "nothing to verify" in out.out + out.err


class FakeResponse:
    def __init__(self, headers):
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def raising(error):
    def urlopen(*args, **kwargs):
        raise error

    return urlopen


URL = "https://registry-1.docker.io/v2/x/manifests/t"


def test_http_head_returns_none_for_a_missing_tag(monkeypatch):
    error = urllib.error.HTTPError(URL, 404, "Not Found", {}, None)
    monkeypatch.setattr(verify_image.urllib.request, "urlopen", raising(error))
    assert verify_image.http_head(URL, {}) is None


@pytest.mark.parametrize(
    "error",
    [
        urllib.error.HTTPError(URL, 500, "Server Error", {}, None),
        urllib.error.URLError("boom"),
    ],
)
def test_http_head_raises_on_other_errors(monkeypatch, error):
    monkeypatch.setattr(verify_image.urllib.request, "urlopen", raising(error))
    with pytest.raises(verify_image.VerifyError):
        verify_image.http_head(URL, {})


def test_http_head_returns_the_digest_header(monkeypatch):
    response = FakeResponse({"Docker-Content-Digest": DIGEST})
    monkeypatch.setattr(
        verify_image.urllib.request, "urlopen", lambda *a, **k: response
    )
    assert verify_image.http_head(URL, {}) == DIGEST


def test_docker_hub_without_a_token_is_a_verify_error(monkeypatch):
    monkeypatch.setattr(verify_image, "http_get_json", lambda url: {})
    with pytest.raises(verify_image.VerifyError):
        verify_image.Registry.docker_hub("montecarlodata/agent")
