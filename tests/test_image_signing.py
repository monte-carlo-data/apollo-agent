"""Tests for scripts/image_signing/sign_image.py, with cosign, docker and aws faked."""

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "image_signing" / "sign_image.py"
if not SCRIPT.is_file():
    # The `tests` Docker stages copy tests/ but not scripts/; run-linter runs these.
    pytest.skip(
        "scripts/image_signing is not in this checkout", allow_module_level=True
    )

spec = importlib.util.spec_from_file_location("sign_image", SCRIPT)
sign_image = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = sign_image
spec.loader.exec_module(sign_image)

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
        answers = self.responses[tuple(cmd[:2]) if cmd[0] == "cosign" else cmd[0]]
        code, out, err = answers.pop(0) if len(answers) > 1 else answers[0]
        return subprocess.CompletedProcess(cmd, code, out, err)

    def commands(self, prefix):
        return [c for c in self.calls if c[: len(prefix)] == prefix]


def fake(monkeypatch, overrides=None):
    responses = {
        "docker": [(0, f'"{DIGEST}"\n', "")],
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
    (verify,) = runner.commands(["cosign", "verify"])
    assert verify == [
        "cosign",
        "verify",
        "--key",
        str(tmp_path / "s.pub"),
        f"montecarlodata/agent@{DIGEST}",
    ]
    assert (tmp_path / "s.pub").read_text() == PUB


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


def test_no_key_signs_nothing(monkeypatch, capsys):
    runner = fake(monkeypatch)
    monkeypatch.delenv("COSIGN_KMS_KEY", raising=False)
    assert sign_image.main(["--image", "montecarlodata/agent:1.2.3-azure"]) == 0
    assert runner.calls == []
    assert "not signing" in capsys.readouterr().out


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
SIGNED = ["system-base", "oracle-pki", "azure", "cloudrun", "aws-proxied", "lambda"]


def sign_entries():
    """{name: entry text} for the workflow's sign-image entries."""
    if not CONFIG_PATH.is_file():
        pytest.skip(".circleci/ is not in this checkout")
    workflow = CONFIG_PATH.read_text().split("\nworkflows:\n", 1)[1]
    entries = {}
    for chunk in re.split(r"(?m)^      - ", workflow)[1:]:
        name = re.search(r"(?m)^          name: (\S+)$", chunk)
        if name:
            entries[name.group(1)] = chunk
    return entries


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_every_published_image_has_a_sign_job(env):
    names = {n for n, e in sign_entries().items() if e.startswith("sign-image:")}
    expected = {f"sign-{env}-{s}" for s in SIGNED + ["lambda-ecr"]}
    assert expected <= names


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


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_lambda_publish_uses_the_signing_context(env):
    entry = sign_entries()[f"build-and-push-lambda-{env}"]
    assert f"- agent-publish-{env}\n" in entry
    assert "- aether-" not in entry


VERIFY_SCRIPT = ROOT / "scripts" / "image_signing" / "verify_image_signatures.py"
verify_spec = importlib.util.spec_from_file_location("verify_image", VERIFY_SCRIPT)
verify_image = importlib.util.module_from_spec(verify_spec)
sys.modules[verify_spec.name] = verify_image
verify_spec.loader.exec_module(verify_image)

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
