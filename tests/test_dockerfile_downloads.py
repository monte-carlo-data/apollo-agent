"""Checks that every file the Dockerfile downloads at build time is checked against a pinned
SHA-256 before use, so a new or changed download can't land unverified.

Skips in the Docker `tests` image, which has no Dockerfile.
"""

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = ROOT / "Dockerfile"

if not DOCKERFILE.exists():
    pytest.skip("Dockerfile not available", allow_module_level=True)

# Downloads that are not build artifacts: package-repository configuration whose packages
# the package manager verifies with the repository's signing key.
REPO_CONFIG_URLS = (
    "https://packages.microsoft.com/keys/microsoft.asc",
    "https://packages.microsoft.com/config/rhel/7/prod.repo",
)
CHECKSUM_ARGS = (
    "ORACLE_IC_SHA256",
    "ORACLE_PKI_SHA256",
    "ORACLE_OSDT_CORE_SHA256",
    "ORACLE_OSDT_CERT_SHA256",
)


def _instructions() -> list[str]:
    """Dockerfile instructions with line continuations joined and comments dropped."""
    lines = [
        line
        for line in DOCKERFILE.read_text().splitlines()
        if not line.lstrip().startswith("#")
    ]
    return [i.strip() for i in re.split(r"(?<!\\)\n", "\n".join(lines)) if i.strip()]


def _stages() -> list[list[str]]:
    stages: list[list[str]] = []
    for instruction in _instructions():
        if instruction.upper().startswith("FROM "):
            stages.append([])
        if stages:
            stages[-1].append(instruction)
    return stages


def _downloading_runs() -> list[str]:
    return [
        i
        for i in _instructions()
        if i.upper().startswith("RUN ")
        and re.search(r"\b(curl|wget)\s+(-|https?://|\$)", i)
    ]


def _artifact_downloads(run: str) -> list[str]:
    """The curl/wget commands in `run` that fetch something other than repository config."""
    return [
        command.strip()
        for command in re.split(r"&&|\|\||;|\|", run)
        if re.search(r"\b(curl|wget)\s+(-|https?://|\$)", command)
        and not any(url in command for url in REPO_CONFIG_URLS)
    ]


def _unchecked_downloads(run: str) -> list[str]:
    """The artifact downloads in `run` not written to a file that a `( ... | sha256sum -c`
    check in the same RUN names."""
    checks = re.findall(r"\(([^()]*?)\bsha256sum -c\b", run)
    unchecked = []
    for command in _artifact_downloads(run):
        dest = re.search(r"\bcurl\s+(?:-\S+\s+)*?-[a-zA-Z]*o\s+(\S+)", command)
        name = dest.group(1).rsplit("/", 1)[-1] if dest else None
        named = rf"(?:^|[\s/]){re.escape(name)}(?:[\s\"']|$)" if name else None
        if not named or not any(re.search(named, check) for check in checks):
            unchecked.append(command)
    return unchecked


def test_downloads_found():
    # The Instant Client zip in system-base, lambda and azure; three jars in oracle-pki-builder.
    assert sum(len(_artifact_downloads(r)) for r in _downloading_runs()) == 6


@pytest.mark.parametrize("run", _downloading_runs(), ids=lambda r: r[:60])
def test_download_is_checksummed(run: str):
    unchecked = _unchecked_downloads(run)
    assert not unchecked, f"download without a SHA-256 check: {unchecked}"


def test_unchecked_download_is_caught():
    run = (
        "RUN curl -fsSLo /x/a.jar $M/a.jar && curl -fsSLo /x/b.jar $M/b.jar"
        " && (cd /x && printf '%s  %s\\n' \"$A\" a.jar | sha256sum -c --quiet -)"
    )
    assert _unchecked_downloads(run) == ["curl -fsSLo /x/b.jar $M/b.jar"]
    suffix = run.replace("/x/b.jar $M/b.jar", "/x/a.jar.zip $M/b.jar").replace(
        " a.jar ", " xa.jar "
    )
    assert len(_unchecked_downloads(suffix)) == 2
    mixed = (
        f"RUN curl -fsSL {REPO_CONFIG_URLS[0]} | gpg && curl -fsSLo /x/c.zip $U/c.zip"
    )
    assert _unchecked_downloads(mixed) == ["curl -fsSLo /x/c.zip $U/c.zip"]


def test_no_add_from_url():
    assert not [
        i for i in _instructions() if re.match(r"ADD\s+(--\S+\s+)*https?://", i)
    ]


@pytest.mark.parametrize("arg", CHECKSUM_ARGS)
def test_checksum_pinned(arg: str):
    pinned = [i for i in _instructions() if i.startswith(f"ARG {arg}=")]
    assert len(pinned) == 1, f"{arg} must have exactly one default"
    assert re.fullmatch(rf"ARG {arg}=[0-9a-f]{{64}}", pinned[0])


def test_stages_declare_the_checksum_they_use():
    for stage in _stages():
        body = "\n".join(stage)
        for arg in CHECKSUM_ARGS:
            if "${" + arg + "}" in body:
                assert (
                    f"ARG {arg}" in stage
                ), f"{stage[0]}: uses {arg} without declaring it"
        if "ARG ORACLE_IC_ZIP" in stage:
            assert (
                "ARG ORACLE_IC_SHA256" in stage
            ), f"{stage[0]}: no ARG ORACLE_IC_SHA256"
