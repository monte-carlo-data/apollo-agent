"""Checks that every file the Dockerfile downloads at build time is checked against a pinned
SHA-256 before use, so a new or changed download can't land unverified.

What it recognises as a download: a `curl`/`wget` command, a package-manager install
(`rpm`, `dnf`, `yum`, `apt-get`, `pip`) or `git clone` given a URL, `ADD <url>`, and
`COPY --from=<image>`. It cannot see downloads made by a program the build runs (for
example a Python one-liner, or a script copied into the image).

Skips in the Docker `tests` image, which has no Dockerfile.
"""

import re
import sys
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
# Each downloaded file (by the name the check uses) and the build argument with its SHA-256.
EXPECTED_CHECKSUM = {
    "${ORACLE_IC_ZIP}": "ORACLE_IC_SHA256",
    "oraclepki.jar": "ORACLE_PKI_SHA256",
    "osdt_core.jar": "ORACLE_OSDT_CORE_SHA256",
    "osdt_cert.jar": "ORACLE_OSDT_CERT_SHA256",
}
CHECKSUM_ARGS = tuple(sorted(set(EXPECTED_CHECKSUM.values())))

# A check is a subshell: `( <expected lines> | sha256sum -c --strict --quiet -
# || { echo "ERROR: ..." >&2; exit 1; })`. `--strict` makes an empty or malformed expected
# value fail instead of only warning, and the handler stops the build.
CHECK_GROUP = re.compile(r"\(([^()]*\bsha256sum -c\b[^()]*)\)")
CHECK_FORM = re.compile(
    r"\| sha256sum -c --strict --quiet - \|\| \{ echo \"ERROR: [^\"]+\" >&2; exit 1; \}$"
)
URL = r"https?://[^\s\"']+"
# curl/wget as a command: after env assignments, a wrapper (`env`, `command`, `exec`,
# `sh -c "...`) or a path such as /usr/bin/.
FETCH = re.compile(
    r"(?:\w+=\S*\s+)*(?:(?:env|command|exec)\s+(?:\w+=\S*\s+)*)*"
    r"(?:(?:\S*/)?(?:ba)?sh\s+-c\s+[\"'])?(?:\S*/)?(?:curl|wget)\b"
)


def _instructions() -> list[str]:
    """Dockerfile instructions, each on one line: comments dropped, continuations joined,
    heredoc bodies folded in as `;`-separated commands, whitespace collapsed."""
    instructions: list[str] = []
    parts: list[str] = []
    heredoc = None
    for line in DOCKERFILE.read_text().splitlines():
        if heredoc is not None:
            if line.strip() != heredoc:
                parts.append(f"; {line}")
                continue
            heredoc = None
        elif line.lstrip().startswith("#"):
            continue
        else:
            parts.append(line.rstrip().removesuffix("\\"))
            if match := re.search(r"(?<!<)<<-?(?!<)[\"']?([A-Za-z_]\w*)", line):
                heredoc = match.group(1)
                continue
            if line.rstrip().endswith("\\"):
                continue
        if text := re.sub(r"\s+", " ", " ".join(parts)).strip():
            instructions.append(text)
        parts = []
    return instructions


def _stages() -> list[list[str]]:
    stages: list[list[str]] = []
    for instruction in _instructions():
        if re.match(r"FROM\s", instruction, re.I):
            stages.append([])
        if stages:
            stages[-1].append(instruction)
    return stages


def _commands(run: str) -> list[tuple[int, str]]:
    """The shell commands of a RUN, each with its offset in `run`."""
    commands = []
    start = 0
    for separator in [*re.finditer(r"&&|\|\||;|\|", run), None]:
        end = separator.start() if separator else len(run)
        text = run[start:end]
        stripped = re.sub(r"^(?:RUN\s+)?[\s({]*", "", text, flags=re.I)
        commands.append((start + len(text) - len(stripped), stripped.strip()))
        start = separator.end() if separator else end
    return commands


def _is_fetch(command: str) -> bool:
    return bool(FETCH.match(command))


def _is_repo_config(command: str) -> bool:
    urls = re.findall(URL, command)
    return bool(urls) and all(url in REPO_CONFIG_URLS for url in urls)


def _runs() -> list[str]:
    return [i for i in _instructions() if re.match(r"RUN\s", i, re.I)]


def _artifact_downloads(run: str) -> list[tuple[int, str]]:
    return [
        (offset, command)
        for offset, command in _commands(run)
        if _is_fetch(command) and not _is_repo_config(command)
    ]


def _downloading_runs() -> list[str]:
    return [run for run in _runs() if _artifact_downloads(run)]


def _destination(command: str) -> str | None:
    match = re.search(
        r"\s(?:-[a-zA-Z]*[oO]|--output|--output-document)[\s=]+(\S+)", command
    )
    return match.group(1).strip("\"'").rsplit("/", 1)[-1] if match else None


def _named(name: str) -> str:
    return rf"(?:^|[\s/\"']){re.escape(name)}(?=[\s\"']|$)"


def _check_problems(run: str) -> list[str]:
    """Why each artifact download in `run` is not properly checked (empty when all are)."""
    groups = [(m.start(), m.end(), m.group(1)) for m in CHECK_GROUP.finditer(run)]
    problems = []
    for offset, command in _artifact_downloads(run):
        name = _destination(command)
        if name is None:
            problems.append(f"no output file to check: {command}")
            continue
        if name not in EXPECTED_CHECKSUM:
            problems.append(f"{name}: not in EXPECTED_CHECKSUM: {command}")
            continue
        after = offset + len(command)
        use = re.compile(_named(name)).search(run, after)
        group = next((g for g in groups if use and g[0] <= use.start() < g[1]), None)
        if group is None:
            problems.append(f"{name}: used before (or without) a SHA-256 check")
            continue
        body = group[2].strip()
        if not CHECK_FORM.search(body):
            problems.append(
                f"{name}: check is not `| sha256sum -c --strict ... exit 1; }}`"
            )
        variable = re.search(
            rf"\$\{{(\w+)\}}\"?\s+(?:\S*/)?{re.escape(name)}(?=[\s\"']|$)", body
        )
        expected = EXPECTED_CHECKSUM[name]
        if not variable or variable.group(1) != expected:
            problems.append(f"{name}: not checked against ${{{expected}}}")
    return problems


def test_downloads_found():
    # The Instant Client zip in system-base, lambda and azure; three jars in oracle-pki-builder.
    assert sum(len(_artifact_downloads(r)) for r in _runs()) == 6


@pytest.mark.parametrize("run", _downloading_runs(), ids=lambda r: r[:60])
def test_download_is_checksummed(run: str):
    problems = _check_problems(run)
    assert not problems, problems


def test_no_unrecognised_download():
    """Downloads the checks above can't follow: install from a URL, git clone, ADD <url>,
    COPY --from=<image>."""
    stage_names = {
        m.group(1).lower()
        for i in _instructions()
        if (m := re.match(r"FROM\s.*\sAS\s+(\S+)$", i, re.I))
    }
    found = []
    for instruction in _instructions():
        if re.match(rf"ADD\s+(?:--\S+\s+)*{URL}", instruction, re.I):
            found.append(instruction)
        copy = re.match(r"COPY\s+(?:--\S+\s+)*?--from=(\S+)", instruction, re.I)
        if copy and copy.group(1).lower() not in stage_names:
            found.append(instruction)
        if not re.match(r"RUN\s", instruction, re.I):
            continue
        for _, command in _commands(instruction):
            if re.match(r"(?:\w+=\S*\s+)*git\s+clone\b", command) or (
                re.match(
                    r"(?:\w+=\S*\s+)*(?:rpm|dnf|yum|microdnf|apt-get|apt|pip3?|python\S*)\s",
                    command,
                )
                and re.search(rf"{URL}|git\+", command)
            ):
                found.append(command)
    assert not found, found


@pytest.mark.parametrize("arg", CHECKSUM_ARGS)
def test_checksum_pinned(arg: str):
    pinned = [i for i in _instructions() if i.startswith(f"ARG {arg}=")]
    assert len(pinned) == 1, f"{arg} must have exactly one default"
    assert re.fullmatch(rf"ARG {arg}=[0-9a-f]{{64}}", pinned[0])


def test_stages_declare_the_checksum_they_use():
    for stage in _stages():
        body = "\n".join(stage)
        for arg in CHECKSUM_ARGS:
            if re.search(rf"\${{?{arg}\b", body):
                assert (
                    f"ARG {arg}" in stage
                ), f"{stage[0]}: uses {arg} without declaring it"
        if "ARG ORACLE_IC_ZIP" in stage:
            assert (
                "ARG ORACLE_IC_SHA256" in stage
            ), f"{stage[0]}: no ARG ORACLE_IC_SHA256"


# The rules above, on small examples, so a weakened rule shows up here.
GOOD_JARS = (
    "RUN curl -fsSLo /x/oraclepki.jar $M/a.jar"
    " && curl -fsSLo /x/osdt_core.jar $M/b.jar"
    " && (cd /x && printf '%s  %s\\n' \"${ORACLE_PKI_SHA256}\" oraclepki.jar"
    ' "${ORACLE_OSDT_CORE_SHA256}" osdt_core.jar | sha256sum -c --strict --quiet -'
    ' || { echo "ERROR: bad jar" >&2; exit 1; })'
)
GOOD_ZIP = (
    "RUN curl -fsSLo /tmp/${ORACLE_IC_ZIP} ${ORACLE_IC_URL}/${ORACLE_IC_ZIP}"
    ' && (echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" | sha256sum -c --strict --quiet -'
    ' || { echo "ERROR: bad zip" >&2; exit 1; })'
    " && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle"
)


@pytest.mark.parametrize("run", [GOOD_JARS, GOOD_ZIP])
def test_rules_accept_a_proper_check(run: str):
    assert _check_problems(run) == []


@pytest.mark.parametrize(
    "run, problem",
    [
        (
            GOOD_JARS.replace(' "${ORACLE_OSDT_CORE_SHA256}" osdt_core.jar', ""),
            "osdt_core",
        ),
        (
            GOOD_JARS.replace("${ORACLE_OSDT_CORE_SHA256}", ""),
            "ORACLE_OSDT_CORE_SHA256",
        ),
        (
            GOOD_JARS.replace("ORACLE_OSDT_CORE_SHA256", "ORACLE_PKI_SHA256"),
            "ORACLE_OSDT_CORE",
        ),
        (GOOD_JARS.replace(" --strict", ""), "--strict"),
        (GOOD_JARS.replace("osdt_core.jar |", "xosdt_core.jar |"), "osdt_core"),
        (GOOD_ZIP.replace(" exit 1;", " true;"), "exit 1"),
        (GOOD_ZIP.replace(" --quiet -", " --quiet - || true"), "--strict"),
        (
            GOOD_ZIP.replace(
                " && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle", ""
            ).replace(
                "${ORACLE_IC_ZIP} && (",
                "${ORACLE_IC_ZIP} && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle && (",
            ),
            "before",
        ),
        (
            GOOD_ZIP.replace(
                "curl -fsSLo /tmp/${ORACLE_IC_ZIP} ${", 'curl -o /tmp/y.zip "${'
            ),
            "y.zip",
        ),
        (
            GOOD_ZIP + ' && curl -fsSL "https://example.com/x.tgz" -o /tmp/x.tgz',
            "x.tgz",
        ),
        (
            GOOD_ZIP + " && curl -fsSLo /tmp/extra.bin https://example.com/e",
            "extra.bin",
        ),
    ],
)
def test_rules_reject_a_weak_check(run: str, problem: str):
    problems = _check_problems(run)
    assert problems and any(problem in p for p in problems), problems


@pytest.mark.parametrize(
    "run",
    [
        "RUN /usr/bin/curl -fsSLo /tmp/x.bin https://example.com/x",
        'RUN sh -c "curl -fsSLo /tmp/x.bin https://example.com/x"',
        "RUN env A=1 wget -O /tmp/x.bin https://example.com/x",
    ],
)
def test_wrapped_fetch_is_a_download(run: str):
    assert _artifact_downloads(run) and _check_problems(run)


def test_heredoc_body_is_scanned(tmp_path, monkeypatch):
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "FROM scratch AS s\nRUN <<EOF\nset -e\n"
        "curl -fsSLo /tmp/x.tgz https://example.com/x.tgz\nEOF\nRUN true\n"
    )
    monkeypatch.setattr(sys.modules[__name__], "DOCKERFILE", dockerfile)
    runs = _runs()
    assert len(runs) == 2 and _artifact_downloads(runs[0]), runs


def test_repo_config_exemption_is_exact():
    sneaky = f"RUN curl -fsSLo /tmp/x.rpm {REPO_CONFIG_URLS[0]}/../../x.rpm"
    assert _artifact_downloads(sneaky)
    assert not _artifact_downloads(
        f"RUN curl -fsSL {REPO_CONFIG_URLS[0]} | gpg --dearmor"
    )
