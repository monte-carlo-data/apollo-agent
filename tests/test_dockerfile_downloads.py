"""Checks that files the Dockerfile downloads are verified against a pinned SHA-256.

Three properties, read from the Dockerfile text:

1. Every file a `curl`/`wget` command writes has a `sha256sum` check (`-c` or `--check`,
   with `--strict`) against a `*_SHA256` build argument, in the same `RUN`, before the
   file's first use, and the check's failure is not swallowed with `|| true`.
2. Each `*_SHA256` build argument has exactly one default, of 64 hex characters.
3. `curl`/`wget` only reach the hosts in ALLOWED_HOSTS, and nothing is added with `ADD <url>`.
4. Every `curl` that writes a file retries (`--retry N --retry-all-errors`): a connection
   reset on a download host fails the whole image build otherwise.

It catches the realistic regression, a download added or changed without its checksum, and
tolerates formatting (line wrapping, `-c` or `--check`, flag order, whitespace). It is a text
check, not a shell parser: it does not try to stop a deliberate bypass (a download hidden
behind another command, a redefined variable or function), which code review covers.

Skips in the Docker `tests` image, which has no Dockerfile.
"""

import re
from pathlib import Path

import pytest

DOCKERFILE = Path(__file__).resolve().parents[1] / "Dockerfile"
if not DOCKERFILE.exists():
    pytest.skip("Dockerfile not available", allow_module_level=True)

ALLOWED_HOSTS = {"download.oracle.com", "repo1.maven.org", "packages.microsoft.com"}
# Fetched without a checksum: repository config, for apt/dnf, which verify the packages.
REPO_CONFIG_URLS = {
    "https://packages.microsoft.com/keys/microsoft.asc",
    "https://packages.microsoft.com/config/rhel/7/prod.repo",
}
# A curl/wget at the start of a command (not `install curl` or `command -v curl`).
DOWNLOAD = re.compile(
    r"(?:^RUN|&&|\|\||[;|(]|\bthen|\bdo|\belse)\s+(curl|wget)\s([^&;|]*)"
)
OUTPUT = {
    "curl": re.compile(r"(?:^|\s)(?:-[a-zA-Z]*o|--output)\s+(\S+)"),
    "wget": re.compile(r"(?:^|\s)(?:-O|--output-document)[\s=]+(\S+)"),
}
URL = re.compile(r"(?:https?://|\$\{?\w+\}?)[^\s\"']*")
SWALLOWED = re.compile(r"\|\|\s*(?:true|:)(?![\w-])")


def instructions(text: str) -> list[str]:
    """Instructions on one line each: comments dropped, continuations joined."""
    lines = [line for line in text.splitlines() if not line.lstrip().startswith("#")]
    joined = re.sub(r"\\\n", " ", "\n".join(lines))
    return [
        re.sub(r"\s+", " ", line).strip()
        for line in joined.splitlines()
        if line.strip()
    ]


def _word(name: str) -> str:
    return rf"(?<![\w.-]){re.escape(name)}(?![\w.-])"


def _check(run: str, after: int, name: str) -> tuple[int, int, str] | None:
    """The first strict sha256sum check of `name` after `after`: (start, end, variable)."""
    for found in re.finditer(r"\bsha256sum\b([^|)&]*)", run[after:]):
        flags = found.group(1).split()
        if "--strict" not in flags or not {"-c", "--check"} & set(flags):
            continue
        at = after + found.start()
        start = max(run.rfind("&&", after, at), after)
        end = run.find("&&", at)
        end = len(run) if end < 0 else end
        pair = re.search(
            rf"\$\{{?(\w+_SHA256)\}}?\"?\s+\"?\S*{_word(name)}", run[start:at]
        )
        if pair:
            return start, end, pair.group(1)
    return None


def download_problems(run: str, defaults: dict[str, str]) -> list[str]:
    """Why a download in `run` breaks property 1 or 3 (empty when none does)."""
    problems = []
    values = defaults | dict(re.findall(r"(?<![\w$])(\w+)=(\S+)", run))
    for download in DOWNLOAD.finditer(run):
        tool, args = download.group(1), download.group(2)
        for url in URL.findall(args):
            resolved = re.sub(
                r"^\$\{?(\w+)\}?", lambda v: values.get(v.group(1), ""), url
            )
            host = re.match(r"https?://([^/:]+)", resolved)
            if "://" in resolved and (not host or host.group(1) not in ALLOWED_HOSTS):
                problems.append(f"{url}: host not in ALLOWED_HOSTS")
        output = OUTPUT[tool].search(args)
        if not output:
            urls = set(re.findall(r"https?://[^\s\"']+", args))
            if not urls or not urls <= REPO_CONFIG_URLS:
                problems.append(f"{tool} {args.strip()}: no output file to check")
            continue
        path = output.group(1).strip("\"'")
        name = path.rsplit("/", 1)[-1]
        check = _check(run, download.end(), name)
        if check is None:
            problems.append(
                f"{path}: no `sha256sum -c --strict` against a *_SHA256 after it"
            )
            continue
        start, end, variable = check
        if variable not in defaults:
            problems.append(
                f"{path}: checked against ${variable}, which has no ARG default"
            )
        if SWALLOWED.search(run[start:end]):
            problems.append(f"{path}: the check's failure is swallowed")
        use = re.search(_word(name), run[download.end() : start])
        if use:
            problems.append(f"{path}: used before its check")
    return problems


def pin_problems(text: str) -> list[str]:
    """Why a *_SHA256 build argument breaks property 2 (empty when none does)."""
    declared = re.findall(
        r"^ARG (\w+_SHA256)\b(=?\S*)", "\n".join(instructions(text)), re.M
    )
    problems = []
    for name in sorted({n for n, _ in declared}):
        values = [
            value[1:] for n, value in declared if n == name and value.startswith("=")
        ]
        if len(values) != 1 or not re.fullmatch(r"[0-9a-f]{64}", values[0]):
            problems.append(
                f"{name}: defaults {values}, need exactly one of 64 hex characters"
            )
    return problems


def _defaults(text: str) -> dict[str, str]:
    return dict(re.findall(r"^ARG (\w+)=(\S+)$", "\n".join(instructions(text)), re.M))


def dockerfile_problems(text: str) -> list[str]:
    problems = pin_problems(text)
    for instruction in instructions(text):
        if re.match(r"ADD\s+(?:--\S+\s+)*\S*://", instruction, re.I):
            problems.append(f"ADD from a URL: {instruction}")
        if instruction.startswith("RUN "):
            problems += download_problems(instruction, _defaults(text))
    return problems


def test_dockerfile():
    assert dockerfile_problems(DOCKERFILE.read_text()) == []


# The rules above on small Dockerfiles, so a weakened rule shows up here.
PINS = (
    "ARG ZIP_SHA256=" + "a" * 64 + "\n"
    "ARG JAR_SHA256=" + "b" * 64 + "\n"
    "ARG URL=https://download.oracle.com/ic\n"
)
ZIP = """RUN curl -fsSLo /tmp/ic.zip ${URL}/ic.zip \\
    && (echo "${ZIP_SHA256}  /tmp/ic.zip" | sha256sum -c --strict --quiet - \\
        || { echo "ERROR: bad zip" >&2; exit 1; }) \\
    && unzip -q /tmp/ic.zip -d /opt && rm /tmp/ic.zip
"""
JAR = """RUN M=https://repo1.maven.org/maven2 \\
    && curl -fsSLo /opt/lib/a.jar $M/a.jar \\
    && (cd /opt/lib && printf '%s  %s\\n' "${JAR_SHA256}" a.jar \\
        | sha256sum -c --strict --quiet - || { echo "ERROR: bad jar" >&2; exit 1; })
"""


@pytest.mark.parametrize(
    "text",
    [
        PINS + ZIP + JAR,
        # formatting the rules must not care about
        PINS + ZIP.replace(" -c --strict", " --check --strict"),
        PINS + ZIP.replace(" -c --strict --quiet", " --quiet --strict -c"),
        PINS + ZIP.replace('" | sha256sum', '" \\\n        |   sha256sum'),
        PINS + ZIP.replace("curl -fsSLo /tmp/ic.zip", "curl -fsSL -o /tmp/ic.zip"),
        PINS
        + "RUN curl https://packages.microsoft.com/config/rhel/7/prod.repo | tee /x\n",
        PINS + "RUN apt-get install -y unzip curl && command -v curl\n",
    ],
)
def test_rules_accept(text: str):
    assert dockerfile_problems(text) == []


@pytest.mark.parametrize(
    "text",
    [
        # a download with no check, or a second one added without one
        PINS
        + "RUN curl -fsSLo /tmp/ic.zip ${URL}/ic.zip && unzip -q /tmp/ic.zip -d /opt\n",
        PINS
        + ZIP.rstrip()
        + " && curl -fsSLo /tmp/x.bin https://download.oracle.com/x\n",
        PINS + "RUN curl -fsSL https://download.oracle.com/x.tgz | tar xz\n",
        # a check that doesn't stop the build, or comes after the first use
        PINS + ZIP.replace(" --strict", ""),
        PINS + ZIP.replace(" -c ", " "),
        PINS + ZIP.replace("exit 1; })", "exit 1; }) || true"),
        PINS + ZIP.replace("--quiet -", "--quiet - || true"),
        PINS
        + ZIP.replace(
            "curl -fsSLo /tmp/ic.zip ${URL}/ic.zip",
            "curl -fsSLo /tmp/ic.zip "
            "${URL}/ic.zip && unzip -q /tmp/ic.zip -d /tmp/early",
        ),
        # a check against something other than a pinned argument
        PINS + ZIP.replace("${ZIP_SHA256}", "${OTHER_SHA256}"),
        PINS
        + ZIP.replace("${ZIP_SHA256}  /tmp/ic.zip", "${ZIP_SHA256}  /tmp/other.zip"),
        # an empty, malformed or second pin
        PINS.replace("a" * 64, "") + ZIP,
        PINS.replace("a" * 64, "a" * 63) + ZIP,
        PINS.replace("a" * 64, "A" * 64) + ZIP,
        PINS + "ARG ZIP_SHA256=" + "c" * 64 + "\n" + ZIP,
        # a host outside the allow-list, or ADD from a URL
        PINS + ZIP.replace("${URL}/ic.zip", "https://example.com/ic.zip"),
        PINS.replace("download.oracle.com", "example.com") + ZIP,
        PINS + ZIP + "ADD https://download.oracle.com/x /tmp/x\n",
    ],
)
def test_rules_reject(text: str):
    assert dockerfile_problems(text), text


def retry_problems(text: str) -> list[str]:
    """Why a curl that writes a file breaks property 4 (empty when none does)."""
    problems = []
    for instruction in instructions(text):
        if not instruction.startswith("RUN "):
            continue
        for download in DOWNLOAD.finditer(instruction):
            tool, args = download.group(1), download.group(2)
            if tool != "curl" or not OUTPUT["curl"].search(args):
                continue
            flags = args.split()
            retries = re.search(r"(?:^|\s)--retry\s+([1-9]\d*)(?:\s|$)", args)
            if not retries or "--retry-all-errors" not in flags:
                problems.append(f"curl {args.strip()}: no --retry N --retry-all-errors")
    return problems


def test_dockerfile_downloads_retry():
    assert retry_problems(DOCKERFILE.read_text()) == []


@pytest.mark.parametrize(
    "run, ok",
    [
        (
            "RUN curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /x ${U}/x",
            True,
        ),
        ("RUN curl --retry-all-errors -fsSL --retry 3 -o /x ${U}/x", True),
        ("RUN curl -fsSLo /x ${U}/x", False),
        ("RUN curl -fsSL --retry 5 -o /x ${U}/x", False),
        ("RUN curl -fsSL --retry-all-errors -o /x ${U}/x", False),
        ("RUN curl -fsSL --retry 0 --retry-all-errors -o /x ${U}/x", False),
        ("RUN true && curl -fsSLo /x ${U}/x && false", False),
        # No output file: repository config piped to apt/dnf, not covered.
        (
            "RUN curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg",
            True,
        ),
    ],
)
def test_retry_rule(run: str, ok: bool):
    assert (retry_problems(run + "\n") == []) is ok
