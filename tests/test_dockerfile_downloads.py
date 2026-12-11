"""Checks that every file the Dockerfile downloads at build time is checked against a pinned
SHA-256 before use, so a new or changed download can't land unverified.

A regression guard, not a shell parser. Every `curl` or `wget` word in a `RUN`, in any form,
must be one of the allow-listed uses below or a download in one fixed shape:

    ... && curl -fsSLo <path> <url> && ... && (echo "${ARG}  <path>" | sha256sum -c --strict
    --quiet - || { echo "ERROR: ..." >&2; exit 1; }) && <first use of <path>> ...

or, for several files, `(cd <dir> && printf '%s  %s\\n' "${ARG}" <name> ... | sha256sum ...)`.
Nothing else may sit inside the parentheses. Only `&&` joins the download to what precedes
it, to the check and on to the file's first use, at the top level of the `RUN`; a `RUN` with
a check may not contain `|| true`, `|| :` or `|| exit 0`. The check names the path and its
own pinned build argument, which no `RUN` may assign with `=`. Anything else that
mentions `curl`/`wget` fails, so a download inside `if`/`for`, `$(...)`, behind
`timeout`/`xargs`, in exec form or after `RUN --mount` fails too.
It also fails on an install or `git clone` from a URL, `ADD <url>` and `COPY --from=<image>`.
It cannot see downloads made by other tools (for example a Python one-liner or a copied-in
script). It guards against accidental edits, not a deliberate bypass (such as `read` into
the variable or redefining `sha256sum` as a shell function), which review covers.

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

# Package-repository configuration, fetched with curl: the package manager verifies the
# packages it then installs with the repository's signing key. Not pinned (see the doc).
REPO_CONFIG_URLS = (
    "https://packages.microsoft.com/keys/microsoft.asc",
    "https://packages.microsoft.com/config/rhel/7/prod.repo",
)
# Other uses of the words curl/wget that download nothing, each with its reason.
ALLOWED_MENTIONS = (
    # curl or wget as a package name in a plain install list or a purge loop's list
    re.compile(
        r"^(?:apt-get|dnf|yum)(?: -[\w-]+)* install(?: -[\w-]+)*(?: [\w.+:~-]+)+$"
    ),
    re.compile(r"^for p in [\w.+ -]+$"),
    # asserting the curl binary is (or is not) present
    re.compile(r"^!? ?command -v (?:curl|wget)$"),
)
# Each downloaded file (its full path) and the build argument with its SHA-256.
EXPECTED_CHECKSUM = {
    "/tmp/${ORACLE_IC_ZIP}": "ORACLE_IC_SHA256",
    "/opt/oracle-pki/lib/oraclepki.jar": "ORACLE_PKI_SHA256",
    "/opt/oracle-pki/lib/osdt_core.jar": "ORACLE_OSDT_CORE_SHA256",
    "/opt/oracle-pki/lib/osdt_cert.jar": "ORACLE_OSDT_CERT_SHA256",
}
CHECKSUM_ARGS = tuple(sorted(set(EXPECTED_CHECKSUM.values())))

TOOL = re.compile(r"(?<![\w-])(?:curl|wget)(?![\w-])")
DOWNLOAD = re.compile(r"^curl -fsSLo (\S+) (\S+)$")
# The whole check, with nothing else in it: one `echo "${VAR}  path"`, or one
# `printf '%s  %s\n' "${VAR}" name ...` after `cd dir`, piped into sha256sum.
# (Spaces are collapsed before matching.)
CHECK = re.compile(
    r"^\((?:cd (/[\w./-]+) && )?"
    r"(echo \"\$\{\w+\} +[^\s\"$()`;|&]*(?:\$\{\w+\}[^\s\"$()`;|&]*)*\""
    r"|printf '%s +%s\\n'(?: \"\$\{\w+\}\" [\w.-]+)+)"
    r" \| sha256sum -c --strict --quiet - "
    r"\|\| \{ echo \"ERROR: [^\"]+\" >&2; exit 1; \}\)$"
)
# Assigning a checksum argument in a RUN would replace the pinned value:
# `NAME=`, `NAME+=`, `NAME[i]=`, or the `${NAME:=...}` / `${NAME=...}` expansions.
ASSIGNS_CHECKSUM = re.compile(
    rf"(?:(?<![\w$]{{])|\$\{{)(?:{'|'.join(CHECKSUM_ARGS)})"
    r"(?:(?:\[[^]]*\])?\+?=|:=)"
)
# In a RUN with a check, these would turn a failed check into a green build.
SWALLOWS = re.compile(r"\|\|\s*(?:(?:/usr)?/bin/)?(?:true|:|exit\s+0)(?![\w-])")
URL = r"https?://[^\s\"']+"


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


def _runs() -> list[str]:
    return [i for i in _instructions() if re.match(r"RUN\s", i, re.I)]


def _chain(run: str) -> list[tuple[int, int, str, str | None]]:
    """The top-level commands of a shell-form RUN: (start, end, text, operator after).
    Operators inside quotes, `( )`, `{ }`, `$( )` and `${ }` don't split; a command's
    leading `then`/`else`/`do` is dropped, so `;` around it still breaks a chain."""
    body_start = len(run) - len(re.sub(r"^RUN\s+", "", run, flags=re.I))
    elements: list[tuple[int, int, str, str | None]] = []
    depth, quote, i, start = 0, "", body_start, body_start

    def close(end: int, op: str | None) -> None:
        # A leading `then`/`else`/`do` belongs to the `if`/`for` around the command.
        text = run[start:end]
        body = re.sub(r"^\s*(?:(?:then|else|do)\s+)*", "", text)
        elements.append((start + len(text) - len(body), end, body.strip(), op))

    while i < len(run):
        c = run[i]
        if quote:
            quote = "" if c == quote else quote
        elif c in "'\"":
            quote = c
        elif c in "({" or run.startswith(("$(", "${"), i):
            depth += 1
            i += 1 if c == "$" else 0
        elif c in ")}":
            depth -= 1
        elif depth == 0 and (op := re.match(r"&&|\|\||;|\||&", run[i:])):
            close(i, op.group(0))
            i += len(op.group(0))
            start = i
            continue
        i += 1
    close(len(run), None)
    return [e for e in elements if e[2]]


def _is_repo_config(command: str) -> bool:
    urls = re.findall(URL, command)
    return bool(urls) and all(url in REPO_CONFIG_URLS for url in urls)


def _unrecognised_mentions(run: str) -> list[str]:
    """Each command with a curl/wget word that is neither allowed nor a recognised
    download."""
    chain = _chain(run)
    bad = []
    for match in TOOL.finditer(run):
        element = next((e for e in chain if e[0] <= match.start() < e[1]), None)
        if element is None:
            bad.append(run)
            continue
        text, first = element[2], element[0] == match.start()
        if first and (DOWNLOAD.match(text) or _is_repo_config(text)):
            continue
        if any(p.match(text) for p in ALLOWED_MENTIONS):
            continue
        bad.append(text)
    return bad


def _downloads(run: str) -> list[int]:
    """Indexes in `_chain(run)` of the artifact downloads."""
    return [
        k
        for k, (_, _, text, _) in enumerate(_chain(run))
        if DOWNLOAD.match(text) and not _is_repo_config(text)
    ]


def _checked(check: re.Match) -> dict[str, str]:
    """Path -> build argument named in a check's expected lines."""
    directory, lines = check.group(1), check.group(2)
    pairs = re.findall(r"\$\{(\w+)\}\"?\s+\"?([^\s\"']+)", lines)
    return {
        (path if path.startswith("/") else f"{directory}/{path}"): variable
        for variable, path in pairs
    }


def _check_problems(run: str) -> list[str]:
    """Why `run` has a download that is not properly checked (empty when all are)."""
    chain = _chain(run)
    problems = [f"unrecognised curl/wget: {t}" for t in _unrecognised_mentions(run)]
    problems += [f"assigns {m.group(0)}" for m in ASSIGNS_CHECKSUM.finditer(run)]
    if "sha256sum" in run:
        problems += [
            f"swallows a failure: {m.group(0)}" for m in SWALLOWS.finditer(run)
        ]
    for k in _downloads(run):
        path = DOWNLOAD.match(chain[k][2]).group(1)  # type: ignore[union-attr]
        name = path.rsplit("/", 1)[-1]
        if path not in EXPECTED_CHECKSUM:
            problems.append(f"{path}: not in EXPECTED_CHECKSUM")
            continue
        if k > 0 and chain[k - 1][3] != "&&":
            problems.append(f"{path}: download not joined with && to what precedes it")
        for j in range(k + 1, len(chain)):
            if chain[j - 1][3] != "&&":
                problems.append(f"{path}: `{chain[j - 1][3]}` before the check")
                break
            check = CHECK.match(chain[j][2])
            if check and path in _checked(check):
                variable = _checked(check)[path]
                if variable != EXPECTED_CHECKSUM[path]:
                    problems.append(f"{path}: checked against ${{{variable}}}")
                # `&&` only, from the check to the file's first use (or the end)
                for u in range(j + 1, len(chain)):
                    if chain[u - 1][3] != "&&":
                        problems.append(f"{path}: `{chain[u - 1][3]}` after the check")
                        break
                    if re.search(
                        rf"(?<![\w.-]){re.escape(name)}(?![\w.-])", chain[u][2]
                    ):
                        break
                break
            if re.search(rf"(?<![\w.-]){re.escape(name)}(?![\w.-])", chain[j][2]):
                problems.append(
                    f"{path}: used before a SHA-256 check, or the check is not exact"
                )
                break
        else:
            problems.append(f"{path}: no SHA-256 check after the download")
    return problems


def test_downloads_found():
    # The Instant Client zip in system-base, lambda and azure; three jars in oracle-pki-builder.
    assert sum(len(_downloads(r)) for r in _runs()) == 6


@pytest.mark.parametrize(
    "run", [r for r in _runs() if TOOL.search(r)], ids=lambda r: r[:60]
)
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
        for _, _, command, _ in _chain(instruction):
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
    assert not [i for i in _instructions() if re.match(rf"ENV\s.*\b{arg}\b", i, re.I)]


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
ZIP_CHECK = (
    '(echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" | sha256sum -c --strict --quiet -'
    ' || { echo "ERROR: bad zip" >&2; exit 1; })'
)
GOOD_ZIP = (
    "RUN mkdir -p /opt/oracle"
    " && curl -fsSLo /tmp/${ORACLE_IC_ZIP} ${ORACLE_IC_URL}/${ORACLE_IC_ZIP}"
    f" && {ZIP_CHECK}"
    " && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle && rm /tmp/${ORACLE_IC_ZIP}"
)
GOOD_JARS = (
    "RUN M=https://repo1.maven.org/maven2"
    " && curl -fsSLo /opt/oracle-pki/lib/oraclepki.jar $M/a.jar"
    " && curl -fsSLo /opt/oracle-pki/lib/osdt_core.jar $M/b.jar"
    " && (cd /opt/oracle-pki/lib && printf '%s  %s\\n'"
    ' "${ORACLE_PKI_SHA256}" oraclepki.jar "${ORACLE_OSDT_CORE_SHA256}" osdt_core.jar'
    ' | sha256sum -c --strict --quiet - || { echo "ERROR: bad jar" >&2; exit 1; })'
)


@pytest.mark.parametrize(
    "run",
    [
        GOOD_JARS,
        GOOD_ZIP,
        # the same inside an `if` that decides whether the stage needs it
        GOOD_ZIP.replace("RUN mkdir", "RUN if grep -qx oracle /p; then mkdir") + "; fi",
        "RUN if a; then apt-get install -y gnupg curl; else apt-get install -y curl; fi",
        f"RUN if a; then curl {REPO_CONFIG_URLS[1]} | tee /etc/r.repo && dnf install -y x; fi",
    ],
)
def test_rules_accept_a_proper_check(run: str):
    assert _check_problems(run) == []


@pytest.mark.parametrize(
    "run",
    [
        # the check's result discarded, or the check not in the && chain
        GOOD_ZIP.replace(ZIP_CHECK, f"{ZIP_CHECK} || true"),
        GOOD_ZIP.replace(f"{ZIP_CHECK} &&", f"{ZIP_CHECK}; true &&"),
        GOOD_ZIP.replace(f"{ZIP_CHECK} &&", f"{ZIP_CHECK} ;"),
        GOOD_ZIP.replace(f"&& {ZIP_CHECK}", f"|| {ZIP_CHECK}"),
        GOOD_ZIP.replace(ZIP_CHECK, f"{ZIP_CHECK} | cat"),
        GOOD_ZIP.replace(ZIP_CHECK, f"{ZIP_CHECK} & true"),
        GOOD_ZIP.replace(ZIP_CHECK, f"if false; then {ZIP_CHECK}; fi"),
        # a later step that swallows a failed check before the file is used
        GOOD_ZIP.replace(f"{ZIP_CHECK} &&", f"{ZIP_CHECK} && echo ok || true &&"),
        GOOD_ZIP.replace(f"{ZIP_CHECK} &&", f"{ZIP_CHECK} && echo ok ;"),
        GOOD_ZIP.replace(f"{ZIP_CHECK} &&", f"{ZIP_CHECK} && true;"),
        # ... or after it, so a failed check still gives a green build
        GOOD_ZIP + " || true",
        GOOD_ZIP + " || :",
        GOOD_ZIP + " || exit 0",
        GOOD_JARS + " && rm -rf /tmp/x || true",
        # the check itself weakened
        GOOD_ZIP.replace(" --strict", ""),
        GOOD_ZIP.replace(" exit 1;", " true;"),
        GOOD_ZIP.replace(" --quiet -", " --quiet - || true"),
        GOOD_ZIP.replace("ORACLE_IC_SHA256}", "ORACLE_PKI_SHA256}"),
        GOOD_ZIP.replace(
            '"${ORACLE_IC_SHA256}  /tmp/', '"${ORACLE_IC_SHA256}  /var/cache/'
        ),
        GOOD_JARS.replace("(cd /opt/oracle-pki/lib", "(cd /opt/known-good"),
        GOOD_JARS.replace(' "${ORACLE_OSDT_CORE_SHA256}" osdt_core.jar', ""),
        GOOD_JARS.replace('"${ORACLE_OSDT_CORE_SHA256}" ', '"" '),
        GOOD_JARS.replace("ORACLE_OSDT_CORE_SHA256", "ORACLE_PKI_SHA256"),
        # the check's input edited so the pinned value is never compared
        GOOD_ZIP.replace('(echo "', '(true || echo "'),
        GOOD_ZIP.replace(
            '(echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" |',
            '(echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" >/dev/null;'
            " sha256sum /tmp/${ORACLE_IC_ZIP} |",
        ),
        GOOD_ZIP.replace(
            '(echo "',
            "(ORACLE_IC_SHA256=$(sha256sum /tmp/${ORACLE_IC_ZIP} | cut -c1-64);"
            ' echo "',
        ),
        GOOD_ZIP.replace('(echo "${ORACLE_IC_SHA256}', '(echo "${ORACLE_IC_SHA256:-0}'),
        GOOD_JARS.replace("printf '%s  %s\\n'", "printf '%s  %s\\n' $(true)"),
        # the pinned value reassigned in the RUN
        GOOD_ZIP.replace("RUN mkdir", "RUN ORACLE_IC_SHA256=$(cat /x) && mkdir"),
        GOOD_ZIP.replace("RUN mkdir", "RUN export ORACLE_IC_SHA256=0 && mkdir"),
        GOOD_JARS.replace("RUN M=", "RUN ORACLE_PKI_SHA256=0 M="),
        GOOD_ZIP.replace("RUN mkdir", "RUN : ${ORACLE_IC_SHA256:=0} && mkdir"),
        GOOD_ZIP.replace("RUN mkdir", "RUN : ${ORACLE_IC_SHA256=0} && mkdir"),
        # the file used before the check, or a download with no check
        GOOD_ZIP.replace(
            f"&& {ZIP_CHECK} && unzip -q /tmp/${{ORACLE_IC_ZIP}} -d /opt/oracle",
            f"&& unzip -q /tmp/${{ORACLE_IC_ZIP}} -d /opt/oracle && {ZIP_CHECK}",
        ),
        GOOD_ZIP + " && curl -fsSLo /tmp/extra.bin https://example.com/e",
        # curl/wget in forms the guard doesn't follow
        GOOD_ZIP + ' && curl -fsSL "https://example.com/x.tgz" -o /tmp/x.tgz',
        GOOD_ZIP + " && if true; then curl -fsSLo /tmp/x https://example.com/x; fi",
        GOOD_ZIP.replace(f" && {ZIP_CHECK}", f"; fi && if a; then {ZIP_CHECK}").replace(
            "RUN mkdir", "RUN if a; then mkdir"
        )
        + "; fi",
        GOOD_ZIP
        + " && for f in a b; do curl -fsSLo /tmp/$f https://example.com/$f; done",
        GOOD_ZIP + " && X=$(curl -fsSL https://example.com/x)",
        GOOD_ZIP + " && timeout 60 curl -fsSLo /tmp/x https://example.com/x",
        GOOD_ZIP + " && echo https://example.com/x | xargs curl -fsSLO",
        GOOD_ZIP + " && /usr/bin/curl -fsSLo /tmp/x https://example.com/x",
        GOOD_ZIP + ' && sh -c "curl -fsSLo /tmp/x https://example.com/x"',
        GOOD_ZIP + " && env A=1 wget -O /tmp/x https://example.com/x",
        GOOD_ZIP + " && apt-get install -y $(curl -fsSL https://example.com/pkgs)",
        GOOD_ZIP + ' && apt-get install -y foo "`curl -fsSL https://example.com/p`"',
        "RUN --mount=type=cache,target=/c curl -fsSLo /tmp/x https://example.com/x",
        'RUN ["curl", "-fsSLo", "/tmp/x", "https://example.com/x"]',
    ],
)
def test_rules_reject_a_weak_check(run: str):
    assert run != GOOD_ZIP and run != GOOD_JARS
    assert _check_problems(run), run


def test_heredoc_body_is_scanned(tmp_path, monkeypatch):
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(
        "FROM scratch AS s\nRUN <<EOF\nset -e\n"
        "curl -fsSLo /tmp/x.tgz https://example.com/x.tgz\nEOF\nRUN true\n"
    )
    monkeypatch.setattr(sys.modules[__name__], "DOCKERFILE", dockerfile)
    runs = _runs()
    assert len(runs) == 2 and _check_problems(runs[0]), runs


def test_repo_config_exemption_is_exact():
    sneaky = f"RUN curl -fsSLo /tmp/x.rpm {REPO_CONFIG_URLS[0]}/../../x.rpm"
    assert _check_problems(sneaky)
    assert not _check_problems(f"RUN curl -fsSL {REPO_CONFIG_URLS[0]} | gpg --dearmor")
