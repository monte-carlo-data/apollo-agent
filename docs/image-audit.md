# Auditing an agent image you built

If you build the agent image yourself, you can list everything that went into it: the
files the build downloads, the system packages, and the Python packages. This page shows
how, with standard open-source tools that run outside the image. Nothing here adds a tool
to the image.

## What the build downloads, and how it is verified

### Files checked against a pinned SHA-256

The build downloads these files directly. Each is checked against a SHA-256 pinned in the
`Dockerfile`, and the build fails if a file does not match:

| File | Source | Build argument with its SHA-256 | Stages |
|---|---|---|---|
| Oracle Instant Client Basic zip (`ORACLE_IC_ZIP`) | `download.oracle.com` | `ORACLE_IC_SHA256` | `system-base`, `lambda`, `azure` |
| `oraclepki` jar (`ORACLE_PKI_VERSION`) | Maven Central | `ORACLE_PKI_SHA256` | `oracle-pki-builder` |
| `osdt_core` jar (`ORACLE_OSDT_VERSION`) | Maven Central | `ORACLE_OSDT_CORE_SHA256` | `oracle-pki-builder` |
| `osdt_cert` jar (`ORACLE_OSDT_VERSION`) | Maven Central | `ORACLE_OSDT_CERT_SHA256` | `oracle-pki-builder` |

A mismatch stops the build with an error such as
`ERROR: instantclient-basic-linux.x64-23.8.0.25.04.zip does not match ORACLE_IC_SHA256`.
An empty or malformed SHA-256 also stops it. If you override a version with `--build-arg`,
override its SHA-256 too, with the SHA-256 of the new file: download it, run `sha256sum`
on it, and compare with what the publisher shows. Maven Central publishes a `.sha1` (not a
SHA-256) and a signed `.asc` next to each jar; use them to confirm the file is the
published one before you hash it.

`tests/test_dockerfile_downloads.py` guards this. Every `curl` or `wget` in a `RUN` must
either be a download of the form `curl -fsSLo <file> <url>` followed by a
`sha256sum -c --strict` check of that file against its own pinned build argument that
stops the build on a mismatch, written exactly in the form the `Dockerfile` uses, with only
`&&` between the download, the check and the file's first use, and no `|| true`, `|| :` or
`|| exit 0` anywhere in that `RUN`; or be one of a few
listed uses that download no artifact (installing or removing the `curl` package, checking
whether the binary is there, fetching the two Microsoft repository files listed below). Any other
`curl` or `wget`, in any form, fails the test. It also fails on an install or `git clone`
from a URL, `ADD <url>`, and `COPY --from=<image>`. It is a check on the `Dockerfile` text,
not a shell parser, and cannot see downloads made by other tools, such as a Python
one-liner, a script copied into the image, or a package manager pointed at a new
repository. A `RUN` that assigns a checksum build argument with `=` also fails it. The
test guards against accidental edits. It does not try to stop a deliberate bypass, such as
setting the variable another way (`read`, `for`), redefining `sha256sum` as a shell
function, or replacing the file after the check: code review covers those.

### Everything else

The rest of the image comes from base images and package managers, which verify what they
install to different degrees:

| Source | How it is verified | Not pinned |
|---|---|---|
| Base images (`FROM`) | Pulled by tag: `amazoncorretto:21-al2023`, `python:<version>-slim`, `public.ecr.aws/lambda/python:3.13`, `mcr.microsoft.com/azure-functions/python:4-python3.14`. | Not pinned by digest, so a tag can point at a newer image on a later build. |
| `apt` (Debian/Ubuntu stages) | Checks repository metadata against the repository's signing key, and each package against that metadata. Debian and Ubuntu keys come with the base image. | The Microsoft signing key (`packages.microsoft.com/keys/microsoft.asc`, for the SQL Server ODBC driver) is downloaded at build time and not pinned. Package versions are mostly not pinned. |
| `dnf` (`lambda`, `oracle-pki-builder`) | Checks packages against the repository's signing key (`gpgcheck`). Amazon Linux keys come with the base image. | The Microsoft repository file (`packages.microsoft.com/config/rhel/7/prod.repo`) is downloaded at build time and not pinned; it names the key dnf then fetches from the same host. Package versions are mostly not pinned. |
| `pip` | Downloads over TLS from PyPI. Versions are pinned (`==`) in the `requirements*.txt` files the target installs. No signature or hash is checked: the files have no `--hash` lines. | `agent-base` is installed from its git repository at a tag, not a commit. A few tooling installs are unpinned (`pip`, `setuptools`, `urllib3` upgrades, and `gunicorn>=...` in `azure`). |

## Produce an SBOM

A software bill of materials (SBOM) lists every package in an image with its version. This
example uses [Syft](https://github.com/anchore/syft), an open-source SBOM generator; other
tools such as [Trivy](https://github.com/aquasecurity/trivy) work the same way.

Install Syft on your workstation or CI runner (see its README), then point it at the image
you built:

```bash
docker build --platform linux/amd64 --target generic -t my-agent:local .
syft scan docker:my-agent:local -o spdx-json=agent-sbom.spdx.json
```

Use `-o cyclonedx-json=agent-sbom.cdx.json` for CycloneDX, or `-o table` for a quick look
in the terminal. Syft reads the image layers without running the image, and lists both
the system packages (except in `lambda`, see below) and the Python packages.

Docker can also attach an SBOM attestation when it builds the image
(`docker buildx build --sbom=true ...`), if you push to a registry that stores
attestations.

## List the packages yourself

These commands run inside the image, with the image's own tools, and need no network.
Which commands apply depends on the target you built.

### System packages

`generic`, `aws_proxied`, `cloudrun` and `azure` are Debian or Ubuntu based:

```bash
docker run --rm --entrypoint dpkg-query my-agent:local -W -f '${Package}\t${Version}\n'
```

`lambda` is Amazon Linux 2023 based. Its build deletes the RPM database
(`/var/lib/rpm/rpmdb.sqlite*`) near the end, so neither `rpm -qa` nor an SBOM tool can
list its system packages. To list them, build a copy of the image without the
`RUN rm -rf /var/lib/rpm/rpmdb.sqlite*` line, then run:

```bash
docker run --rm --entrypoint rpm my-agent:local -qa --qf '%{NAME}\t%{VERSION}-%{RELEASE}\n'
```

### Python packages

The agent's Python packages live in a different directory in each target:

| Target | Directory |
|---|---|
| `generic`, `aws_proxied`, `cloudrun` | `/app/.venv` (a virtual environment) |
| `lambda` | `/var/task` |
| `azure` | `/home/site/wwwroot/.python_packages/lib/site-packages` |

```bash
# generic, aws_proxied, cloudrun
docker run --rm --entrypoint /app/.venv/bin/python my-agent:local -m pip list
# lambda
docker run --rm --entrypoint python my-agent:local -m pip list --path /var/task
# azure
docker run --rm --entrypoint python my-agent:local \
  -m pip list --path /home/site/wwwroot/.python_packages/lib/site-packages
```

Add `--format=freeze` to get `name==version` lines you can compare with the
`requirements*.txt` files the target installs.

### Files the build downloaded

```bash
docker run --rm --entrypoint sh my-agent:local -c \
  'ls -l /opt/oracle/instantclient/ && sha256sum /opt/oracle-pki/lib/*.jar'
```
