# Auditing an agent image you built

If you build the agent image yourself, you can list everything that went into it: the
files the build downloads, the system packages, and the Python packages. This page shows
how, with standard open-source tools that run outside the image. Nothing here adds a tool
to the image.

## What the build downloads, and how it is verified

Most of the image comes from the base image and from package repositories, through `apt`,
`dnf` and `pip`. Those package managers check what they install against their repositories'
own metadata and signing keys.

The build also downloads these files directly. Each is checked against a SHA-256 pinned in
the `Dockerfile`, and the build fails if a file does not match:

| File | Source | Build argument with its SHA-256 | Stages |
|---|---|---|---|
| Oracle Instant Client Basic zip (`ORACLE_IC_ZIP`) | `download.oracle.com` | `ORACLE_IC_SHA256` | `system-base`, `lambda`, `azure` |
| `oraclepki` jar (`ORACLE_PKI_VERSION`) | Maven Central | `ORACLE_PKI_SHA256` | `oracle-pki-builder` |
| `osdt_core` jar (`ORACLE_OSDT_VERSION`) | Maven Central | `ORACLE_OSDT_CORE_SHA256` | `oracle-pki-builder` |
| `osdt_cert` jar (`ORACLE_OSDT_VERSION`) | Maven Central | `ORACLE_OSDT_CERT_SHA256` | `oracle-pki-builder` |

A mismatch stops the build with an error such as
`ERROR: instantclient-basic-linux.x64-23.8.0.25.04.zip does not match ORACLE_IC_SHA256`.
If you override a version with `--build-arg`, override its SHA-256 too. You can check a
pinned value yourself: download the same file, run `sha256sum` on it, and compare with
the publisher (Maven Central publishes a `.sha1` and a signed `.asc` next to each jar).

The build also fetches Microsoft's package signing key and repository definition, which
`apt`/`dnf` then use to verify the SQL Server ODBC driver packages.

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
