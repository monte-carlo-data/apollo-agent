# Oracle Instant Client (Basic) — native libraries oracledb needs for "thick"
# mode, which some Oracle configurations require (e.g. servers that only expose
# the legacy password verifier that thin mode can't authenticate with).
ARG ORACLE_IC_ZIP=instantclient-basic-linux.x64-23.8.0.25.04.zip
ARG ORACLE_IC_URL=https://download.oracle.com/otn_software/linux/instantclient/2380000
# SHA-256 of ORACLE_IC_ZIP; the build checks it before unzipping and fails on a
# mismatch. Change it together with ORACLE_IC_ZIP/ORACLE_IC_URL: download the new
# zip, run `sha256sum` on it, and compare its size and checksum with Oracle's
# download page.
ARG ORACLE_IC_SHA256=b0f9b427e6571e85323234c17be9e5cff34cf31ae98b8f769f3d46a7bcfe2c0f

# Oracle wallet tooling (orapki) for thick-mode TLS. Thick mode validates the
# server certificate against an Oracle wallet (cwallet.sso), and only Oracle's
# orapki tool can produce one that is trusted — a Python-built PKCS#12 is opened
# but never honored as a trust anchor. orapki is a Java tool, so build a stripped,
# minimal JRE (java.base + java.naming + jdk.crypto.ec) and fetch the oraclepki
# jars once here, then copy the ~55MB result into each runtime stage. Built on
# Amazon Linux 2023 (glibc 2.34 — the oldest of our runtime bases) so the runtime
# is forward-compatible with the newer-glibc Debian stages. osdt_core/osdt_cert
# are not published at the Instant Client version, so they are pinned separately.
# SHA-256 of each jar; the build checks them after download and fails on a mismatch.
# Change each together with its version below: download the new jar, run
# `sha256sum` on it, and cross-check with Maven Central's .sha1 and .asc files.
ARG ORACLE_PKI_SHA256=8e6f30ab21706feff5a0468ac6327d21bcd3d13d5b192fd8b78c8ce38a2126d6
ARG ORACLE_OSDT_CORE_SHA256=df4576f0c243b754725b781cce329fae48b83887c1c422ca3fce494228f11371
ARG ORACLE_OSDT_CERT_SHA256=06ce7a9456e6d8e206779f4fab5c089e0bc2221ae6090b227b82474d1d3d0787
ARG ORACLE_PKI_VERSION=23.8.0.25.04
ARG ORACLE_OSDT_VERSION=21.11.0.0

# MCD_INTEGRATIONS: the integrations whose Python packages an image ships. `all` (the
# default) builds the full image. A comma-separated list of integration names from
# apollo/integrations/integrations.toml (e.g. `snowflake,postgres`) builds a custom image
# with core plus those integrations only, at the versions pinned in requirements.txt. Such an
# image refuses the other integrations' connections and remote upgrades, and has only the
# system packages core and those integrations need (the `system_packages` of the manifest):
# no ODBC driver, Oracle Instant Client or Kerberos tools unless an integration it lists uses
# them. See docs/custom-images.md.
ARG MCD_INTEGRATIONS=all
# MCD_CLOUD: the cloud a custom proxied image runs on, `aws`, `gcp`, `azure` or `none`: the
# image ships that cloud's SDKs only (requirements/cloud-<name>.in; aws needs none, boto3 is
# core) and refuses the other clouds' credential backends and storage types. Required for the
# proxied target with a selection, refused anywhere else: the other targets' cloud follows the
# target (lambda and aws_proxied: aws, cloudrun: gcp, azure: azure), and a full image
# (MCD_INTEGRATIONS=all) has every cloud. See docs/custom-images.md.
ARG MCD_CLOUD=""
FROM amazoncorretto:21-al2023 AS oracle-pki-builder
ARG ORACLE_PKI_VERSION
ARG ORACLE_OSDT_VERSION
ARG ORACLE_PKI_SHA256
ARG ORACLE_OSDT_CORE_SHA256
ARG ORACLE_OSDT_CERT_SHA256
RUN dnf install -y binutils \
    && jlink --add-modules java.base,java.naming,jdk.crypto.ec \
         --strip-debug --no-header-files --no-man-pages --output /opt/oracle-pki/jre \
    && mkdir -p /opt/oracle-pki/lib \
    && M=https://repo1.maven.org/maven2/com/oracle/database/security \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /opt/oracle-pki/lib/oraclepki.jar $M/oraclepki/${ORACLE_PKI_VERSION}/oraclepki-${ORACLE_PKI_VERSION}.jar \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /opt/oracle-pki/lib/osdt_core.jar $M/osdt_core/${ORACLE_OSDT_VERSION}/osdt_core-${ORACLE_OSDT_VERSION}.jar \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /opt/oracle-pki/lib/osdt_cert.jar $M/osdt_cert/${ORACLE_OSDT_VERSION}/osdt_cert-${ORACLE_OSDT_VERSION}.jar \
    && (cd /opt/oracle-pki/lib && printf '%s  %s\n' \
          "${ORACLE_PKI_SHA256}" oraclepki.jar \
          "${ORACLE_OSDT_CORE_SHA256}" osdt_core.jar \
          "${ORACLE_OSDT_CERT_SHA256}" osdt_cert.jar | sha256sum -c --strict --quiet - \
        || { echo "ERROR: an Oracle jar does not match its pinned SHA-256, see ORACLE_*_SHA256" >&2; exit 1; })

# oracle-pki — just /opt/oracle-pki, published multi-arch as `<version>-oracle-pki`
# for images that copy it in (e.g. data-collector's arm64 CaaS image), since
# system-base is amd64-only.
FROM scratch AS oracle-pki
COPY --from=oracle-pki-builder /opt/oracle-pki /opt/oracle-pki

# integration-selection — validates MCD_INTEGRATIONS (an empty value or an unknown name
# fails the build here) and writes what the image stages copy, under /out:
#   requirements.txt  requirements.txt itself for `all`; for a selection, its locked subset
#                     for core plus those integrations (scripts/select_requirements.py)
#   marker/           empty for `all`; for a selection, `custom_build` with the canonical
#                     names, copied into apollo/agent/ (the agent's custom build marker)
#   clouds/<target>/  per target cloud (aws, gcp, azure) and `proxied` (MCD_CLOUD): the
#                     locked packages that cloud's SDKs add (requirements.txt; none for `all`,
#                     which already has every cloud) and marker/, which for a selection holds
#                     `custom_build_cloud` with the cloud's name
#   system-packages   the manifest's system pieces to install, one name per line: core's and the
#                     selected integrations' (every one for `all`)
# Nothing from this stage ships except requirements.txt and the marker. The system install
# steps below bind-mount system-packages alone at /tmp/build/system-packages (RUN --mount: the
# file never lands in a layer, and a requirements change doesn't rebuild those steps) and run
# only when `grep -qx <piece> /tmp/build/system-packages` finds their piece.
FROM python:3.13.18-slim AS integration-selection
ARG MCD_INTEGRATIONS
ARG MCD_CLOUD
COPY requirements.txt /src/requirements.txt
COPY apollo/integrations/integrations.toml /src/apollo/integrations/integrations.toml
COPY scripts/select_requirements.py scripts/select_integrations.py /src/scripts/
# A selection also needs a release code_version and build_number (the version file every target
# writes): Monte Carlo decides what an agent supports from its build number, and the defaults
# below read as the oldest agent. Checked here once for every target; `all` keeps the defaults.
ARG code_version="local"
ARG build_number="0"
RUN python /src/scripts/select_integrations.py "$MCD_INTEGRATIONS" --out /out \
    --cloud "$MCD_CLOUD" --code-version "$code_version" --build-number "$build_number"

# system-base — system-level dependencies only (apt packages, no venv).
# Published as `<version>-system-base` so downstream consumers (e.g. hermes-agent)
# can build their own venv against the same native libs without inheriting
# apollo's pip-installed dependencies. Built with MCD_INTEGRATIONS=all (the default) it has
# every integration's system packages; with a selection, only those of core and the selection.
# 3.13.18 is the first 3.13 release that fixes all of the interpreter CVEs
# scanners report against 3.13.14, including CVE-2026-115557 (ssl
# compromised-certificate denylist) and CVE-2026-114583 (tarfile filter bypass),
# which 3.13.16 does not.
FROM python:3.13.18-slim AS system-base

ENV APP_HOME=/app
WORKDIR $APP_HOME

# Refresh apt index and upgrade base-image packages so OS-level security fixes
# (glibc, openssh, nghttp2, etc.) land on every rebuild rather than waiting for
# the upstream python:3.13.18-slim tag to be republished.
RUN apt-get update && apt-get upgrade -y
# The interpreter's own pip (/usr/local) lags the base image tag; scanners flag it
# even though the venvs below get their own upgraded pip. Drop its vendored SBOM
# like the other stages do, or Scout flags pip's bundled deps.
RUN pip install --no-cache-dir -U pip \
    && rm -f /usr/local/lib/python*/site-packages/pip/_vendor/bom.cdx.json
# install git as we need it for the direct oscrypto dependency
# this is a temporary workaround and it should be removed once we update oscrypto to 1.3.1+
# see: https://community.snowflake.com/s/article/Python-Connector-fails-to-connect-with-LibraryNotFoundError-Error-detecting-the-version-of-libcrypto
RUN apt-get install -y --no-install-recommends git
# install libcrypt1 for IBM DB2 ibm-db package compatibility (provides libcrypt.so.1)
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx libcrypt /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends libcrypt1; fi
# openssh-client required by git client. --no-install-recommends keeps out xauth,
# which is only for X11 forwarding and drags in libX11 and its unfixed CVEs.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx openssh-client /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends openssh-client; fi
# Azure database clients uses pyodbc which requires unixODBC and 'ODBC Driver 17 for SQL Server'
# ODBC Driver 17's latest release was April, 2024. To patch vulnerabilities raised since then,
# we have to apt-get those specific versions. ACCEPT_EULA=Y accepts Microsoft's licence terms
# for the driver, so it is set here only: an image without the driver accepts nothing.
# curl (core) downloads the Microsoft key and the Oracle client and stays in the image (see the
# build-tooling purge); it is installed in the same transaction as the repository tools.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx msodbcsql17 /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends gnupg gnupg2 gnupg1 curl apt-transport-https; \
    else apt-get install -y --no-install-recommends curl; fi
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx msodbcsql17 /tmp/build/system-packages; then \
    install -m 0755 -d /etc/apt/keyrings \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /etc/apt/keyrings/microsoft.gpg \
    && chmod a+r /etc/apt/keyrings/microsoft.gpg \
    && echo "deb [arch=amd64,arm64 signed-by=/etc/apt/keyrings/microsoft.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y msodbcsql17 unixodbc unixodbc-dev; fi

# krb5-user provides kinit, which SQL Server Windows Authentication needs on the password
# credential form -- there is no library auto-acquire for a stored password. The keytab
# form does not need it (GSSAPI acquires in-process via KRB5_CLIENT_KTNAME), and the
# GSSAPI libraries themselves already arrive as an msodbcsql17 dependency.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx kerberos /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends krb5-user; fi

# Oracle Instant Client for thick mode. libaio is a runtime dependency; on Debian
# trixie the time_t transition renamed libaio1 -> libaio1t64 (shipping
# libaio.so.1t64), so add the libaio.so.1 symlink the Oracle libs link against.
ARG ORACLE_IC_ZIP
ARG ORACLE_IC_SHA256
ARG ORACLE_IC_URL
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx oracle-instant-client /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends unzip \
    && (apt-get install -y --no-install-recommends libaio1t64 \
        || apt-get install -y --no-install-recommends libaio1) \
    && if [ ! -e /usr/lib/x86_64-linux-gnu/libaio.so.1 ]; then \
         ln -s libaio.so.1t64 /usr/lib/x86_64-linux-gnu/libaio.so.1; fi \
    && mkdir -p /opt/oracle \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /tmp/${ORACLE_IC_ZIP} ${ORACLE_IC_URL}/${ORACLE_IC_ZIP} \
    && (echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" | sha256sum -c --strict --quiet - \
        || { echo "ERROR: ${ORACLE_IC_ZIP} does not match ORACLE_IC_SHA256" >&2; exit 1; }) \
    && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle \
    && rm /tmp/${ORACLE_IC_ZIP} \
    && ln -s /opt/oracle/instantclient_* /opt/oracle/instantclient \
    && echo /opt/oracle/instantclient > /etc/ld.so.conf.d/oracle-instantclient.conf \
    && ldconfig; fi

# orapki + minimal JRE for building thick-mode TLS wallets (see oracle-pki-builder). Copied
# with cp -a rather than COPY so that it can be left out; same files, modes and owners.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    --mount=type=bind,from=oracle-pki-builder,source=/opt/oracle-pki,target=/tmp/oracle-pki \
    if grep -qx oracle-pki /tmp/build/system-packages; then \
    mkdir -p /opt && cp -a /tmp/oracle-pki /opt/oracle-pki; fi

# VULN-1654: jq <= 1.7.1 has a heap-buffer-overflow; Debian bookworm only ships
# 1.6.x with no patched backport, so apt-get upgrade cannot reach 1.8.0. Remove
# it — no runtime stage uses jq (only README examples and CircleCI CI scripts do).
RUN apt-get purge -y jq || true

# VULN-2560 (CVE-2026-111497): fixed in trixie-security libbrotli1 1.1.0-2+deb13u1.
RUN apt-get update \
    && apt-get install -y --only-upgrade libbrotli1 \
    && if dpkg -s libbrotli1 >/dev/null 2>&1; then \
         dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libbrotli1)" ge 1.1.0-2+deb13u1; fi

# Build-only tooling. GnuPG imported the Microsoft package-signing key above and
# unzip extracted the Oracle client; nothing runs either at runtime, and apt keeps
# verifying repository signatures with sqv. They carry unfixed distro CVEs, so
# remove them. curl stays: the generic agent's docs tell operators to
# `kubectl exec … curl` the health endpoints, and git still needs libcurl.
# The checks at the end follow the image's system packages (see integration-selection); the
# first one makes sure the list was read (it always has core's git), so that a missing list
# fails the build instead of skipping every install.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    pkgs=""; \
    for p in gnupg gnupg2 gnupg1 gnupg-l10n gnupg-utils gpg gpg-agent gpg-wks-client \
             gpgsm gpgconf dirmngr keyboxd pinentry-curses unzip apt-transport-https; do \
        dpkg -s "$p" >/dev/null 2>&1 && pkgs="$pkgs $p"; \
    done; \
    if [ -n "$pkgs" ]; then apt-get purge -y --auto-remove $pkgs; fi \
    && grep -Fqx git /tmp/build/system-packages \
    && command -v git && command -v curl && { command -v sqv || command -v gpgv; } \
    && { ! grep -qx openssh-client /tmp/build/system-packages || command -v ssh; } \
    && { ! grep -qx kerberos /tmp/build/system-packages || command -v kinit; } \
    && { ! grep -qx msodbcsql17 /tmp/build/system-packages || test -e /opt/microsoft/msodbcsql17; }

# Strip setuid/setgid bits. The agent never calls su, mount, passwd, ksu or
# ssh-keysign, and with the bits set they are the only way code running as the
# agent user could become root inside the container. Kubernetes deployments
# already block this (allowPrivilegeEscalation: false); Docker Compose and other
# runtimes may not.
RUN find / -xdev -type f -perm /6000 -exec chmod ug-s {} + \
    && test -z "$(find / -xdev -type f -perm /6000)"

# clean up all unused libraries
RUN apt-get autoremove -y && apt-get clean && rm -rf /var/lib/apt/lists/*

# base — apollo runtime: venv + apollo's Python deps + apollo source.
# All apollo target stages (aws_proxied, cloudrun, proxied, tests) extend this.
FROM system-base AS base

# Web server env var configuration
ENV GUNICORN_WORKERS=5
ENV GUNICORN_THREADS=8
ENV GUNICORN_TIMEOUT=0

# Allow statements and log messages to immediately appear in the logs
ENV PYTHONUNBUFFERED=True

ENV VENV_DIR=.venv

# Create the non-root user up front and own the app dir, so every file created
# below (venv, pip-installed packages, copied source) is owned by mcdagent
# from the start. This avoids a final `chown -R` that would otherwise duplicate
# the entire venv into a new layer just to flip ownership metadata.
# Not added in system-base because hermes-agent extends that stage and creates
# its own mcdagent user; duplicating it here would conflict.
RUN groupadd --gid 1000 mcdagent \
    && useradd --uid 1000 --gid mcdagent --no-create-home --home-dir $APP_HOME --shell /usr/sbin/nologin mcdagent \
    && chown mcdagent:mcdagent $APP_HOME

USER mcdagent

# requirements.txt as is for MCD_INTEGRATIONS=all, the selection's subset otherwise.
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/requirements.txt ./
ARG MCD_INTEGRATIONS

# Everything below runs in one RUN so the deleted files never land in any layer:
# Scout indexes each layer, not just the final filesystem.
# - VULN-423: upgrade the venv's pip and setuptools.
# - pip's vendored SBOM (_vendor/bom.cdx.json) lists pip-internal deps (setuptools,
#   msgpack) that Scout reports as image CVEs, though they're never imported.
# - VULN-1818 (GHSA-vgq5-9859-3mmw): setuptools vendors wheel 0.46.3, vulnerable
#   to the `wheel convert` path traversal (fixed in 0.48.0), and pins what it
#   vendors. Nothing here builds wheels, so drop it, code included.
# - AIKIDO-2026-777134: setuptools also vendors platformdirs 4.4.0 (fixed in
#   4.14.0). Nothing in setuptools imports it; our own copy is pinned. The `ls`
#   fails the build if a setuptools bump moves it.
# - Secret scanners flag the public test keys in pycryptodome's self-tests as HIGH
#   "private key" findings, and pandas'/impyla's test URLs and tokens as
#   credentials. None of these suites run here.
# - A selection's subset (scripts/select_integrations.py; its first line names the selection)
#   installs with --no-deps and is checked with `pip check`: a subset missing a dependency fails
#   the build instead of pulling it unpinned from the index. The full lock installs as before.
RUN python -m venv $VENV_DIR \
    && . $VENV_DIR/bin/activate \
    && if grep -q '^# Locked requirements for MCD_INTEGRATIONS=' requirements.txt; then SUBSET=1; else SUBSET=; fi \
    && pip install --no-cache-dir ${SUBSET:+--no-deps} -r requirements.txt \
    && if [ -n "$SUBSET" ]; then pip check --disable-pip-version-check; fi \
    && pip install --no-cache-dir -U pip setuptools \
    && ls -d $VENV_DIR/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info \
    && rm -rf $VENV_DIR/lib/python*/site-packages/pip/_vendor/bom.cdx.json \
              $VENV_DIR/lib/python*/site-packages/setuptools/_vendor/wheel \
              $VENV_DIR/lib/python*/site-packages/setuptools/_vendor/wheel-*.dist-info \
              $VENV_DIR/lib/python*/site-packages/setuptools/_vendor/platformdirs \
              $VENV_DIR/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info \
              $VENV_DIR/lib/python*/site-packages/Crypto/SelfTest \
              $VENV_DIR/lib/python*/site-packages/pandas/tests \
              $VENV_DIR/lib/python*/site-packages/impala/tests \
    # teradatasql bundles its Go driver for every OS/CPU (Windows, macOS, AIX, POWER,
    # 32-bit, ARM) but loads only the one for the running platform: teradatasql.so,
    # or teradatasql.fips.so on FIPS hosts (see teradatasql/__init__.py). Scanners
    # flag the vendored Go modules in every copy, so keep only the native ones. An image
    # built without Teradata (MCD_INTEGRATIONS) has no driver to trim; a full one must have it.
    && TD=$(echo $VENV_DIR/lib/python*/site-packages/teradatasql) \
    && if [ -d "$TD" ] || [ -z "$SUBSET" ]; then \
         rm -f $TD/*.dll $TD/*.dylib $TD/teradatasql.aix.so $TD/teradatasql.power.so $TD/teradatasql.x86.so \
         && if [ "$(uname -m)" = x86_64 ]; then \
              rm -f $TD/teradatasql.arm.so $TD/teradatasql.arm.fips.so && test -f $TD/teradatasql.so; fi; fi

# copy sources in the last step so we don't install python libraries due to a change in source code
COPY --chown=mcdagent:mcdagent apollo/ ./apollo
# The custom build marker, for a selection only (see integration-selection), and the
# selection itself, which the agent reads at run time to refuse the other integrations.
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/marker/ ./apollo/agent/
ENV MCD_INTEGRATIONS=$MCD_INTEGRATIONS

ARG code_version="local"
ARG build_number="0"
RUN echo $code_version,$build_number > ./apollo/agent/version

FROM base AS tests

COPY --chown=mcdagent:mcdagent requirements-dev.txt ./
COPY --chown=mcdagent:mcdagent requirements-cloudrun.txt ./
COPY --chown=mcdagent:mcdagent requirements-azure.txt ./
RUN . $VENV_DIR/bin/activate \
    && pip install --no-cache-dir \
    -r requirements-dev.txt \
    -r requirements-cloudrun.txt \
    -r requirements-azure.txt

COPY --chown=mcdagent:mcdagent tests ./tests
ARG CACHEBUST=1
RUN . $VENV_DIR/bin/activate && \
    PYTHONPATH=. pytest tests

# The cloud's SDKs, for a custom image: proxied takes MCD_CLOUD (see integration-selection;
# a selection without it fails here), aws_proxied is aws. Comment lines only for a full image,
# whose requirements.txt has every cloud: nothing to install. --no-deps and `pip check`, as in
# the base stage. The cloud marker joins the custom build marker.
FROM base AS proxied

RUN --mount=type=bind,from=integration-selection,source=/out/clouds/proxied,target=/tmp/build/cloud \
    if [ -e /tmp/build/cloud/missing ]; then cat /tmp/build/cloud/missing >&2; exit 1; fi \
    && if grep -q '^[^#]' /tmp/build/cloud/requirements.txt; then \
         . $VENV_DIR/bin/activate \
         && pip install --no-cache-dir --no-deps -r /tmp/build/cloud/requirements.txt \
         && pip check --disable-pip-version-check; fi
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/clouds/proxied/marker/ ./apollo/agent/

CMD . $VENV_DIR/bin/activate \
    && gunicorn --bind :$PORT --workers $GUNICORN_WORKERS --threads $GUNICORN_THREADS --timeout $GUNICORN_TIMEOUT apollo.interfaces.generic.main:app

# `generic`, the old name of the proxied target: `--target generic` still builds the same image.
FROM proxied AS generic

FROM base AS aws_proxied

ARG MCD_CLOUD
RUN --mount=type=bind,from=integration-selection,source=/out/clouds/aws,target=/tmp/build/cloud \
    if [ -n "$MCD_CLOUD" ]; then echo "MCD_CLOUD is for the proxied target only: aws_proxied runs on aws" >&2; exit 1; fi \
    && if grep -q '^[^#]' /tmp/build/cloud/requirements.txt; then \
         . $VENV_DIR/bin/activate \
         && pip install --no-cache-dir --no-deps -r /tmp/build/cloud/requirements.txt \
         && pip check --disable-pip-version-check; fi
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/clouds/aws/marker/ ./apollo/agent/

CMD . $VENV_DIR/bin/activate \
    && gunicorn --bind :$PORT --workers $GUNICORN_WORKERS --threads $GUNICORN_THREADS --timeout $GUNICORN_TIMEOUT apollo.interfaces.aws.main:app

FROM base AS cloudrun

COPY --chown=mcdagent:mcdagent requirements-cloudrun.txt ./
# requirements-cloudrun.txt is a full pip-compile closure of its own. On a selection's subset it
# installs with --no-deps, with the GCP SDKs a custom image adds (clouds/gcp, see
# integration-selection; comment lines only for a full image), and the venv is checked with
# `pip check`, as in the base stage.
ARG MCD_CLOUD
RUN --mount=type=bind,from=integration-selection,source=/out/clouds/gcp,target=/tmp/build/cloud \
    if [ -n "$MCD_CLOUD" ]; then echo "MCD_CLOUD is for the proxied target only: cloudrun runs on gcp" >&2; exit 1; fi \
    && . $VENV_DIR/bin/activate \
    && if grep -q '^# Locked requirements for MCD_INTEGRATIONS=' requirements.txt; then SUBSET=1; else SUBSET=; fi \
    && pip install --no-cache-dir ${SUBSET:+--no-deps} -r requirements-cloudrun.txt \
       -r /tmp/build/cloud/requirements.txt \
    && if [ -n "$SUBSET" ]; then pip check --disable-pip-version-check; fi
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/clouds/gcp/marker/ ./apollo/agent/

CMD . $VENV_DIR/bin/activate && \
    gunicorn --timeout 930 --bind :$PORT apollo.interfaces.cloudrun.main:app

FROM public.ecr.aws/lambda/python:3.13 AS lambda-builder

# VULN-2471: move to the latest AL2023 release (see the `lambda` stage below) so
# this stage stays consistent with the shipped image and nothing copied out of it
# can bring back packages from the base image's stale release snapshot.
RUN dnf -y upgrade --releasever=latest
# install git as we need it for the direct oscrypto dependency
RUN dnf install git -y
# install libxcrypt-compat for IBM DB2 ibm-db package compatibility (requires libcrypt.so.1)
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx libcrypt /tmp/build/system-packages; then \
    dnf install -y libxcrypt-compat; fi

# requirements.txt or the selection's subset, see the base stage.
COPY --from=integration-selection /out/requirements.txt ./
COPY requirements-lambda.txt ./
# A selection's subset: --no-deps and `pip check`, see the base stage. With the AWS SDKs a
# custom image adds (clouds/aws, see integration-selection): none, boto3 is core.
ARG MCD_CLOUD
RUN --mount=type=bind,from=integration-selection,source=/out/clouds/aws,target=/tmp/build/cloud \
    if [ -n "$MCD_CLOUD" ]; then echo "MCD_CLOUD is for the proxied target only: lambda runs on aws" >&2; exit 1; fi \
    && if grep -q '^# Locked requirements for MCD_INTEGRATIONS=' requirements.txt; then SUBSET=1; else SUBSET=; fi \
    && pip install --no-cache-dir --target "${LAMBDA_TASK_ROOT}" ${SUBSET:+--no-deps} \
    -r requirements.txt \
    -r requirements-lambda.txt \
    -r /tmp/build/cloud/requirements.txt \
    # `pip check` from a throwaway venv, so only these packages count (see the azure stage).
    && if [ -n "$SUBSET" ]; then \
         python -m venv /tmp/pip-check \
         && PYTHONPATH="${LAMBDA_TASK_ROOT}" \
            /tmp/pip-check/bin/python -m pip check --disable-pip-version-check \
         && rm -rf /tmp/pip-check; fi \
    # Bundled test suites with fake keys and credentials, see the base stage.
    && rm -rf "${LAMBDA_TASK_ROOT}/Crypto/SelfTest" "${LAMBDA_TASK_ROOT}/pandas/tests" \
              "${LAMBDA_TASK_ROOT}/impala/tests"

FROM public.ecr.aws/lambda/python:3.13 AS lambda

# Create non-root user up front so the cross-stage COPY below can use --chown
# and so the final container runs as mcdagent. The Amazon Linux 2023 minimal
# rootfs that backs the Lambda base image doesn't ship shadow-utils
# (no `useradd`/`groupadd`); editing /etc/passwd and /etc/group directly
# avoids installing an extra package for one-time user registration.
RUN echo "mcdagent:x:1000:1000:mcdagent:${LAMBDA_TASK_ROOT}:/sbin/nologin" >> /etc/passwd \
    && echo "mcdagent:x:1000:" >> /etc/group

# VULN-369: Base ECR image includes urllib3-1.26.18 which is vulnerable (CVE-2024-37891).
# Note that this is the system install, not our app.
# Added setuptools as distutils is required by the git module we use for Looker
# pip: the base image's pip vendors platformdirs 4.10.0 (AIKIDO-2026-777134).
RUN pip install --no-cache-dir -U pip urllib3 setuptools

COPY --from=lambda-builder --chown=mcdagent:mcdagent "${LAMBDA_TASK_ROOT}" "${LAMBDA_TASK_ROOT}"

# install unixodbc and 'ODBC Driver 17 for SQL Server', needed for Azure Dedicated SQL Pools
# install git needed for looker views collection
# VULN-2471: the Lambda base image locks dnf to the AL2023 release it was built
# from, so a plain `dnf update` only picks up fixes in that snapshot. Move to the
# latest AL2023 release first, so this upgrade and every install below resolve
# against current repos (e.g. systemd-libs 252.23-15, ALAS2023-2026-3224,
# pulled in as a dependency of the packages installed here).
# Each install below runs only for the system packages the image's selection needs (see
# integration-selection); ACCEPT_EULA only where the Microsoft driver is installed.
RUN dnf -y upgrade --releasever=latest
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx msodbcsql17 /tmp/build/system-packages; then \
    dnf -y install unixODBC git; else dnf -y install git; fi
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx msodbcsql17 /tmp/build/system-packages; then \
    curl https://packages.microsoft.com/config/rhel/7/prod.repo \
    | tee /etc/yum.repos.d/mssql-release.repo \
    && ACCEPT_EULA=Y dnf install -y msodbcsql17; fi

# kinit, for SQL Server Windows Authentication on the password credential form. This stage
# has its own base (AL2023, dnf) rather than system-base, so it needs its own install and
# the package is krb5-workstation, not krb5-user.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx kerberos /tmp/build/system-packages; then \
    dnf -y install krb5-workstation; fi

# Oracle Instant Client for thick mode.
ARG ORACLE_IC_ZIP
ARG ORACLE_IC_SHA256
ARG ORACLE_IC_URL
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx oracle-instant-client /tmp/build/system-packages; then \
    dnf -y install libaio unzip \
    && mkdir -p /opt/oracle \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /tmp/${ORACLE_IC_ZIP} ${ORACLE_IC_URL}/${ORACLE_IC_ZIP} \
    && (echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" | sha256sum -c --strict --quiet - \
        || { echo "ERROR: ${ORACLE_IC_ZIP} does not match ORACLE_IC_SHA256" >&2; exit 1; }) \
    && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle \
    && rm /tmp/${ORACLE_IC_ZIP} \
    && ln -s /opt/oracle/instantclient_* /opt/oracle/instantclient \
    && echo /opt/oracle/instantclient > /etc/ld.so.conf.d/oracle-instantclient.conf \
    && /sbin/ldconfig; fi

# orapki + minimal JRE for building thick-mode TLS wallets (see oracle-pki-builder and the
# system-base stage).
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    --mount=type=bind,from=oracle-pki-builder,source=/opt/oracle-pki,target=/tmp/oracle-pki \
    if grep -qx oracle-pki /tmp/build/system-packages; then \
    mkdir -p /opt && cp -a /tmp/oracle-pki /opt/oracle-pki; fi

# YET-3479: scanners match /usr/bin/curl and /usr/bin/openssl by their upstream
# version and ignore AL2023 backports. The agent runs neither CLI; curl is only
# the build-time downloader above. --nodeps because rpm (for `rpm -i <url>`) and
# msodbcsql17 declare package deps on them; the driver links libcrypto, not the
# CLI. The libraries stay: libcurl (rpm, dnf, git https) and openssl-libs.
# The openssl package comes with the system packages of some integrations only, so it is
# removed when it is there. Must run before the rpmdb removal below. The grep makes sure the
# list of system packages was read (it always has core's git; see system-base).
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    grep -Fqx git /tmp/build/system-packages \
    && pkgs=curl-minimal \
    && if rpm -q openssl >/dev/null; then pkgs="$pkgs openssl"; fi \
    && rpm -e --nodeps $pkgs \
    && ! command -v curl && ! command -v openssl

# VULN-464
RUN rm -rf /var/lib/rpm/rpmdb.sqlite*

# Same pip vendored-SBOM noise as in the `base` stage, for the Lambda interpreter.
RUN rm -f /var/lang/lib/python*/site-packages/pip/_vendor/bom.cdx.json

# VULN-1818, AIKIDO-2026-777134: same vendored wheel and platformdirs removal as
# in the `base` stage, for the Lambda interpreter.
RUN ls -d /var/lang/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info \
    && rm -rf /var/lang/lib/python*/site-packages/setuptools/_vendor/wheel \
           /var/lang/lib/python*/site-packages/setuptools/_vendor/wheel-*.dist-info \
           /var/lang/lib/python*/site-packages/setuptools/_vendor/platformdirs \
           /var/lang/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info

# The Runtime Interface Emulator is only for local `docker run` testing —
# /lambda-entrypoint.sh execs it when AWS_LAMBDA_RUNTIME_API is unset, which
# Lambda always sets. It's a Go binary carrying the stdlib CVEs of whatever Go
# release AWS last built it with, re-imported on every refresh of this unpinned
# base image.
RUN rm -f /usr/local/bin/aws-lambda-rie

# VULN-1654: remove jq if present in the AL2023 base image — no runtime code uses it.
RUN dnf remove -y jq || true

RUN dnf clean all && rm -rf /var/cache/yum

# Offer the hybrid post-quantum group X25519MLKEM768 first in TLS 1.3, keeping the AL2023
# DEFAULT crypto policy's classical groups as fallback. The policy's OpenSSL back-end is a
# symlink into /usr/share/crypto-policies; replace it with a copy that differs only in its
# Groups line (the image has no update-crypto-policies to apply a subpolicy). Nothing to do
# when the policy already offers it first; any other Groups line fails the build, so a policy
# change gets looked at. Everything linked against the system OpenSSL reads this policy,
# including Python's ssl module (so urllib3, boto3 and requests). The opt-in TLS 1.0 policy
# (OPENSSL_CONF=/var/task/openssl_tls1.cnf, see resources/lambda/openssl) has its own Groups line.
RUN backend=/etc/crypto-policies/back-ends/opensslcnf.config; \
    if [ "$(grep -c '^Groups = ' "$backend")" != 1 ]; then groups=unexpected; \
    elif grep -q '^Groups = \*X25519MLKEM768:' "$backend"; then groups=done; \
    elif grep -q '^Groups = \*X25519:' "$backend"; then groups=classical; \
    else groups=unexpected; fi; \
    if [ "$groups" = unexpected ]; then \
        echo "ERROR: unexpected Groups line in $backend" >&2; cat "$backend" >&2; exit 1; fi; \
    if [ "$groups" = classical ]; then \
        sed 's/^Groups = /Groups = *X25519MLKEM768:/' "$backend" > "$backend.pq" \
        && mv -f "$backend.pq" "$backend" \
        && grep -q '^Groups = \*X25519MLKEM768:\*X25519:' "$backend"; fi

COPY --chown=mcdagent:mcdagent apollo "${LAMBDA_TASK_ROOT}/apollo"
COPY --chown=mcdagent:mcdagent resources/lambda/openssl ${LAMBDA_TASK_ROOT}
# Custom build marker and selection, see the base stage, and the cloud marker (aws).
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/marker/ "${LAMBDA_TASK_ROOT}/apollo/agent/"
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/clouds/aws/marker/ "${LAMBDA_TASK_ROOT}/apollo/agent/"
ARG MCD_INTEGRATIONS
ENV MCD_INTEGRATIONS=$MCD_INTEGRATIONS
ARG code_version="local"
ARG build_number="0"
RUN echo $code_version,$build_number > ./apollo/agent/version

USER mcdagent

CMD [ "apollo.interfaces.lambda_function.handler.lambda_handler" ]

# Python 3.14, not 3.13, because of the base OS: every `4-python3.13` tag is still
# Debian 12 (bookworm), which left regular Debian security support on 2026-07-11
# (YET-2254 / VULN-1399). Microsoft ships no trixie variant and has no plans to —
# `4-python3.14` is Ubuntu 24.04 LTS instead, and Azure Functions supports Python
# 3.14 (GA, end-of-support October 2030). This is the only apollo stage not on
# python:3.13-slim; the deps that needed cp314 wheels for it are floored in
# requirements/*.in.
FROM mcr.microsoft.com/azure-functions/python:4-python3.14 AS azure

ENV AzureWebJobsScriptRoot=/home/site/wwwroot \
    AzureFunctionsJobHost__Logging__Console__IsEnabled=true

# Register mcdagent early so COPY --chown below lands files mcdagent-owned
# without a later `chown -R` layer.
#
# /home/data and /home/LogFiles must be mcdagent-owned too. With
# WEBSITES_ENABLE_APP_SERVICE_STORAGE=false (our deployments) /home is the
# root-owned local container layer, so a non-root host process gets EACCES
# writing the two sentinel files it maintains there: the secrets sentinel
# under /home/data/Functions/secrets (fails host startup) and the debug
# sentinel under /home/LogFiles/Application/Functions/Host (logged error).
# Pre-create and chown both so the host can write them.
#
# Ubuntu 24.04 ships a stock `ubuntu` user at uid/gid 1000 (the Debian 12 base did
# not), so drop it first: mcdagent keeps uid/gid 1000 here, matching every other
# apollo stage and the hand-written lambda /etc/passwd entry.
RUN if getent passwd ubuntu >/dev/null; then userdel ubuntu && rm -rf /home/ubuntu; fi \
    && if getent group ubuntu >/dev/null; then groupdel ubuntu; fi \
    && groupadd --gid 1000 mcdagent \
    && useradd --uid 1000 --gid mcdagent --no-create-home --home-dir /home/site/wwwroot --shell /usr/sbin/nologin mcdagent \
    && mkdir -p /home/data /home/LogFiles \
    && chown mcdagent:mcdagent /home/site/wwwroot /home/data /home/LogFiles

# Each system install below runs only for the system packages the image's selection needs
# (see integration-selection).
RUN apt-get update
RUN apt-get install -y --no-install-recommends git
# install libcrypt1 for IBM DB2 ibm-db package compatibility (provides libcrypt.so.1)
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx libcrypt /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends libcrypt1; fi

# Azure database clients and sql-server use pyodbc, which requires unixODBC and
# 'ODBC Driver 17 for SQL Server'. The base image ships msodbcsql18; on Ubuntu
# 24.04 msodbcsql17 (17.11.1.1-1, from the packages.microsoft.com noble feed the
# base image already has configured) installs alongside it with no downgrades or
# removals. That's why there are no version pins or `apt-mark hold` here: on the
# old Debian 12 base the ODBC stack had to be held at 2.3.11-2+deb12u1 to keep
# msodbcsql17 installable, which also blocked security updates for those packages.
# ACCEPT_EULA only where the driver is installed, as in system-base.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx msodbcsql17 /tmp/build/system-packages; then \
    ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql17 unixodbc unixodbc-dev; fi

# kinit, for SQL Server Windows Authentication on the password credential form. Needed
# here as well as in system-base and lambda: this stage has its own base image, so nothing
# is inherited. Three bases, three installs; see integrations/db/CLAUDE.md.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx kerberos /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends krb5-user; fi

# Upgrade everything else to pick up OS security fixes (glibc, dpkg, xorg-server,
# etc.) on every rebuild rather than waiting for the base image to be republished.
RUN apt-get upgrade -y

# openssh-client required by git client
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx openssh-client /tmp/build/system-packages; then \
    apt-get install -y openssh-client; fi

# Oracle Instant Client for thick mode. libaio is a runtime dependency; both Ubuntu
# 24.04 (this stage) and Debian trixie (the other stages) renamed libaio1 ->
# libaio1t64 in the time_t transition (shipping libaio.so.1t64), so add the
# libaio.so.1 symlink the Oracle libs link against.
ARG ORACLE_IC_ZIP
ARG ORACLE_IC_SHA256
ARG ORACLE_IC_URL
# curl (core; the base image has it) is installed in the same transaction either way.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    if grep -qx oracle-instant-client /tmp/build/system-packages; then \
    apt-get install -y --no-install-recommends unzip curl \
    && (apt-get install -y --no-install-recommends libaio1t64 \
        || apt-get install -y --no-install-recommends libaio1) \
    && if [ ! -e /usr/lib/x86_64-linux-gnu/libaio.so.1 ]; then \
         ln -s libaio.so.1t64 /usr/lib/x86_64-linux-gnu/libaio.so.1; fi \
    && mkdir -p /opt/oracle \
    && curl -fsSL --retry 5 --retry-delay 5 --retry-all-errors -o /tmp/${ORACLE_IC_ZIP} ${ORACLE_IC_URL}/${ORACLE_IC_ZIP} \
    && (echo "${ORACLE_IC_SHA256}  /tmp/${ORACLE_IC_ZIP}" | sha256sum -c --strict --quiet - \
        || { echo "ERROR: ${ORACLE_IC_ZIP} does not match ORACLE_IC_SHA256" >&2; exit 1; }) \
    && unzip -q /tmp/${ORACLE_IC_ZIP} -d /opt/oracle \
    && rm /tmp/${ORACLE_IC_ZIP} \
    && ln -s /opt/oracle/instantclient_* /opt/oracle/instantclient \
    && echo /opt/oracle/instantclient > /etc/ld.so.conf.d/oracle-instantclient.conf \
    && ldconfig; \
    else apt-get install -y --no-install-recommends curl; fi

# orapki + minimal JRE for building thick-mode TLS wallets (see oracle-pki-builder and the
# system-base stage).
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    --mount=type=bind,from=oracle-pki-builder,source=/opt/oracle-pki,target=/tmp/oracle-pki \
    if grep -qx oracle-pki /tmp/build/system-packages; then \
    mkdir -p /opt && cp -a /tmp/oracle-pki /opt/oracle-pki; fi

# Purge the X11/GTK + cups/tiff/nss surface the MS azure-functions base drags in
# but the data-collector agent never uses. These packages carry a large block of
# unfixed ("wont-fix") distro HIGH/CRITICAL CVEs (libcups2t64, libnss3, libtiff6,
# and the X11/GTK stack); `apt-get upgrade` can't clear wont-fix CVEs, so
# the only lever is to remove the vulnerable surface from the image entirely. Runs
# AFTER the ODBC/oracle installs and the security `apt-get upgrade` above so it
# can't strip anything they need.
#
# NOTE: the core perl stack (perl / perl-modules-5.38 / libperl5.38) is deliberately
# NOT purged — `git`, installed above for the agent-base git+https dependency and
# Looker view collection, hard-depends on `perl`, so purging it would remove git and
# break the pip install. Only libx11-protocol-perl (an unused LWP/X11 perl module) is
# dropped from the perl side.
#
# No --allow-remove-essential: if apt would have to remove an Essential package to
# satisfy the purge, it aborts and the build fails loudly rather than shipping a
# broken image. --auto-remove sweeps the now-orphaned dependency cascade in one pass.
#
# VULN-2340: GLib (libglib2.0-0t64 / libglib2.0-data) is another piece of the
# base image's GTK/browser layer, here only because the MS base marks
# libatk1.0-0t64, libpango-1.0-0 and shared-mime-info as manually installed.
# Nothing in the agent links against it: Python, ODBC, Oracle IC, the
# Functions host and the pip deps don't, and ibm_db bundles its own libxml2.
# The only ELF that does is libmsalruntime.so in the extension bundle, and it
# already can't load here (gtk3, webkit2gtk, cairo and X11 are absent). So
# purge it together with its dependents rather than waiting on patched Ubuntu
# builds. --auto-remove also takes the orphaned fontconfig/harfbuzz/libthai/
# libxml2 cascade.
#
# clean up all unused libraries
# VULN-1654: jq <= 1.7.1 has a heap-buffer-overflow; Ubuntu 24.04 may ship a
# vulnerable version. Remove if present — no runtime code uses jq.
RUN apt-get purge -y jq || true
RUN apt-get purge -y --auto-remove \
        xvfb xserver-common x11-common x11-utils x11-xkb-utils x11-xserver-utils \
        libxext6 libxft2 libxi6 libxinerama1 libxpm4 libxrender1 libxrender-dev \
        libx11-6 libx11-data libx11-dev libx11-xcb1 libx11-protocol-perl x11proto-dev xauth \
        libcups2t64 libtiff6 libnss3 \
        libglib2.0-0t64 libglib2.0-data libatk1.0-0t64 libpango-1.0-0 shared-mime-info \
    && apt-get autoremove -y && apt-get clean && rm -rf /var/lib/apt/lists/*

# delete this file that includes an old golang version (including vulns) and is not used
RUN rm -rf /opt/startupcmdgen/

# More base-image surface the agent never runs: the binutils toolchain, wget,
# xdg-utils, ALSA, and GnuPG (apt verifies signatures with gpgv, which stays).
# Together these carry most of the image's unfixed Ubuntu CVEs. Only purge what
# is installed: the apt lists are gone by now, so naming an absent package would
# fail the build. Purge also removes anything that depends on these; nothing in
# the runtime path does, and the checks at the end fail the build if that changes.
#
# libsqlite3-0 goes with GnuPG here (--auto-remove: only gpg needed it), so Python's
# stdlib sqlite3 module can't load in this image. Nothing in the agent imports it today;
# anything that starts to must reinstall libsqlite3-0 (the image checks' ldd step
# ignores this one gap explicitly, see LDD_IGNORED in scripts/image_checks/check_image.py).
#
# The extension bundle also ships Windows-only native DLLs (runtimes/win-*),
# which a Linux host never loads but scanners still flag.
RUN --mount=type=bind,from=integration-selection,source=/out/system-packages,target=/tmp/build/system-packages \
    pkgs=""; \
    for p in binutils binutils-common binutils-x86-64-linux-gnu libbinutils libctf0 \
             libctf-nobfd0 libgprofng0 libsframe1 wget xdg-utils libasound2t64 \
             libasound2-data alsa-ucm-conf alsa-topology-conf gnupg gnupg2 gnupg-l10n \
             gnupg-utils gpg gpg-agent gpg-wks-client gpgsm gpgconf dirmngr keyboxd \
             pinentry-curses; do \
        dpkg -s "$p" >/dev/null 2>&1 && pkgs="$pkgs $p"; \
    done; \
    if [ -n "$pkgs" ]; then apt-get purge -y --auto-remove $pkgs; fi \
    && apt-get clean \
    && find /FuncExtensionBundles -type d -path '*/runtimes/win*' -prune -exec rm -rf {} + \
    && grep -Fqx git /tmp/build/system-packages \
    && command -v git && command -v gpgv \
    && { ! grep -qx openssh-client /tmp/build/system-packages || command -v ssh; } \
    && { ! grep -qx kerberos /tmp/build/system-packages || command -v kinit; } \
    && test -x /opt/startup/start_nonappservice.sh \
    # No setuid/setgid binaries either (see system-base): on Azure Functions they
    # are the only route from the agent user to root inside the container.
    && find / -xdev -type f -perm /6000 -exec chmod ug-s {} + \
    && test -z "$(find / -xdev -type f -perm /6000)"

# requirements.txt or the selection's subset, see the base stage.
COPY --from=integration-selection /out/requirements.txt /
COPY requirements-azure.txt /
ARG MCD_INTEGRATIONS
# Azure Functions host puts BOTH wwwroot (app code) and .python_packages/lib/site-packages (deps) on
# sys.path — these two roots must stay separate; consolidating them would silently break imports.
# Install deps into the Functions app-package dir (not system site-packages) so the
# host's dependency isolation keeps them off the worker's sys.path. Otherwise our
# protobuf and the worker's bundled protobuf co-load and SIGSEGV the worker on py3.13+.
# No setuptools/pkg_resources needed here (opentelemetry moved off it; remaining users
# guard the import) — except for distutils, installed separately below.
# A selection's subset: --no-deps and `pip check`, see the base stage. With the Azure SDKs a
# custom image adds (clouds/azure, see integration-selection; comment lines only for a full one).
ARG MCD_CLOUD
RUN --mount=type=bind,from=integration-selection,source=/out/clouds/azure,target=/tmp/build/cloud \
    if [ -n "$MCD_CLOUD" ]; then echo "MCD_CLOUD is for the proxied target only: azure runs on azure" >&2; exit 1; fi \
    && if grep -q '^# Locked requirements for MCD_INTEGRATIONS=' /requirements.txt; then SUBSET=1; else SUBSET=; fi \
    && pip install --no-cache-dir ${SUBSET:+--no-deps} \
    --target=/home/site/wwwroot/.python_packages/lib/site-packages \
    -r /requirements.txt -r /requirements-azure.txt -r /tmp/build/cloud/requirements.txt \
    # `pip check` from a throwaway venv that sees only pip and these packages: the base image's
    # own Python has packages with unmet requirements of its own (viztracer -> objprint).
    && if [ -n "$SUBSET" ]; then \
         python -m venv /tmp/pip-check \
         && PYTHONPATH=/home/site/wwwroot/.python_packages/lib/site-packages \
            /tmp/pip-check/bin/python -m pip check --disable-pip-version-check \
         && rm -rf /tmp/pip-check; fi \
    && chown -R mcdagent:mcdagent /home/site/wwwroot/.python_packages \
    # Drop the SBOM the azure-functions-durable wheel bundles at the site-packages
    # root: it lists stale versions that aren't installed, tripping scout false positives.
    && rm -rf /home/site/wwwroot/.python_packages/lib/site-packages/_manifest \
    # Bundled test suites with fake keys and credentials, see the base stage.
    && rm -rf /home/site/wwwroot/.python_packages/lib/site-packages/Crypto/SelfTest \
              /home/site/wwwroot/.python_packages/lib/site-packages/pandas/tests \
              /home/site/wwwroot/.python_packages/lib/site-packages/impala/tests \
    # The Teradata driver ships its Go library for every OS/CPU; see the base stage.
    && TD=/home/site/wwwroot/.python_packages/lib/site-packages/teradatasql \
    && if [ -d "$TD" ] || [ -z "$SUBSET" ]; then \
         rm -f $TD/*.dll $TD/*.dylib $TD/teradatasql.aix.so $TD/teradatasql.power.so $TD/teradatasql.x86.so \
         && if [ "$(uname -m)" = x86_64 ]; then \
              rm -f $TD/teradatasql.arm.so $TD/teradatasql.arm.fips.so && test -f $TD/teradatasql.so; fi; fi

# distutils for lambda-git, whose `git` module (imported by GitCloneClient for Looker
# view collection) does `from distutils.spawn import find_executable`. distutils left
# the stdlib in 3.12; setuptools carries the shim, so:
#   - it goes in a real site dir, not the --target dir above (.pth files are only
#     processed for site dirs), and
#   - the shim needs an explicit opt-in on 3.12+, hence SETUPTOOLS_USE_DISTUTILS.
# tests/test_git_client.py imports it, so tests-azure catches a regression here.
ENV SETUPTOOLS_USE_DISTUTILS=local
RUN pip install --no-cache-dir setuptools

# Same pip vendored-SBOM noise as in the `base` and `lambda` stages, for the
# interpreter the MS base image ships (the base tag is unpinned, so a refresh
# brings back whatever pip it currently bundles).
RUN rm -f /opt/python/*/lib/python*/site-packages/pip/_vendor/bom.cdx.json

# AIKIDO-2026-625366, CVE-2026-134821: the MS base image ships its own gunicorn
# (26.1.0 at the time of writing) in the interpreter's site-packages, separate
# from the copy requirements.txt puts under .python_packages. Our pin can't
# reach it, so upgrade it in place. pip replaces the dist-info rather than
# writing over it, so the flagged 26.1.0 metadata is gone from the final image.
# Unpinned base tag, so a refresh may reintroduce an older one until MS ships
# >=27.0.1. PYTHONPATH points at .python_packages, which already has our 27.0.1
# — without clearing it pip calls the requirement satisfied and skips
# /opt/python.
RUN PYTHONPATH= pip install --no-cache-dir -U "gunicorn>=27.0.1"

# VULN-2596 (AIKIDO-2024-10439): the MS base image ships an unused viztracer 0.15.6.
RUN PYTHONPATH= pip uninstall -y viztracer vizplugins \
    && rm -f /usr/bin/viztracer /usr/bin/vizviewer /usr/bin/vdb

# VULN-1818, AIKIDO-2026-777134: same vendored wheel and platformdirs removal as
# in the `base` and `lambda` stages.
RUN ls -d /opt/python/*/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info \
    && rm -rf /opt/python/*/lib/python*/site-packages/setuptools/_vendor/wheel \
           /opt/python/*/lib/python*/site-packages/setuptools/_vendor/wheel-*.dist-info \
           /opt/python/*/lib/python*/site-packages/setuptools/_vendor/platformdirs \
           /opt/python/*/lib/python*/site-packages/setuptools/_vendor/platformdirs-*.dist-info

COPY --chown=mcdagent:mcdagent apollo /home/site/wwwroot/apollo

# the files under apollo/interfaces/azure like function_app.py must be in the root folder of the app
COPY --chown=mcdagent:mcdagent apollo/interfaces/azure /home/site/wwwroot
# Custom build marker and selection, see the base stage, and the cloud marker (azure).
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/marker/ /home/site/wwwroot/apollo/agent/
COPY --from=integration-selection --chown=mcdagent:mcdagent /out/clouds/azure/marker/ /home/site/wwwroot/apollo/agent/
ENV MCD_INTEGRATIONS=$MCD_INTEGRATIONS

ARG code_version="local"
ARG build_number="0"
RUN echo $code_version,$build_number > /home/site/wwwroot/apollo/agent/version \
    && chown mcdagent:mcdagent /home/site/wwwroot/apollo/agent/version

# required for the verify-version-in-docker-image step in circle-ci
WORKDIR /home/site/wwwroot

# Bind Kestrel on 8080 (non-root can't bind <1024). EXPOSE 8080 lets
# App Service auto-discover the port when WEBSITES_PORT is not set; if
# a customer pinned WEBSITES_PORT=80 explicitly, they need to unset it
# or update to 8080.
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080
USER mcdagent

# tests-azure — run the unit suite against the azure image's Python 3.14 runtime.
# The `tests` stage above covers every other stage (all on Python 3.13); azure is
# the only stage on 3.14 (see its FROM comment), so without this lane nothing would
# exercise the interpreter Azure Functions customers actually run. Test deps are
# installed into the same --target dir as the runtime deps, so the suite imports
# exactly the versions the azure image ships. Root, because the azure stage ends as
# mcdagent and pip needs to write to .python_packages.
FROM azure AS tests-azure

USER root

COPY requirements-dev.txt /
COPY requirements-cloudrun.txt /
# Separate --target dir, NOT the runtime one: `pip install --target` does not merge
# into an existing namespace-package directory, so installing google-cloud-logging
# next to the already-installed google-cloud-* packages silently leaves
# google/cloud/logging out. Two sys.path entries each holding part of the
# google.cloud PEP 420 namespace do merge correctly, so keep them apart.
RUN pip install --no-cache-dir \
    --target=/test-packages \
    -r /requirements-dev.txt -r /requirements-cloudrun.txt

COPY tests /home/site/wwwroot/tests
# pip --target installs no console scripts on PATH, so invoke pytest as a module.
# `python`, not `python3`: the base image symlinks /usr/bin/python and
# /usr/bin/python3.14 to its 3.14 install, and the X11 purge in the azure stage
# takes Ubuntu's own python3 (3.12) with it, leaving no `python3` on PATH.
ARG CACHEBUST=1
RUN PYTHONPATH=/home/site/wwwroot:/home/site/wwwroot/.python_packages/lib/site-packages:/test-packages \
    python -m pytest tests
