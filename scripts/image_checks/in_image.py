"""Probe that runs inside the image under test, with the image's own interpreter.

``check_image.py`` passes this file's source to ``python -c`` together with a JSON
request as the first argument, so nothing has to be mounted into the container.
Stdlib only, so it runs in every image before anything else is known to work; the tls mode
alone also imports cryptography, a core requirement.

The result is printed as a single line prefixed with ``RESULT_MARKER``; anything
else on stdout (log lines from imported modules) is ignored by the caller.
"""

import concurrent.futures
import glob
import importlib
import importlib.metadata
import importlib.util
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
import types
import urllib.error
import urllib.request
from typing import Any, Callable

RESULT_MARKER = "@@IMAGE-CHECK-RESULT@@"
# Relative to the image's working directory, which check_image.py sets to the app root.
MANIFEST_PATH = os.path.join("apollo", "integrations", "integrations.toml")
MARKER_PATH = os.path.join("apollo", "agent", "custom_build")
CLOUD_MARKER_PATH = os.path.join("apollo", "agent", "custom_build_cloud")
SELECTION_ENV = "MCD_INTEGRATIONS"


def _error_text(exc: BaseException) -> str:
    """The exception and the innermost frames, enough to see which file failed."""
    frames = [
        f
        for f in traceback.extract_tb(exc.__traceback__)
        if not f.filename.startswith("<frozen")
    ][-3:]
    where = "".join(traceback.format_list(frames)).rstrip()
    what = "".join(traceback.format_exception_only(type(exc), exc)).strip()
    return f"{what}\n{where}" if where else what


def _probe_oracle_thick() -> None:
    import oracledb

    # Loads libclntsh from the Instant Client the image installs (ldconfig path).
    oracledb.init_oracle_client()
    oracledb.clientversion()


SQL_SERVER_ODBC_DRIVERS = (
    "ODBC Driver 17 for SQL Server",
    "ODBC Driver 18 for SQL Server",
)


def _probe_odbc_driver() -> None:
    import pyodbc

    drivers = pyodbc.drivers()
    # tsql_base_db_proxy_client uses whichever of these is installed.
    found = [d for d in SQL_SERVER_ODBC_DRIVERS if d in drivers]
    if not found:
        raise RuntimeError(
            f"no SQL Server ODBC driver (17 or 18) registered; found {drivers}"
        )
    # Connecting loads the driver library and everything it links (unixODBC, the Kerberos
    # libraries). Nothing listens on port 1 and the container has no network, so the driver
    # itself must answer; a library that can't load answers "Can't open lib" instead.
    try:
        pyodbc.connect(
            f"DRIVER={{{found[0]}}};SERVER=127.0.0.1,1;UID=image-check;PWD=image-check",
            timeout=2,
        )
    except pyodbc.Error as exc:
        if "[Microsoft][ODBC Driver" not in str(exc):
            raise RuntimeError(f"{found[0]} did not load: {exc}") from exc
    else:
        raise RuntimeError(f"{found[0]} connected to a port nothing listens on")


def _run_tool(command: list[str]) -> subprocess.CompletedProcess:
    proc = subprocess.run(command, capture_output=True, text=True, timeout=120)
    output = proc.stdout + proc.stderr
    if proc.returncode == 127 or "error while loading shared libraries" in output:
        raise RuntimeError(
            f"{command[0]} cannot run (exit {proc.returncode}): {output.strip()}"
        )
    return proc


def _probe_kinit() -> None:
    # SQL Server Windows authentication runs kinit for the password form
    # (apollo/integrations/db/sql_server_kerberos_env.py). Its usage text shows it loads.
    kinit = shutil.which("kinit")
    if not kinit:
        raise RuntimeError("kinit is not on PATH")
    proc = _run_tool([kinit, "-?"])
    if "Usage" not in proc.stdout + proc.stderr:
        raise RuntimeError(
            f"unexpected kinit output: {(proc.stdout + proc.stderr).strip()}"
        )


ORACLE_PKI_HOME = "/opt/oracle-pki"
MICROSOFT_DIR = "/opt/microsoft"
OPT_DIR = "/opt"


def _probe_orapki() -> None:
    # Thick-mode TLS builds its wallet with orapki on the bundled Java runtime
    # (apollo/integrations/db/oracle_client_config.py): create one.
    with tempfile.TemporaryDirectory() as wallet:
        proc = _run_tool(
            [
                os.path.join(ORACLE_PKI_HOME, "jre", "bin", "java"),
                "-cp",
                os.path.join(ORACLE_PKI_HOME, "lib", "*"),
                "oracle.security.pki.textui.OraclePKITextUI",
                "wallet",
                "create",
                "-wallet",
                wallet,
                "-auto_login_only",
            ]
        )
        if proc.returncode != 0 or not os.path.exists(
            os.path.join(wallet, "cwallet.sso")
        ):
            raise RuntimeError(
                f"orapki wallet create failed (exit {proc.returncode}):"
                f" {(proc.stdout + proc.stderr).strip()}"
            )


def _probe_ssh() -> None:
    # git runs ssh for SSH clones of Looker projects (looker-git).
    ssh = shutil.which("ssh")
    if not ssh:
        raise RuntimeError("ssh is not on PATH")
    proc = _run_tool([ssh, "-V"])
    if "OpenSSH" not in proc.stdout + proc.stderr:
        raise RuntimeError(
            f"unexpected ssh -V output: {(proc.stdout + proc.stderr).strip()}"
        )


PROBES: dict[str, Callable[[], None]] = {
    "oracledb thick mode": _probe_oracle_thick,
    "SQL Server ODBC driver": _probe_odbc_driver,
    "Kerberos kinit": _probe_kinit,
    "Oracle orapki wallet": _probe_orapki,
    "OpenSSH client": _probe_ssh,
}


def _locate(module: str) -> tuple[Any, str | None]:
    """(spec, None) when ``module`` exists; (None, None) when it or one of its parent
    packages doesn't; (None, error) when a parent exists but fails to import, e.g. because a
    dependency of it is missing. find_spec imports the parents of a dotted name."""
    try:
        return importlib.util.find_spec(module), None
    except ModuleNotFoundError as exc:
        parts = module.split(".")
        if exc.name in {".".join(parts[:i]) for i in range(1, len(parts) + 1)}:
            return None, None
        return None, _error_text(exc)
    except BaseException as exc:
        return None, _error_text(exc)


_FILE_OWNERS: dict[str, set[str]] | None = None


def _file_owners() -> dict[str, set[str]]:
    """Installed file (real path) -> the distributions that list it; built once per probe."""
    global _FILE_OWNERS
    if _FILE_OWNERS is None:
        owners: dict[str, set[str]] = {}
        for dist in importlib.metadata.distributions():
            name = dist.metadata["Name"]
            if not name:  # broken metadata: it can't be matched against the lock anyway
                continue
            for file in dist.files or ():
                path = os.path.realpath(str(dist.locate_file(file)))
                owners.setdefault(path, set()).add(name)
        _FILE_OWNERS = owners
    return _FILE_OWNERS


def _providers(spec: Any) -> list[str]:
    """The distributions whose installed files include ``spec``'s module file."""
    if not spec.origin or not os.path.exists(spec.origin):
        return []
    return sorted(_file_owners().get(os.path.realpath(spec.origin), ()))


def _import(module: str) -> dict[str, Any]:
    try:
        importlib.import_module(module)
        return {"name": module, "ok": True}
    except BaseException as exc:  # SystemExit from an entry module counts too
        return {"name": module, "ok": False, "error": _error_text(exc)}


def run_imports(request: dict[str, Any]) -> dict[str, Any]:
    """Import ``modules``; ``if_installed`` only when present; ``absent`` must not exist."""
    results = [_import(module) for module in request["modules"]]
    for module in request.get("if_installed", []):
        spec, error = _locate(module)
        if spec is not None:
            results.append(_import(module))
        elif error:
            results.append({"name": module, "ok": False, "error": error})
        else:
            results.append({"name": module, "ok": True, "skipped": True})
    absent = []
    for module in request.get("absent", []):
        spec, error = _locate(module)
        if error:
            absent.append({"name": module, "ok": False, "error": error})
        elif spec is None:
            absent.append({"name": module, "ok": True})
        else:
            # Present. The caller decides whether a selected integration's package ships it
            # (pyarrow.flight with pyarrow); then it must also import.
            item = {
                "name": module,
                "ok": False,
                "error": f"installed at {spec.origin}",
                "providers": _providers(spec),
            }
            imported = _import(module)
            if not imported["ok"]:
                item["import_error"] = imported["error"]
            absent.append(item)
    probes = []
    for name in request.get("probes", []):
        try:
            PROBES[name]()
            probes.append({"name": name, "ok": True})
        except BaseException as exc:
            probes.append({"name": name, "ok": False, "error": _error_text(exc)})
    return {"imports": results, "probes": probes, "absent": absent}


def run_build_info(request: dict[str, Any]) -> dict[str, Any]:
    """The image's integration selection, its manifest (integrations, clouds, system packages)
    and its custom build markers (integrations and cloud)."""
    info: dict[str, Any] = {"selection": os.environ.get(SELECTION_ENV)}
    if os.path.exists(MANIFEST_PATH):
        import tomllib  # the image's Python (3.13+), not the CI host's

        with open(MANIFEST_PATH, "rb") as f:
            raw = tomllib.load(f)
        info["integrations"] = {
            name: list(entry.get("imports", []))
            for name, entry in raw.get("integrations", {}).items()
        }
        if "clouds" in raw:  # absent: an image from before the cloud split
            info["clouds"] = {
                name: list(entry.get("imports", []))
                for name, entry in raw["clouds"].items()
            }
        pieces = raw.get("system_packages")
        if pieces is not None:  # None: an image from before system packages followed it
            info["system"] = {
                "core": list(raw.get("core", {}).get("system_packages", [])),
                "owners": {
                    name: list(entry.get("system_packages", []))
                    for name, entry in raw.get("integrations", {}).items()
                },
                "paths": {
                    piece: {
                        path: os.path.lexists(path) for path in entry.get("paths", [])
                    }
                    for piece, entry in pieces.items()
                },
                "core_brings_on": {
                    piece: list(entry["core_brings_on"])
                    for piece, entry in pieces.items()
                    if "core_brings_on" in entry
                },
                # Licence terms: whether the image's environment accepts Microsoft's, and which
                # Microsoft ODBC drivers it has (ours or its base image's).
                "accept_eula": os.environ.get("ACCEPT_EULA"),
                "microsoft_odbc": sorted(
                    name
                    for name in (
                        os.listdir(MICROSOFT_DIR)
                        if os.path.isdir(MICROSOFT_DIR)
                        else []
                    )
                    if name.startswith("msodbcsql")
                ),
                # Microsoft's SQL Server command-line tools (sqlcmd, bcp): mssql-tools18 etc.
                "microsoft_tools": sorted(
                    name
                    for name in (os.listdir(OPT_DIR) if os.path.isdir(OPT_DIR) else [])
                    if name.startswith("mssql-tools")
                ),
            }
    else:
        info["integrations"] = None  # an image from before the manifest existed
    info["marker"] = _read_marker(MARKER_PATH)
    info["cloud_marker"] = _read_marker(CLOUD_MARKER_PATH)
    return info


def _read_marker(path: str) -> dict[str, Any]:
    marker: dict[str, Any] = {"exists": os.path.lexists(path)}
    if marker["exists"]:
        try:
            with open(path, encoding="utf-8") as f:
                marker["content"] = f.read()
        except Exception as exc:  # the agent's user must be able to read it
            marker["error"] = _error_text(exc)
    return marker


def _is_shared_object(name: str) -> bool:
    return name.endswith(".so") or ".so." in name


def _ldd_command() -> list[str]:
    ldd = shutil.which("ldd")
    if ldd:
        return [ldd]
    # Minimal images (the Lambda base) may not ship ldd; the dynamic loader's --list is what ldd runs.
    loaders = glob.glob("/lib64/ld-linux-*.so.*") + glob.glob("/lib/ld-linux-*.so.*")
    if not loaders:
        raise RuntimeError("neither ldd nor the dynamic loader was found in the image")
    return [loaders[0], "--list"]


def _missing_libs(command: list[str], path: str) -> list[str]:
    proc = subprocess.run(command + [path], capture_output=True, text=True, timeout=60)
    return sorted(
        {
            line.split("=>")[0].strip()
            for line in proc.stdout.splitlines()
            if "=> not found" in line
        }
    )


def run_ldd(request: dict[str, Any]) -> dict[str, Any]:
    # "" is the working directory: /var/task in the Lambda image, where its deps live.
    roots = [p or os.getcwd() for p in sys.path if os.path.isdir(p or ".")] + [
        d for d in request.get("extra_dirs", []) if os.path.isdir(d)
    ]
    files: set[str] = set()
    for root in roots:
        for dirpath, dirnames, filenames in os.walk(root):
            # auditwheel's vendored `<pkg>.libs` resolve each other only through the
            # extension module's RUNPATH, so ldd them via that module (transitively).
            dirnames[:] = [d for d in dirnames if not d.endswith(".libs")]
            for name in filenames:
                if _is_shared_object(name):
                    path = os.path.realpath(os.path.join(dirpath, name))
                    if os.path.isfile(path):
                        files.add(path)
    command = _ldd_command()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        missing = dict(
            zip(
                sorted(files),
                pool.map(lambda f: _missing_libs(command, f), sorted(files)),
            )
        )
    return {
        "scanned": len(files),
        "tool": " ".join(command),
        "missing": [{"file": f, "libs": libs} for f, libs in missing.items() if libs],
    }


def _health_fields(body: str) -> dict[str, Any]:
    # Only version and build: the full health payload includes environment details.
    data = json.loads(body)
    return {"version": data.get("version"), "build": data.get("build")}


def run_http_health(request: dict[str, Any]) -> dict[str, Any]:
    deadline = time.monotonic() + request["timeout"]
    last_error = "no attempt made"
    while time.monotonic() < deadline:
        try:
            req = urllib.request.Request(
                request["url"], headers=request.get("headers", {})
            )
            with urllib.request.urlopen(req, timeout=10) as resp:
                return {"status": resp.status, **_health_fields(resp.read().decode())}
        except urllib.error.HTTPError as exc:
            last_error = f"HTTP {exc.code}"
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        time.sleep(1)
    return {
        "status": None,
        "error": f"no healthy response within {request['timeout']}s ({last_error})",
    }


def run_lambda_health(request: dict[str, Any]) -> dict[str, Any]:
    module_name, _, attr = request["handler"].rpartition(".")
    handler = getattr(importlib.import_module(module_name), attr)
    event = {
        "httpMethod": "GET",
        "path": "/api/v1/test/health",
        "headers": {"Host": "localhost"},
        "multiValueHeaders": {"Host": ["localhost"]},
        "queryStringParameters": None,
        "multiValueQueryStringParameters": None,
        "requestContext": {},
        "body": None,
        "isBase64Encoded": False,
    }
    context = types.SimpleNamespace(
        function_name="image-check",
        aws_request_id="image-check",
        invoked_function_arn="",
    )
    response = handler(event, context)
    status = response.get("statusCode")
    if status != 200:
        return {"status": status, "error": f"handler returned status {status}"}
    return {"status": status, **_health_fields(response["body"])}


# The tls mode: a TLS 1.3 server that accepts only the hybrid post-quantum group, started with
# its own OPENSSL_CONF (OpenSSL reads its config once per process), and clients that each run in
# a fresh process with the OPENSSL_CONF under test.
PQ_GROUP = "X25519MLKEM768"
CLASSICAL_GROUPS = "X25519:secp256r1"
# Offers PQ_GROUP but sends a key share for X25519 only: the server has to ask again.
NO_PQ_KEY_SHARE_GROUPS = f"*X25519:{PQ_GROUP}"
_GROUPS_CONF = """openssl_conf = init
[init]
ssl_conf = ssl
[ssl]
system_default = sys
[sys]
Groups = {groups}
"""
_TLS_SERVER = """
import socket, ssl, sys
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.minimum_version = ssl.TLSVersion.TLSv1_3
ctx.load_cert_chain(sys.argv[1], sys.argv[2])
sock = socket.create_server(("127.0.0.1", 0))
print(sock.getsockname()[1], flush=True)
while True:
    conn, _ = sock.accept()
    try:
        with ctx.wrap_socket(conn, server_side=True) as tls:
            tls.sendall(b"ok")
    except (OSError, ssl.SSLError):
        pass
"""
# Python's default context and urllib3's (boto3, requests), as the agent builds them. A second
# ClientHello means the server asked for a HelloRetryRequest: the first one carried no
# X25519MLKEM768 key share, so every connection would pay an extra round trip.
_TLS_CLIENT = """
import json, socket, ssl, sys
cafile, port = sys.argv[1], int(sys.argv[2])
results = {}
def handshake(name, make):
    hellos = []
    def on_message(conn, direction, version, content_type, msg_type, data):
        if direction == "write" and msg_type == ssl._TLSMessageType.CLIENT_HELLO:
            hellos.append(msg_type)
    try:
        ctx = make()
        ctx.load_verify_locations(cafile)
        ctx._msg_callback = on_message
        with socket.create_connection(("127.0.0.1", port), timeout=10) as sock:
            with ctx.wrap_socket(sock, server_hostname="localhost") as tls:
                reply = tls.recv(2)
        if reply != b"ok":
            results[name] = f"no reply from the server ({reply!r})"
        elif not hellos:
            results[name] = "no ClientHello seen: ssl._msg_callback did not run"
        elif len(hellos) > 1:
            results[name] = (
                f"{len(hellos)} ClientHellos: the first had no X25519MLKEM768 key share"
                " (HelloRetryRequest)"
            )
        else:
            results[name] = "ok"
    except Exception as exc:
        results[name] = f"{type(exc).__name__}: {exc}"
handshake("ssl.create_default_context", ssl.create_default_context)
def urllib3_context():
    from urllib3.util.ssl_ import create_urllib3_context
    return create_urllib3_context()
handshake("urllib3 create_urllib3_context", urllib3_context)
print(json.dumps(results))
"""


def _self_signed(directory: str) -> tuple[str, str]:
    # cryptography is a core requirement; only this mode needs it.
    import datetime

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.timezone.utc)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=5))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), False)
        .sign(key, hashes.SHA256())
    )
    cert_path = os.path.join(directory, "cert.pem")
    key_path = os.path.join(directory, "key.pem")
    with open(cert_path, "wb") as f:
        f.write(cert.public_bytes(serialization.Encoding.PEM))
    with open(key_path, "wb") as f:
        f.write(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
    return cert_path, key_path


def _openssl_env(conf: str) -> dict[str, str]:
    """The probe's environment, with OPENSSL_CONF set to ``conf`` ("" keeps the image's own)."""
    return dict(os.environ, OPENSSL_CONF=conf) if conf else dict(os.environ)


def run_tls(request: dict[str, Any]) -> dict[str, Any]:
    """Handshakes with a server that accepts only PQ_GROUP, once per OPENSSL_CONF in
    ``request["client_confs"]`` ("" for the image's default), plus two controls: a client
    limited to classical groups, which must be refused (else the server is not PQ-only), and
    one with no PQ_GROUP key share, which must be reported as a HelloRetryRequest (else the
    probe cannot tell a missing key share)."""
    import ssl

    with tempfile.TemporaryDirectory(prefix="image-check-tls-") as tmp:
        cert, key = _self_signed(tmp)
        confs = {}
        for label, groups in (
            ("server", PQ_GROUP),
            ("control", CLASSICAL_GROUPS),
            ("retry", NO_PQ_KEY_SHARE_GROUPS),
        ):
            confs[label] = os.path.join(tmp, f"{label}.cnf")
            with open(confs[label], "w") as f:
                f.write(_GROUPS_CONF.format(groups=groups))
        server = subprocess.Popen(
            [sys.executable, "-c", _TLS_SERVER, cert, key],
            env=_openssl_env(confs["server"]),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert server.stdout is not None and server.stderr is not None
        try:
            line = server.stdout.readline().strip()
            if not line.isdigit():
                raise RuntimeError(
                    f"the {PQ_GROUP}-only test server did not start: "
                    f"{(line + server.stderr.read()).strip()}"
                )

            def client(conf: str) -> dict[str, str]:
                proc = subprocess.run(
                    [sys.executable, "-c", _TLS_CLIENT, cert, line],
                    env=_openssl_env(conf),
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
                if proc.returncode != 0:
                    return {"client": (proc.stdout + proc.stderr).strip()}
                return json.loads(proc.stdout.strip().splitlines()[-1])

            return {
                "openssl": ssl.OPENSSL_VERSION,
                "control": client(confs["control"]),
                "retry": client(confs["retry"]),
                "clients": {conf: client(conf) for conf in request["client_confs"]},
            }
        finally:
            server.kill()
            server.wait()


MODES: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
    "imports": run_imports,
    "build-info": run_build_info,
    "ldd": run_ldd,
    "http-health": run_http_health,
    "lambda-health": run_lambda_health,
    "tls": run_tls,
}


def main() -> None:
    request = json.loads(sys.argv[1])
    try:
        result = MODES[request["mode"]](request)
    except BaseException as exc:
        result = {"fatal": _error_text(exc)}
    sys.stdout.flush()
    print(RESULT_MARKER + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
