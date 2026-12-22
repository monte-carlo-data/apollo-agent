"""Benchmark: a trace store for RL, as Parquet files in object storage queried with DuckDB.

A store is one agent's prefix. It holds `manifest.json`, which lists every table's files by
partition, and four groups of tables:

- `raw/`      span rows as the hourly read appended them, one file per run
- `export/`   turns, steps, tool calls and their text, rebuilt from `raw/` one day at a time
- `tags/`     rows a caller sends with `put_rows`
- `derived/`  the saved result of a SELECT over the other tables

Each store gets one DuckDB connection per container. The connection can read and write only the
store's prefix and its own temp directory, and its settings are locked before any caller SQL runs.
"""

import gzip
import json
import os
import resource
import shutil
import time
import uuid
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import boto3
import duckdb

EXTENSION_DIRECTORY = os.getenv(
    "TRACE_STORE_EXTENSION_DIRECTORY", "/opt/duckdb_extensions"
)
TEMP_DIRECTORY = "/tmp/duckdb"
# A Lambda reply is capped near 6 MB. Larger results go to the store's `results/` folder.
MAX_INLINE_BYTES = 5_000_000
LEASE_SECONDS = 900
RETIRE_SECONDS = 900
CA_BUNDLES = (
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/ssl/cert.pem",
)
NARROW_ROW_GROUP = 20480
TEXT_ROW_GROUP = 2048

RAW_COLUMNS = (
    "trace_id, span_id, parent_span_id, span_name, start_time, end_time, status_code, model,"
    " conversation_id, is_llm_call, is_tool_call, prompt_tokens, completion_tokens, total_tokens,"
    " cache_read_tokens, ingested_at, span_attributes, prompts, completions"
)
NARROW_RAW_COLUMNS = RAW_COLUMNS.replace(", span_attributes, prompts, completions", "")
SNOW = "snow.ai.observability."
_TOOL_INPUT_KEYS = [
    f"{SNOW}agent.tool.sql_execution.query",
    f"{SNOW}agent.tool.custom_tool.argument.value",
    f"{SNOW}agent.tool.code_execution.argument.value",
    f"{SNOW}agent.tool.cortex_search.query",
]
_TOOL_OUTPUT_KEYS = [
    f"{SNOW}agent.tool.sql_execution.result",
    f"{SNOW}agent.tool.custom_tool.results",
    f"{SNOW}agent.tool.cortex_search.results",
]

_sessions: Dict[str, "Session"] = {}
_container_calls = 0
_boto_session: Any = None


def _paths(keys: List[str]) -> str:
    return "[" + ", ".join("'$.\"" + key + "\"'" for key in keys) + "]"


def _sql_list(values: List[str]) -> str:
    return (
        "[" + ", ".join("'" + value.replace("'", "''") + "'" for value in values) + "]"
    )


class Storage:
    """The few object reads and writes that don't go through DuckDB: the manifest and the lease."""

    def __init__(self, store_uri: str):
        self.uri = store_uri.rstrip("/")
        parsed = urlparse(self.uri)
        self.local = parsed.scheme in ("", "file")
        if self.local:
            self.root = parsed.path
        else:
            import boto3

            self.bucket, self.prefix = parsed.netloc, parsed.path.strip("/")
            self.s3 = boto3.client("s3")

    def read_json(self, key: str) -> Optional[Dict[str, Any]]:
        if self.local:
            path = os.path.join(self.root, key)
            if not os.path.exists(path):
                return None
            with open(path) as handle:
                return json.load(handle)
        try:
            body = self.s3.get_object(Bucket=self.bucket, Key=f"{self.prefix}/{key}")[
                "Body"
            ]
        except self.s3.exceptions.NoSuchKey:
            return None
        return json.loads(body.read())

    def write_bytes(self, key: str, data: bytes, only_if_absent: bool = False) -> bool:
        """Write an object. With `only_if_absent`, return False when it already exists."""
        if self.local:
            path = os.path.join(self.root, key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            try:
                with open(path, "xb" if only_if_absent else "wb") as handle:
                    handle.write(data)
            except FileExistsError:
                return False
            return True
        extra = {"IfNoneMatch": "*"} if only_if_absent else {}
        try:
            self.s3.put_object(
                Bucket=self.bucket, Key=f"{self.prefix}/{key}", Body=data, **extra
            )
        except self.s3.exceptions.ClientError as error:
            if error.response["Error"]["Code"] in (
                "PreconditionFailed",
                "ConditionalRequestConflict",
            ):
                return False
            raise
        return True

    def delete(self, keys: List[str]) -> None:
        if self.local:
            for key in keys:
                path = os.path.join(self.root, key)
                if os.path.exists(path):
                    os.remove(path)
            return
        for start in range(0, len(keys), 1000):
            self.s3.delete_objects(
                Bucket=self.bucket,
                Delete={
                    "Objects": [
                        {"Key": f"{self.prefix}/{k}"}
                        for k in keys[start : start + 1000]
                    ]
                },
            )

    def target(self, key: str) -> str:
        """The full path DuckDB writes a file to."""
        if self.local:
            os.makedirs(os.path.dirname(os.path.join(self.root, key)), exist_ok=True)
        return f"{self.uri}/{key}"

    def presigned_url(self, key: str) -> str:
        if self.local:
            return f"file://{os.path.join(self.root, key)}"
        return self.s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.bucket, "Key": f"{self.prefix}/{key}"},
            ExpiresIn=3600,
        )


def _aws_credentials() -> Any:
    """The process's AWS credentials: the Lambda role's, or a local profile's."""
    global _boto_session
    if _boto_session is None:
        _boto_session = boto3.Session()
    return _boto_session.get_credentials().get_frozen_credentials()


def _create_s3_secret(con: Any, name: str) -> str:
    """Give DuckDB the process's credentials. Returns the access key, to notice when they change."""
    credentials = _aws_credentials()
    con.execute(
        f"CREATE SECRET {name} (TYPE s3, KEY_ID ?, SECRET ?, REGION ?"
        + (", SESSION_TOKEN ?)" if credentials.token else ")"),
        [
            credentials.access_key,
            credentials.secret_key,
            os.getenv("AWS_REGION", "us-east-1"),
        ]
        + ([credentials.token] if credentials.token else []),
    )
    return credentials.access_key


class Session:
    """One store's locked DuckDB connection, with a view per table in the manifest."""

    def __init__(
        self, store_uri: str, memory_limit: Optional[str], threads: Optional[int]
    ):
        started = time.perf_counter()
        self.storage = Storage(store_uri)
        self.uri = self.storage.uri
        self.access_key: Optional[str] = None
        self.manifest_version: Optional[int] = None
        self.new = True
        self.manifest: Dict[str, Any] = {"version": 0, "tables": {}}
        config: Dict[str, Any] = (
            {"extension_directory": EXTENSION_DIRECTORY}
            if os.path.isdir(EXTENSION_DIRECTORY)
            else {}
        )
        self.con = duckdb.connect(config=config)
        con = self.con
        os.makedirs(TEMP_DIRECTORY, exist_ok=True)
        if not self.storage.local:
            con.execute("LOAD httpfs")
            self.access_key = _create_s3_secret(con, "store")
        lambda_mb = int(os.getenv("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", "0"))
        if memory_limit is None and lambda_mb:
            # Leave room for Python, the agent's imports and DuckDB's own allocations outside its
            # buffer pool.
            memory_limit = f"{max(150, int(lambda_mb * 0.6))}MB"
        if threads is None and lambda_mb:
            # Each thread that reads or writes spans with large text holds about 1 GB.
            threads = max(1, lambda_mb // 2048)
        ca_bundle = (
            None
            if self.storage.local
            else next((path for path in CA_BUNDLES if os.path.isfile(path)), None)
        )
        for statement in (
            "SET TimeZone = 'UTC'",
            f"SET memory_limit = '{memory_limit}'" if memory_limit else None,
            f"SET threads = {threads}" if threads else None,
            f"SET temp_directory = '{TEMP_DIRECTORY}'",
            "SET preserve_insertion_order = true",
            "CALL enable_logging('HTTP')",
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET allow_community_extensions = false",
            f"SET allowed_directories = ['{self.uri}/', '{TEMP_DIRECTORY}/']",
            # httpfs reads the certificate bundle on its first request, which the lockdown below
            # would refuse. The bundle is public, so a query being able to read it is harmless.
            f"SET ca_cert_file = '{ca_bundle}'" if ca_bundle else None,
            f"SET allowed_paths = ['{ca_bundle}']" if ca_bundle else None,
            "SET enable_external_access = false",
            "SET lock_configuration = true",
        ):
            if statement:
                con.execute(statement)
        self.setup_ms = (time.perf_counter() - started) * 1000

    def refresh(self) -> Dict[str, float]:
        """Read the manifest and rebuild the views when its version changed."""
        started = time.perf_counter()
        manifest = self.storage.read_json("manifest.json") or {
            "version": 0,
            "tables": {},
        }
        read_ms = (time.perf_counter() - started) * 1000
        if manifest["version"] != self.manifest_version:
            for table in self.manifest["tables"]:
                if table not in manifest["tables"]:
                    self.con.execute(f'DROP VIEW IF EXISTS "{table}"')
            for table, info in manifest["tables"].items():
                if info == self.manifest["tables"].get(table):
                    continue
                files = [
                    f"{self.uri}/{key}"
                    for part in sorted(info["files"])
                    for key in info["files"][part]
                ]
                if not files:
                    self.con.execute(f'DROP VIEW IF EXISTS "{table}"')
                    continue
                # Without union_by_name DuckDB takes the columns from the first file. With it,
                # creating the view costs a request for every file in the table.
                self.con.execute(
                    f'CREATE OR REPLACE VIEW "{table}" AS SELECT * FROM read_parquet('
                    f"{_sql_list(files)}, hive_partitioning = true)"
                )
            self.manifest, self.manifest_version = manifest, manifest["version"]
        return {
            "manifest_ms": round(read_ms, 1),
            "views_ms": round((time.perf_counter() - started) * 1000 - read_ms, 1),
        }

    def http_requests(self) -> Dict[str, int]:
        """S3 requests DuckDB made since the last call, by method."""
        try:
            rows = self.con.execute(
                "SELECT request.type, count(*) FROM duckdb_logs_parsed('HTTP') GROUP BY 1"
            ).fetchall()
            self.con.execute("CALL truncate_duckdb_logs()")
        except duckdb.Error:
            return {}
        return {str(method): count for method, count in rows}


class Publisher:
    """Collects a writer's file changes, then publishes them in one manifest update.

    The one-writer lease is held only for that update, so writers working on different
    partitions don't wait on each other's work.
    """

    def __init__(self, session: Session):
        self.session, self.storage = session, session.storage
        self.changes: List[Any] = []

    def files(self, table: str, partition: str) -> List[str]:
        return (
            self.session.manifest["tables"]
            .get(table, {"files": {}})["files"]
            .get(partition, [])
        )

    def set_files(
        self,
        table: str,
        partition: str,
        keys: Optional[List[str]],
        append: bool = False,
    ) -> None:
        """Replace a partition's files, add to them, or with `keys=None` drop the partition."""
        self.changes.append((table, partition, keys, append))

    def publish(self) -> int:
        token = {"token": uuid.uuid4().hex, "expires": time.time() + LEASE_SECONDS}
        lease = json.dumps(token).encode()
        deadline = time.time() + 120
        while not self.storage.write_bytes(
            "_writer_lease.json", lease, only_if_absent=True
        ):
            held = self.storage.read_json("_writer_lease.json")
            if held and held["expires"] < time.time():
                self.storage.delete(["_writer_lease.json"])
            elif time.time() > deadline:
                raise RuntimeError("another writer holds this store's lease")
            else:
                time.sleep(0.05)
        try:
            manifest = self.storage.read_json("manifest.json") or {
                "version": 0,
                "tables": {},
            }
            replaced: List[str] = []
            for table, partition, keys, append in self.changes:
                files = manifest["tables"].setdefault(table, {"files": {}})["files"]
                if append:
                    current = files.setdefault(partition, [])
                    current.extend(key for key in keys if key not in current)
                    continue
                replaced += [
                    key for key in files.get(partition, []) if key not in (keys or [])
                ]
                if keys is None:
                    files.pop(partition, None)
                else:
                    files[partition] = keys
            # A reader that read the manifest just before this update is still reading the files it
            # named, so replaced files are deleted by a later update, after RETIRE_SECONDS.
            now = time.time()
            retired = manifest.setdefault("retired", {})
            retired.update({key: now for key in replaced})
            # A file written again under a name that was retired is live again.
            live = {
                key
                for info in manifest["tables"].values()
                for keys in info["files"].values()
                for key in keys
            }
            for key in live & set(retired):
                del retired[key]
            expired = [key for key, at in retired.items() if at < now - RETIRE_SECONDS]
            for key in expired:
                del retired[key]
            manifest["version"] += 1
            manifest["updated_at"] = now
            self.storage.write_bytes("manifest.json", json.dumps(manifest).encode())
        finally:
            self.storage.delete(["_writer_lease.json"])
        if expired:
            self.storage.delete(expired)
        return len(replaced)


class TraceStoreClient:
    """The operations an agent or collector runs on one store. Each returns its timings."""

    def _session(
        self,
        store_uri: str,
        memory_limit: Optional[str],
        threads: Optional[int],
        fresh: bool,
    ) -> Session:
        key = store_uri.rstrip("/")
        session = _sessions.get(key)
        if fresh and session is not None:
            session.con.close()
            session = None
        current = (
            None
            if store_uri.startswith("/") or store_uri.startswith("file:")
            else _aws_credentials().access_key
        )
        if session is None or session.access_key != current:
            session = _sessions[key] = Session(store_uri, memory_limit, threads)
            session.new = True
        else:
            session.new = False
        return session

    def _run(
        self, operation: str, store_uri: str, work: Any, kwargs: Dict[str, Any]
    ) -> Dict[str, Any]:
        global _container_calls
        started = time.perf_counter()
        cold = _container_calls == 0
        _container_calls += 1
        session = self._session(
            store_uri,
            kwargs.pop("memory_limit", None),
            kwargs.pop("threads", None),
            kwargs.pop("fresh_session", False),
        )
        stats: Dict[str, Any] = {
            "operation": operation,
            "cold_container": cold,
            "new_session": session.new,
        }
        if session.new:
            stats["session_ms"] = round(session.setup_ms, 1)
        stats.update(session.refresh())
        stats["views_http"] = session.http_requests()
        work_started = time.perf_counter()
        result = work(session, stats)
        stats["work_ms"] = round((time.perf_counter() - work_started) * 1000, 1)
        stats["http"] = session.http_requests()
        stats["total_ms"] = round((time.perf_counter() - started) * 1000, 1)
        # ru_maxrss is the process's peak in KB on Linux, so it only resets with a new container.
        stats["peak_rss_mb"] = round(
            resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1
        )
        stats["tmp_mb"] = round(shutil.disk_usage("/tmp").used / 1e6, 1)
        stats["manifest_version"] = session.manifest_version
        return {**result, "stats": stats}

    # ------------------------------------------------------------------ reads

    def query(
        self,
        store_uri: str,
        sql: str,
        params: Optional[List[Any]] = None,
        max_rows: int = 10000,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Run one SELECT. Anything else is refused before it runs."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            return _select(session, stats, sql, params, max_rows)

        return self._run("query", store_uri, work, kwargs)

    def read_conversation(
        self, store_uri: str, conversation_id: str, **kwargs: Any
    ) -> Dict[str, Any]:
        """One conversation's turns, steps and tool calls with their text."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            con = session.con
            if "span_rows" in session.manifest["tables"]:
                return _read_conversation_by_run(session, stats, conversation_id)
            started = time.perf_counter()
            turns = _rows(
                con.execute(
                    "SELECT t.*, x.user_input, x.agent_response FROM turns t JOIN turn_text x"
                    " ON x.day = t.day AND x.trace_id = t.trace_id AND x.start_time = t.start_time"
                    " WHERE t.conversation_id = ? ORDER BY t.start_time",
                    [conversation_id],
                )
            )
            stats["turns_ms"] = round((time.perf_counter() - started) * 1000, 1)
            if not turns["rows"]:
                return {"turns": turns, "steps": None, "tool_calls": None}
            names = turns["columns"]
            day, trace, start, seconds = (
                names.index(c)
                for c in ("day", "trace_id", "start_time", "duration_seconds")
            )
            days = sorted({str(row[day]) for row in turns["rows"]})
            traces = [row[trace] for row in turns["rows"]]
            low = min(row[start] for row in turns["rows"])
            # A turn's spans start inside the turn. The files are sorted by start time, so this
            # range lets DuckDB skip the row groups of other turns.
            high_seconds = max(row[seconds] or 0 for row in turns["rows"]) + 60
            high = max(row[start] for row in turns["rows"])
            where = (
                f" WHERE s.day IN {tuple(days) if len(days) > 1 else '(' + repr(days[0]) + ')'}"
                f" AND s.start_time BETWEEN TIMESTAMPTZ '{low}' AND TIMESTAMPTZ '{high}' + INTERVAL {int(high_seconds)} SECOND"
                f" AND s.trace_id IN {_sql_list(traces).replace('[', '(').replace(']', ')')}"
            )
            started = time.perf_counter()
            steps = _rows(
                con.execute(
                    "SELECT s.*, m.messages FROM steps s LEFT JOIN (SELECT day, span_id, start_time, trace_id,"
                    " list({'position': position, 'role': role, 'content': content} ORDER BY position) AS messages"
                    f" FROM step_messages s {where} GROUP BY ALL) m"
                    " ON m.day = s.day AND m.span_id = s.span_id AND m.trace_id = s.trace_id"
                    + where
                    + " ORDER BY s.start_time"
                )
            )
            stats["steps_ms"] = round((time.perf_counter() - started) * 1000, 1)
            started = time.perf_counter()
            calls = _rows(
                con.execute(
                    "SELECT s.*, x.input, x.output FROM tool_calls s LEFT JOIN (SELECT * FROM tool_call_text s"
                    + where
                    + ") x"
                    " ON x.day = s.day AND x.span_id = s.span_id AND x.trace_id = s.trace_id"
                    + where
                    + " ORDER BY s.start_time"
                )
            )
            stats["tool_calls_ms"] = round((time.perf_counter() - started) * 1000, 1)
            return _deliver(
                session, stats, {"turns": turns, "steps": steps, "tool_calls": calls}
            )

        return self._run("read_conversation", store_uri, work, kwargs)

    def status(self, store_uri: str, **kwargs: Any) -> Dict[str, Any]:
        """The manifest: every table's partitions and file counts."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            tables = {
                name: {
                    "partitions": len(info["files"]),
                    "files": sum(len(v) for v in info["files"].values()),
                }
                for name, info in session.manifest["tables"].items()
            }
            return {"version": session.manifest.get("version"), "tables": tables}

        return self._run("status", store_uri, work, kwargs)

    # ----------------------------------------------------------------- writes

    def append_raw(
        self,
        store_uri: str,
        day: str,
        run: str,
        source_uri: str,
        source_where: str,
        replace: bool = False,
        sort: bool = True,
        extract: bool = False,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Write one run's new span rows as a new raw file. Existing files are not touched.

        With `extract`, the run's small span rows and its text are also written, each as one new
        file, so that `rebuild` never has to read the raw text.

        In production the rows come from the hourly read of Snowflake. Here they come from a slice
        of a simulated store's file, read on a separate connection because it is outside the store.
        """

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            key = f"raw/day={day}/run={run}.parquet"
            source = duckdb.connect(
                config=(
                    {"extension_directory": EXTENSION_DIRECTORY}
                    if os.path.isdir(EXTENSION_DIRECTORY)
                    else {}
                )
            )
            if not session.storage.local:
                source.execute("LOAD httpfs")
                _create_s3_secret(source, "s")
            limit = session.con.execute(
                "SELECT current_setting('memory_limit')"
            ).fetchall()[0][0]
            threads = session.con.execute(
                "SELECT current_setting('threads')"
            ).fetchall()[0][0]
            source.execute(
                f"SET memory_limit = '{limit}'; SET threads = {threads}; SET temp_directory = '{TEMP_DIRECTORY}';"
                f" SET TimeZone = 'UTC'; SET preserve_insertion_order = {'true' if sort else 'false'}"
            )
            # The simulated spans have no cache reads and no failures, so make some from the span
            # id: 70% of model calls read 90% of their prompt from the cache, 2% of tool calls fail.
            rows = source.execute(
                f"COPY (SELECT trace_id, span_id, parent_span_id, span_name,"
                f" start_time::TIMESTAMPTZ AS start_time, end_time::TIMESTAMPTZ AS end_time,"
                f" CASE WHEN is_tool_call AND hash(span_id) % 50 = 0 THEN 2 ELSE status_code END AS status_code, model,"
                f" conversation_id, is_llm_call, is_tool_call, prompt_tokens, completion_tokens, total_tokens,"
                f" CASE WHEN is_llm_call AND hash(span_id) % 10 < 7 THEN (prompt_tokens * 0.9)::UINTEGER WHEN is_llm_call THEN 0 END AS cache_read_tokens,"
                f" ingested_at::TIMESTAMPTZ AS ingested_at, span_attributes, prompts, completions"
                f" FROM read_parquet('{source_uri}') WHERE {source_where}{' ORDER BY start_time, trace_id' if sort else ''})"
                f" TO '{session.storage.target(key)}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {TEXT_ROW_GROUP})"
            ).fetchall()[0][0]
            source.close()
            publisher = Publisher(session)
            publisher.set_files("raw", f"day={day}", [key], append=not replace)
            if extract:
                started = time.perf_counter()
                _extract_run(session, publisher, key, day, run, replace)
                stats["extract_ms"] = round((time.perf_counter() - started) * 1000, 1)
            publisher.publish()
            return {"rows": rows, "file": key}

        return self._run("append_raw", store_uri, work, kwargs)

    def append_raw_rows(
        self,
        store_uri: str,
        day: str,
        run: str,
        columns: List[str],
        rows: List[List[Any]],
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Write span rows the caller read from the warehouse as a new raw file.

        The rows hold every raw column except prompts and completions, with times as ISO text.
        """

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            import pyarrow as pa

            batch = pa.table(
                {name: [row[i] for row in rows] for i, name in enumerate(columns)}
            )
            session.con.register("raw_rows_batch", batch)
            key = f"raw/day={day}/run={run}.parquet"
            try:
                session.con.execute(
                    "COPY (SELECT trace_id, span_id, parent_span_id, span_name, start_time::TIMESTAMPTZ AS start_time,"
                    " end_time::TIMESTAMPTZ AS end_time, status_code::UTINYINT AS status_code, model, conversation_id,"
                    " is_llm_call::BOOLEAN AS is_llm_call, is_tool_call::BOOLEAN AS is_tool_call,"
                    " prompt_tokens::UINTEGER AS prompt_tokens, completion_tokens::UINTEGER AS completion_tokens,"
                    " total_tokens::UINTEGER AS total_tokens, cache_read_tokens::UINTEGER AS cache_read_tokens,"
                    " ingested_at::TIMESTAMPTZ AS ingested_at, span_attributes,"
                    ' []::STRUCT(message VARCHAR, "position" USMALLINT, "role" VARCHAR)[] AS prompts,'
                    ' []::STRUCT(message VARCHAR, "position" USMALLINT, "role" VARCHAR,'
                    ' tool_calls STRUCT(id VARCHAR, "name" VARCHAR, arguments VARCHAR)[])[] AS completions'
                    f" FROM raw_rows_batch ORDER BY start_time, trace_id) TO '{session.storage.target(key)}'"
                    f" (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {TEXT_ROW_GROUP})"
                )
            finally:
                session.con.unregister("raw_rows_batch")
            publisher = Publisher(session)
            publisher.set_files(
                "raw",
                f"day={day}",
                [f for f in publisher.files("raw", f"day={day}") if f != key] + [key],
            )
            publisher.publish()
            return {"rows": len(rows), "file": key}

        return self._run("append_raw_rows", store_uri, work, kwargs)

    def compact(self, store_uri: str, day: str, **kwargs: Any) -> Dict[str, Any]:
        """Merge a day's raw files into one, keeping the latest copy of each span."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            publisher = Publisher(session)
            files = list(publisher.files("raw", f"day={day}"))
            key = f"raw/day={day}/run=all-{uuid.uuid4().hex[:8]}.parquet"
            rows = session.con.execute(
                f"COPY (SELECT {RAW_COLUMNS} FROM {_latest_spans(session, files, RAW_COLUMNS)})"
                f" TO '{session.storage.target(key)}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {TEXT_ROW_GROUP})"
            ).fetchall()[0][0]
            publisher.set_files("raw", f"day={day}", [key])
            publisher.publish()
            return {"rows": rows, "files_merged": len(files)}

        return self._run("compact", store_uri, work, kwargs)

    def rebuild(
        self,
        store_uri: str,
        day: str,
        tables: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Build the day's export tables from its raw files."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            con = session.con
            publisher = Publisher(session)
            if publisher.files("span_rows", f"day={day}"):
                return _rebuild_from_span_rows(session, publisher, stats, day)
            files = list(publisher.files("raw", f"day={day}"))
            suffix = uuid.uuid4().hex[:8]
            out: Dict[str, int] = {}

            def write(table: str, select: str, row_group: int) -> None:
                if tables and table not in tables:
                    return
                started = time.perf_counter()
                key = f"export/{table}/day={day}/part-{suffix}.parquet"
                out[table] = con.execute(
                    f"COPY ({select}) TO '{session.storage.target(key)}'"
                    f" (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {row_group})"
                ).fetchall()[0][0]
                publisher.set_files(table, f"day={day}", [key])
                stats[f"{table}_ms"] = round((time.perf_counter() - started) * 1000, 1)

            narrow = _latest_spans(session, files, NARROW_RAW_COLUMNS)
            started = time.perf_counter()
            con.execute(
                f"CREATE OR REPLACE TEMP TABLE day_spans AS SELECT * FROM {narrow}"
            )
            stats["narrow_read_ms"] = round((time.perf_counter() - started) * 1000, 1)
            started = time.perf_counter()
            anchor = "span_name = 'AgentV2RequestResponseInfo'"
            anchor_keys = [
                f"{SNOW}object.version.name",
                "ai.observability.record_root.input",
                "ai.observability.record_root.output",
            ]
            con.execute(
                "CREATE OR REPLACE TEMP TABLE day_turns AS SELECT trace_id, conversation_id, start_time, end_time, status_code,"
                f" json_extract_string(span_attributes, {_paths(anchor_keys)}) AS a"
                f" FROM {_latest_spans(session, files, 'trace_id, conversation_id, start_time, end_time, status_code, span_attributes', where=anchor)}"
            )
            stats["turn_spans_ms"] = round((time.perf_counter() - started) * 1000, 1)
            write(
                "turns",
                "SELECT t.conversation_id, t.trace_id, t.start_time, epoch(t.end_time - t.start_time) AS duration_seconds,"
                " t.a[1] AS agent_version, r.tokens, r.errors_count, r.spans, now() AS exported_at"
                " FROM day_turns t LEFT JOIN (SELECT trace_id, sum(total_tokens) AS tokens,"
                " count(*) FILTER (status_code = 2) AS errors_count, count(*) AS spans FROM day_spans GROUP BY 1) r USING (trace_id)"
                " ORDER BY t.start_time, t.conversation_id",
                NARROW_ROW_GROUP,
            )
            write(
                "turn_text",
                "SELECT trace_id, start_time, a[2] AS user_input, a[3] AS agent_response FROM day_turns ORDER BY start_time, trace_id",
                TEXT_ROW_GROUP,
            )
            write(
                "steps",
                "SELECT trace_id, span_id, parent_span_id, span_name, start_time, end_time, prompt_tokens, completion_tokens,"
                " total_tokens, cache_read_tokens, model, status_code FROM day_spans WHERE is_llm_call ORDER BY start_time, trace_id",
                NARROW_ROW_GROUP,
            )
            started = time.perf_counter()
            con.execute(
                "CREATE OR REPLACE TEMP TABLE day_tools AS SELECT trace_id, span_id, parent_span_id, span_name, start_time, end_time, status_code,"
                f" json_extract_string(span_attributes, {_paths(_TOOL_INPUT_KEYS)}) AS i, json_extract_string(span_attributes, {_paths(_TOOL_OUTPUT_KEYS)}) AS o"
                f" FROM {_latest_spans(session, files, 'trace_id, span_id, parent_span_id, span_name, start_time, end_time, status_code, span_attributes', where='is_tool_call')}"
            )
            stats["tool_spans_ms"] = round((time.perf_counter() - started) * 1000, 1)
            tool = "coalesce(i[1], i[2], i[3], i[4])", "coalesce(o[1], o[2], o[3])"
            write(
                "tool_calls",
                f"SELECT trace_id, span_id, parent_span_id, span_name AS name, start_time, end_time, status_code,"
                f" length({tool[0]}) AS input_chars, length({tool[1]}) AS output_chars, md5({tool[0]}) AS input_hash"
                " FROM day_tools ORDER BY start_time, trace_id",
                NARROW_ROW_GROUP,
            )
            write(
                "tool_call_text",
                f"SELECT trace_id, span_id, start_time, {tool[0]} AS input, {tool[1]} AS output FROM day_tools ORDER BY start_time, trace_id",
                TEXT_ROW_GROUP,
            )
            # A model step's prompts replay the whole conversation, so only its completions and
            # its thinking text are kept.
            think = [
                f"{SNOW}agent.planning.thinking_response",
                f"{SNOW}agent.planning.query",
            ]
            write(
                "step_messages",
                "SELECT trace_id, span_id, start_time, m.position, m.role, m.message AS content FROM (SELECT trace_id, span_id, start_time,"
                " unnest(list_concat(completions, [{'message': t[1], 'position': 100::USMALLINT, 'role': 'thinking', 'tool_calls': NULL},"
                " {'message': t[2], 'position': 101::USMALLINT, 'role': 'query', 'tool_calls': NULL}])) AS m"
                f" FROM (SELECT trace_id, span_id, start_time, completions, json_extract_string(span_attributes, {_paths(think)}) AS t"
                f" FROM {_latest_spans(session, files, 'trace_id, span_id, start_time, completions, span_attributes', where='is_llm_call')}))"
                " WHERE m.message IS NOT NULL",
                TEXT_ROW_GROUP,
            )
            con.execute(
                "DROP TABLE IF EXISTS day_spans; DROP TABLE IF EXISTS day_turns; DROP TABLE IF EXISTS day_tools"
            )
            publisher.publish()
            return {"rows": out, "raw_files": len(files)}

        return self._run("rebuild", store_uri, work, kwargs)

    def create_table(
        self,
        store_uri: str,
        name: str,
        select_sql: str,
        partition: str,
        sort_by: str,
        params: Optional[List[Any]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Save a SELECT's result as one partition of a derived table."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            _require_select(session, select_sql)
            if (
                not name.replace("_", "").isalnum()
                or not partition.replace("=", "").replace("-", "").isalnum()
            ):
                raise ValueError("bad table or partition name")
            key = f"derived/{name}/{partition}/part-{uuid.uuid4().hex[:8]}.parquet"
            rows = session.con.execute(
                f"COPY (SELECT * FROM ({select_sql}) ORDER BY {sort_by}) TO '{session.storage.target(key)}'"
                f" (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {NARROW_ROW_GROUP})",
                params or [],
            ).fetchall()[0][0]
            publisher = Publisher(session)
            publisher.set_files(name, partition, [key])
            publisher.publish()
            return {"rows": rows, "file": key}

        return self._run("create_table", store_uri, work, kwargs)

    def put_rows(
        self,
        store_uri: str,
        table: str,
        partition: str,
        columns: List[str],
        rows: List[List[Any]],
        replace: bool = False,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """Write rows the caller sends as one new file of a tag table."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            import pyarrow as pa

            if (
                not table.replace("_", "").isalnum()
                or not partition.replace("=", "").replace("-", "").isalnum()
            ):
                raise ValueError("bad table or partition name")
            batch = pa.table(
                {name: [row[i] for row in rows] for i, name in enumerate(columns)}
            )
            session.con.register("put_rows_batch", batch)
            key = f"tags/{table}/{partition}/part-{uuid.uuid4().hex[:8]}.parquet"
            try:
                session.con.execute(
                    f"COPY (SELECT * FROM put_rows_batch) TO '{session.storage.target(key)}' (FORMAT parquet, COMPRESSION zstd)"
                )
            finally:
                session.con.unregister("put_rows_batch")
            publisher = Publisher(session)
            publisher.set_files(table, partition, [key], append=not replace)
            publisher.publish()
            return {"rows": len(rows), "file": key}

        return self._run("put_rows", store_uri, work, kwargs)

    def drop_partitions(
        self, store_uri: str, table: str, partitions: List[str], **kwargs: Any
    ) -> Dict[str, Any]:
        """Remove partitions from a table and delete their files. This is how retention runs."""

        def work(session: Session, stats: Dict[str, Any]) -> Dict[str, Any]:
            publisher = Publisher(session)
            for partition in partitions:
                publisher.set_files(table, partition, None)
            return {"files_deleted": publisher.publish()}

        return self._run("drop_partitions", store_uri, work, kwargs)


_ANCHOR = "span_name = 'AgentV2RequestResponseInfo'"
_ANCHOR_KEYS = [
    f"{SNOW}object.version.name",
    "ai.observability.record_root.input",
    "ai.observability.record_root.output",
]
_THINKING_KEYS = [
    f"{SNOW}agent.planning.thinking_response",
    f"{SNOW}agent.planning.query",
]
_TOOL_INPUT = "coalesce(i[1], i[2], i[3], i[4])"
_TOOL_OUTPUT = "coalesce(o[1], o[2], o[3])"


def _extract_run(
    session: Session,
    publisher: Publisher,
    raw_key: str,
    day: str,
    run: str,
    replace: bool,
) -> None:
    """From one run's raw file, write the run's small span rows and its text, one file each.

    Only this run's rows are in hand, so the work is small whatever the day's size. The text
    files are final: nothing rewrites them. A span that two runs both read is in both runs' text
    files, and the tables that `rebuild` writes say which run's copy to read.
    """
    con = session.con
    source = f"read_parquet('{session.uri}/{raw_key}')"

    def write(table: str, select: str, row_group: int) -> None:
        key = f"hourly/{table}/day={day}/run={run}/part.parquet"
        con.execute(
            f"COPY ({select}) TO '{session.storage.target(key)}'"
            f" (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {row_group})"
        )
        publisher.set_files(table, f"day={day}", [key], append=not replace)

    con.execute(
        "CREATE OR REPLACE TEMP TABLE run_turns AS SELECT trace_id, span_id, start_time,"
        f" json_extract_string(span_attributes, {_paths(_ANCHOR_KEYS)}) AS a FROM {source} WHERE {_ANCHOR}"
    )
    con.execute(
        "CREATE OR REPLACE TEMP TABLE run_tools AS SELECT trace_id, span_id, start_time,"
        f" {_TOOL_INPUT} AS input, {_TOOL_OUTPUT} AS output FROM (SELECT trace_id, span_id, start_time,"
        f" json_extract_string(span_attributes, {_paths(_TOOL_INPUT_KEYS)}) AS i,"
        f" json_extract_string(span_attributes, {_paths(_TOOL_OUTPUT_KEYS)}) AS o FROM {source} WHERE is_tool_call)"
    )
    write(
        "span_rows",
        f"SELECT r.*, t.a[1] AS agent_version, length(c.input) AS tool_input_chars,"
        f" length(c.output) AS tool_output_chars, md5(c.input) AS tool_input_hash"
        f" FROM (SELECT {NARROW_RAW_COLUMNS} FROM {source}) r"
        " LEFT JOIN run_turns t ON t.trace_id = r.trace_id AND t.span_id = r.span_id AND r.span_name = 'AgentV2RequestResponseInfo'"
        " LEFT JOIN run_tools c ON c.trace_id = r.trace_id AND c.span_id = r.span_id AND r.is_tool_call"
        " ORDER BY r.start_time, r.trace_id",
        NARROW_ROW_GROUP,
    )
    write(
        "turn_text",
        "SELECT trace_id, start_time, a[2] AS user_input, a[3] AS agent_response FROM run_turns ORDER BY start_time, trace_id",
        TEXT_ROW_GROUP,
    )
    write(
        "tool_call_text",
        "SELECT trace_id, span_id, start_time, input, output FROM run_tools ORDER BY start_time, trace_id",
        TEXT_ROW_GROUP,
    )
    write(
        "step_messages",
        _step_messages_select(f"{source} WHERE is_llm_call"),
        TEXT_ROW_GROUP,
    )
    con.execute("DROP TABLE run_turns; DROP TABLE run_tools")


def _step_messages_select(llm_spans: str) -> str:
    """A model step's prompts replay the whole conversation, so only its completions and its
    thinking text are kept."""
    return (
        "SELECT trace_id, span_id, start_time, m.position, m.role, m.message AS content FROM (SELECT trace_id, span_id, start_time,"
        " unnest(list_concat(completions, [{'message': t[1], 'position': 100::USMALLINT, 'role': 'thinking', 'tool_calls': NULL},"
        " {'message': t[2], 'position': 101::USMALLINT, 'role': 'query', 'tool_calls': NULL}])) AS m"
        f" FROM (SELECT trace_id, span_id, start_time, completions, json_extract_string(span_attributes, {_paths(_THINKING_KEYS)}) AS t"
        f" FROM {llm_spans}))"
        " WHERE m.message IS NOT NULL"
    )


def _rebuild_from_span_rows(
    session: Session, publisher: Publisher, stats: Dict[str, Any], day: str
) -> Dict[str, Any]:
    """Build the day's turns, steps and tool calls from the runs' small span rows. No text is read."""
    con = session.con
    files = [
        f"{session.uri}/{key}" for key in publisher.files("span_rows", f"day={day}")
    ]
    suffix = uuid.uuid4().hex[:8]
    out: Dict[str, int] = {}
    started = time.perf_counter()
    # A span that two runs both read is kept once, from the later run.
    con.execute(
        "CREATE OR REPLACE TEMP TABLE day_spans AS SELECT * EXCLUDE (day) FROM"
        f" read_parquet({_sql_list(files)}, hive_partitioning = true)"
        " QUALIFY row_number() OVER (PARTITION BY trace_id, span_id, span_name ORDER BY ingested_at DESC, run DESC) = 1"
    )
    stats["narrow_read_ms"] = round((time.perf_counter() - started) * 1000, 1)

    def write(table: str, select: str) -> None:
        started = time.perf_counter()
        key = f"export/{table}/day={day}/part-{suffix}.parquet"
        out[table] = con.execute(
            f"COPY ({select}) TO '{session.storage.target(key)}'"
            f" (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE {NARROW_ROW_GROUP})"
        ).fetchall()[0][0]
        publisher.set_files(table, f"day={day}", [key])
        stats[f"{table}_ms"] = round((time.perf_counter() - started) * 1000, 1)

    write(
        "turns",
        "SELECT t.conversation_id, t.trace_id, t.start_time, epoch(t.end_time - t.start_time) AS duration_seconds,"
        " t.agent_version, r.tokens, r.errors_count, r.spans, now() AS exported_at, t.run"
        f" FROM (SELECT * FROM day_spans WHERE {_ANCHOR}) t LEFT JOIN (SELECT trace_id, sum(total_tokens) AS tokens,"
        " count(*) FILTER (status_code = 2) AS errors_count, count(*) AS spans FROM day_spans GROUP BY 1) r USING (trace_id)"
        " ORDER BY t.start_time, t.conversation_id",
    )
    write(
        "steps",
        "SELECT trace_id, span_id, parent_span_id, span_name, start_time, end_time, prompt_tokens, completion_tokens,"
        " total_tokens, cache_read_tokens, model, status_code, run FROM day_spans WHERE is_llm_call ORDER BY start_time, trace_id",
    )
    write(
        "tool_calls",
        "SELECT trace_id, span_id, parent_span_id, span_name AS name, start_time, end_time, status_code,"
        " tool_input_chars AS input_chars, tool_output_chars AS output_chars, tool_input_hash AS input_hash, run"
        " FROM day_spans WHERE is_tool_call ORDER BY start_time, trace_id",
    )
    con.execute("DROP TABLE day_spans")
    publisher.publish()
    return {"rows": out, "run_files": len(files)}


def _read_conversation_by_run(
    session: Session, stats: Dict[str, Any], conversation_id: str
) -> Dict[str, Any]:
    """One conversation from a store whose text is in one file per run.

    The turns, steps and tool calls are read first. Each row names the run that holds its text,
    so only those runs' text files are opened.
    """
    con = session.con
    started = time.perf_counter()
    turns = _rows(
        con.execute(
            "SELECT * FROM turns WHERE conversation_id = ? ORDER BY start_time",
            [conversation_id],
        )
    )
    if not turns["rows"]:
        return {"turns": turns, "steps": None, "tool_calls": None}
    names = turns["columns"]
    day, trace, start, seconds = (
        names.index(c) for c in ("day", "trace_id", "start_time", "duration_seconds")
    )
    days = _sql_list(sorted({str(row[day]) for row in turns["rows"]}))[1:-1]
    traces = _sql_list([row[trace] for row in turns["rows"]])[1:-1]
    low = min(row[start] for row in turns["rows"])
    high = max(row[start] for row in turns["rows"])
    high_seconds = int(max(row[seconds] or 0 for row in turns["rows"]) + 60)
    where = (
        f" WHERE s.day IN ({days})"
        f" AND s.start_time BETWEEN TIMESTAMPTZ '{low}' AND TIMESTAMPTZ '{high}' + INTERVAL {high_seconds} SECOND"
        f" AND s.trace_id IN ({traces})"
    )
    steps = _rows(con.execute(f"SELECT s.* FROM steps s{where} ORDER BY s.start_time"))
    calls = _rows(
        con.execute(f"SELECT s.* FROM tool_calls s{where} ORDER BY s.start_time")
    )
    stats["narrow_ms"] = round((time.perf_counter() - started) * 1000, 1)

    def add_text(
        part: Dict[str, Any], key: str, select: str, added: List[str], tail: str = ""
    ) -> None:
        columns = part["columns"]
        position, run = columns.index(key), columns.index("run")
        runs = ", ".join(sorted({repr(row[run]) for row in part["rows"]}))
        found = {}
        if runs:
            for row in con.execute(
                f"{select}{where} AND s.run IN ({runs}){tail}"
            ).fetchall():
                found[(row[0], row[1])] = list(row[2:])
        part["columns"] = columns + added
        for row in part["rows"]:
            row.extend(found.get((row[position], row[run]), [None] * len(added)))

    started = time.perf_counter()
    add_text(
        turns,
        "trace_id",
        "SELECT s.trace_id, s.run, s.user_input, s.agent_response FROM turn_text s",
        ["user_input", "agent_response"],
    )
    stats["turns_ms"] = round((time.perf_counter() - started) * 1000, 1)
    started = time.perf_counter()
    add_text(
        steps,
        "span_id",
        "SELECT span_id, run, messages FROM (SELECT s.span_id, s.run,"
        " list({'position': s.position, 'role': s.role, 'content': s.content} ORDER BY s.position) AS messages"
        " FROM step_messages s",
        ["messages"],
        " GROUP BY ALL)",
    )
    stats["steps_ms"] = round((time.perf_counter() - started) * 1000, 1)
    started = time.perf_counter()
    add_text(
        calls,
        "span_id",
        "SELECT s.span_id, s.run, s.input, s.output FROM tool_call_text s",
        ["input", "output"],
    )
    stats["tool_calls_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return _deliver(
        session, stats, {"turns": turns, "steps": steps, "tool_calls": calls}
    )


def _latest_spans(
    session: Session, files: List[str], columns: str, where: Optional[str] = None
) -> str:
    """A subquery over a day's raw files that keeps the latest copy of each span.

    A span can be in two run files, because each run reads a little before its last position. The
    copies to keep are found from the narrow columns alone, then joined back, so the large text
    columns are never sorted. Rows come back in file order, which is close to start-time order.
    """
    source = f"read_parquet({_sql_list([f'{session.uri}/{key}' for key in files])}, filename = true)"
    condition = f" WHERE {where}" if where else ""
    if len(files) == 1:
        return f"(SELECT {columns} FROM {source}{condition})"
    return (
        f"(SELECT {columns} FROM {source} r SEMI JOIN (SELECT trace_id, span_id, span_name,"
        f" arg_max(filename, (ingested_at, filename)) AS filename FROM {source}{condition} GROUP BY ALL) k"
        f" ON r.trace_id = k.trace_id AND r.span_id = k.span_id AND r.span_name = k.span_name AND r.filename = k.filename"
        f"{condition})"
    )


def _require_select(session: Session, sql: str) -> None:
    """Refuse anything that is not exactly one SELECT. DuckDB's serializer accepts nothing else."""
    parsed = json.loads(
        session.con.execute("SELECT json_serialize_sql(?)", [sql]).fetchall()[0][0]
    )
    if parsed.get("error"):
        raise ValueError(f"only a SELECT is allowed: {parsed.get('error_message')}")
    if len(parsed["statements"]) != 1:
        raise ValueError("exactly one statement is allowed")


def _rows(cursor: Any, max_rows: Optional[int] = None) -> Dict[str, Any]:
    columns = [column[0] for column in cursor.description]
    rows = cursor.fetchmany(max_rows + 1) if max_rows else cursor.fetchall()
    truncated = bool(max_rows) and len(rows) > max_rows
    return {
        "columns": columns,
        "rows": [list(row) for row in rows[:max_rows]],
        "truncated": truncated,
    }


def _select(
    session: Session,
    stats: Dict[str, Any],
    sql: str,
    params: Optional[List[Any]],
    max_rows: int,
) -> Dict[str, Any]:
    _require_select(session, sql)
    started = time.perf_counter()
    result = _rows(session.con.execute(sql, params or []), max_rows)
    stats["sql_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return _deliver(session, stats, result)


def _deliver(
    session: Session, stats: Dict[str, Any], result: Dict[str, Any]
) -> Dict[str, Any]:
    """Return the result inline, or as a gzip file in the store when it is over the inline cap."""
    started = time.perf_counter()
    body = json.dumps(result, default=str)
    stats["result_bytes"] = len(body)
    if len(body) <= MAX_INLINE_BYTES:
        stats["serialize_ms"] = round((time.perf_counter() - started) * 1000, 1)
        return json.loads(body)
    key = f"results/{uuid.uuid4().hex}.json.gz"
    session.storage.write_bytes(key, gzip.compress(body.encode(), compresslevel=3))
    stats["serialize_ms"] = round((time.perf_counter() - started) * 1000, 1)
    return {"result_key": key, "result_url": session.storage.presigned_url(key)}
