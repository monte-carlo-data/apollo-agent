import dataclasses
import logging
from datetime import date, datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from apollo.integrations.base_proxy_client import BaseProxyClient
from apollo.integrations.custom_etl.custom_etl_connector_loader import (
    get_custom_etl_connector_registry,
    load_connector_module,
    load_manifest,
)

logger = logging.getLogger(__name__)

_ATTR_CONNECT_ARGS = "connect_args"


def _apply_status_mapping(event: Dict[str, Any], mapping: Dict[str, str]) -> None:
    """Normalize a run/task-run event's status using the manifest mapping.

    Preserves the original vendor status as ``raw_status``. Case-insensitive
    key lookup. Unmapped statuses normalize to ``"unknown"``.

    Mapping values are validated at build time (generate_agent_image.py) and
    at monolith registration time — no runtime validation here.
    """
    vendor_status = event.get("status", "")
    if not vendor_status:
        return

    # Case-insensitive lookup
    lowered = vendor_status.lower()
    normalized = "unknown"
    for key, value in mapping.items():
        if key.lower() == lowered:
            normalized = value.lower()
            break

    event["raw_status"] = vendor_status
    event["status"] = normalized


def _serialize(obj: Any) -> Any:
    """Serialize connector model objects to JSON-compatible dicts.

    Handles dataclasses (via ``dataclasses.asdict``), objects with ``__dict__``,
    and primitive/collection types.  ``None`` values are stripped from the
    top-level dict so the response stays compact — downstream consumers treat
    absent keys as null anyway.

    Serialization is fully recursive and field-name-agnostic: it preserves the
    nested structure of whatever the connector returns.  For ETL metadata this
    means the nested ``group`` object and the ``tasks`` array (each with its own
    nested ``inputs``/``outputs``/``*_source_ids``) come through unflattened, and
    ``schedule.event_trigger``/``attributes``/``raw`` dicts are emitted as dicts.
    Because it never references model field names, new fields added by a
    connector are carried through automatically rather than dropped.

    ``Enum`` members serialize to their ``.value`` (e.g. ``schedule.kind``,
    ``asset_ref.asset_type``/``role``) and ``datetime``/``date`` to ISO-8601
    strings (e.g. ``schedule.next_run_at``).
    """
    if obj is None:
        return None
    if isinstance(obj, Enum):
        return _serialize(obj.value)
    if isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, list):
        return [_serialize(item) for item in obj]
    if isinstance(obj, dict):
        return {k: _serialize(v) for k, v in obj.items() if v is not None}
    try:
        if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
            return {
                k: _serialize(v)
                for k, v in dataclasses.asdict(obj).items()
                if v is not None
            }
    except Exception:
        pass
    if hasattr(obj, "__dict__"):
        return {
            k: _serialize(v)
            for k, v in obj.__dict__.items()
            if not k.startswith("_") and v is not None
        }
    return str(obj)


class CustomEtlProxyClient(BaseProxyClient):
    """
    Proxy client for custom ETL connectors loaded from
    /opt/custom-etl-connectors/{name}/.

    The connector module must define a standalone ``Connector`` class: no
    base class is required, and the client does not check the class's
    type, only calls the methods below. The client constructs it with no
    arguments, sets ``credentials`` to the ``connect_args`` dict and calls
    ``setup_connection()``; it calls ``fetch_metadata`` and
    ``fetch_run_details`` on demand, and ``close_connection()`` when it
    closes.
    """

    def __init__(
        self,
        credentials: Optional[Dict],
        connector_dir: str,
        **kwargs: Any,
    ):
        if not credentials or _ATTR_CONNECT_ARGS not in credentials:
            raise ValueError(
                f"Custom ETL connector agent client requires "
                f"{_ATTR_CONNECT_ARGS} in credentials"
            )

        module = load_connector_module(connector_dir)
        self._connector = module.Connector()

        self._connector.credentials = credentials[_ATTR_CONNECT_ARGS]
        self._connector.setup_connection()
        self._manifest = load_manifest(connector_dir)

        logger.info("Opened custom ETL connector from %s", connector_dir)

    @property
    def wrapped_client(self):
        return self._connector

    def test_connection(self) -> Dict[str, bool]:
        """Connection is established in __init__; if we got here it succeeded."""
        return {"success": True}

    def fetch_etl_assets(
        self,
        limit: int = 1000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Fetch ETL asset metadata from the connector.

        Delegates to the connector's ``fetch_metadata`` and serializes the
        returned model objects into the unified ETL asset shape expected by
        the data-collector.
        """
        assets = self._connector.fetch_metadata(limit=limit, offset=offset)
        return {"all_results": [_serialize(a) for a in assets]}

    def fetch_etl_runs(
        self,
        window_start: str,
        window_end: str,
        job_ids: Optional[List[str]] = None,
        job_run_ids: Optional[List[str]] = None,
        limit: int = 1000,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """Fetch ETL run events from the connector.

        ``window_start``/``window_end`` are the pinned run-collection window
        (YET-1690). They arrive as ISO-8601 UTC strings (the wire is JSON, which
        has no datetime type) and are deserialized here into tz-aware ``datetime``
        objects for the connector's ``fetch_run_details``, which filters
        ``window_start <= t < window_end`` against those fixed bounds — the pin is
        what stops the window sliding across paginated invocations. The
        data-collector owns and validates the wire format, so this is a plain
        parse, not re-validation.  ``job_run_ids`` maps to ``run_ids``.  When
        ``job_ids`` is provided, results are post-filtered to include only runs
        whose ``job_source_id`` is in the set.

        When the manifest declares ``run_status_mapping``, vendor statuses
        are normalized post-fetch: the original vendor value is preserved
        as ``raw_status`` and ``status`` is replaced with the canonical MC
        value.  Unmapped statuses normalize to ``"unknown"``.  This is
        Option A (agent-side normalization) — diverges from native
        integrations which normalize in the monolith.
        """
        runs = self._connector.fetch_run_details(
            run_ids=job_run_ids,
            window_start=datetime.fromisoformat(window_start),
            window_end=datetime.fromisoformat(window_end),
            limit=limit,
            offset=offset,
        )
        if job_ids:
            allowed = set(job_ids)
            runs = [r for r in runs if r.get("job_source_id") in allowed]

        run_mapping = self._manifest.get("run_status_mapping")
        task_mapping = self._manifest.get("task_run_status_mapping") or run_mapping
        if run_mapping:
            for run in runs:
                _apply_status_mapping(run, run_mapping)
                for task_run in run.get("task_runs", []):
                    _apply_status_mapping(task_run, task_mapping or run_mapping)

        return {"all_results": [_serialize(r) for r in runs]}

    def get_manifest(self) -> Dict:
        """Return the manifest from manifest.json (excluding credentials_schema)."""
        result = dict(self._manifest)
        result.pop("credentials_schema", None)
        return result

    @staticmethod
    def get_custom_etl_connector_types() -> List[Dict[str, str]]:
        """
        Return a lightweight list of supported custom ETL connector types.

        Each entry contains:
          - type: the connection_type identifier from the manifest
          - name: the human-readable name (falls back to type)

        Returns an empty list when no custom ETL connectors are installed.
        """
        registry = get_custom_etl_connector_registry()
        result: List[Dict[str, str]] = []
        for connection_type, connector_dir in registry.items():
            manifest = load_manifest(connector_dir)
            result.append(
                {
                    "type": connection_type,
                    "name": manifest.get("connection_name", connection_type),
                }
            )
        return result

    @staticmethod
    def get_connection_manifests() -> Dict[str, Dict[str, Any]]:
        """
        Discover all custom ETL connectors and return their manifests.

        Returns a dict keyed by connection_type, e.g.:
            {
                "custom-etl-connector-de8d7c2": {
                    "manifest": {
                        "connection_type": "custom-etl-connector-de8d7c2",
                        "name": "adf",
                        "terminology": {...},
                        "icon_url": "..."
                    }
                }
            }
        """
        registry = get_custom_etl_connector_registry()
        result: Dict[str, Dict[str, Any]] = {}
        for connection_type, connector_dir in registry.items():
            manifest = load_manifest(connector_dir)
            manifest.pop("credentials_schema", None)
            result[connection_type] = {
                "manifest": manifest,
            }
        return result

    def _close_client(self):
        try:
            self._connector.close_connection()
            logger.info("Closed custom ETL connector connection")
        except Exception:
            logger.exception("Error closing custom ETL connector connection")
