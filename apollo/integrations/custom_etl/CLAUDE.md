# Custom ETL Connectors

Runtime-loaded ETL connectors baked into the Docker image at `/opt/custom-etl-connectors`.
Each connector provides a `manifest.json` and a `connector.py` (implementing a standalone
`Connector` class; no base class is required).

## Key modules

- **`custom_etl_connector_loader.py`** — discovers connectors on the filesystem, loads modules
  dynamically via `importlib.util`, and caches the registry at module level.
- **`custom_etl_proxy_client.py`** — `CustomEtlProxyClient(BaseProxyClient)` wraps a loaded
  connector module. Exposes `fetch_etl_assets` and `fetch_etl_runs` which delegate to the
  connector's `fetch_metadata` and `fetch_run_details` methods, serializing the model objects
  (EtlAsset/EtlRunEvent) to dicts for the data-collector.

## Wire serialization (`_serialize`)

The proxy is **decoupled from the model definitions** — those ship inside the connector
bundle (pycarlo), not this repo. `_serialize` is therefore generic and
**field-name-agnostic**: it recurses through dataclasses (`dataclasses.asdict`), objects with
`__dict__`, dicts, and lists, preserving whatever nested structure the connector returns and
stripping `None` values. New fields a connector adds are carried through automatically.

Per the pycarlo PR #1527 ETL metadata contract, this means the emitted shape is the **nested
`group` object** and **`tasks` array** (NOT flat `group_*` keys), with `*_source_ids`
reference fields, `schedule.event_trigger`/`attributes`/`raw` as dicts, and `asset_ref`
without a `metadata` field. `Enum` members serialize to their `.value` (e.g. `schedule.kind`,
`asset_ref.asset_type`/`role`) and `datetime`/`date` to ISO-8601 strings (e.g.
`schedule.next_run_at`). Because the wire carries SOURCE ids, the backend mints global ids.

## Opt-in gating

Custom ETL connectors share the same gate as custom connectors: the env var
`MCD_CUSTOM_CONNECTORS_ENABLED=true`. The factory in `apollo/agent/proxy_client_factory.py`
checks this before falling through to any custom connector path.

## Connector directory structure

```
/opt/custom-etl-connectors/<name>/
├── manifest.json        # connection_type, name, terminology, icon_url, credentials_schema (optional)
└── connector.py         # standalone Connector class
```

## Manifest format

```json
{
  "connection_type": "custom-etl-connector-<hash>",
  "name": "adf",
  "terminology": {
    "group": "Factory",
    "job": "Pipeline",
    "task": "Activity"
  },
  "icon_url": "https://example.com/icon.png",
  "run_status_mapping": {
    "Succeeded": "success",
    "Failed": "error",
    "Running": "running"
  },
  "task_run_status_mapping": {
    "Completed": "success",
    "Faulted": "error",
    "InProgress": "running"
  }
}
```

The optional `credentials_schema` key accepts a cerberus schema dict for self-hosted credential validation.

## Run status normalization

The optional `run_status_mapping` and `task_run_status_mapping` manifest keys let a connector
declare how its source-specific status strings map to Monte Carlo's normalized status enum
(e.g. `success`, `error`, `running`). When present, `fetch_etl_runs` applies the mapping
post-fetch: the original value is preserved as `raw_status` and the normalized value is written
to `status`. When absent the mapping is a no-op and statuses pass through unchanged.

## Connector interface

The `connector.py` module must define a `Connector` class with:
- `credentials` attribute (set by the proxy before `setup_connection`)
- `setup_connection()` — establish connection using credentials
- `close_connection()` — clean up resources
- `fetch_metadata(limit, offset)` → `List[EtlAsset]`
- `fetch_run_details(run_ids, window_start, window_end, limit, offset)` → list of `EtlRunEvent`-shaped
  dicts (the proxy reads and writes runs as dicts when filtering by job or mapping statuses) — `window_start`/`window_end` are the pinned collection window (tz-aware `datetime`s; the proxy parses them from the ISO-8601 UTC wire strings) the connector filters against, `window_start <= t < window_end` (YET-1690)

## How it differs from custom (warehouse) connectors

| Aspect | Custom connectors | Custom ETL connectors |
|--------|------------------|-----------------------|
| Base path | `/opt/custom-connectors` | `/opt/custom-etl-connectors` |
| Connector class | `BaseConnector` | `Connector` (standalone) |
| Templates | Jinja2 `.j2` SQL templates | None (code-only) |
| Methods | SQL-oriented (fetch_tables, etc.) | ETL-oriented (fetch_metadata, runs) |
| Type prefix | `custom-connector-<hash>` | `custom-etl-connector-<hash>` |
