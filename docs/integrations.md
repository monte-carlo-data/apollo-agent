# Integrations and the integration selection

The agent's core starts without any integration's driver installed: every driver is imported
only when a connection of its type is used. On top of that, an agent can be limited to a
selection of integrations.

## The manifest

[`apollo/integrations/integrations.toml`](../apollo/integrations/integrations.toml) is the
catalog of integrations. Each `[integrations.<name>]` table lists the connection types the
integration serves (keys of `_CLIENT_FACTORY_MAPPING` in
`apollo/agent/proxy_client_factory.py`) and the modules of its third-party driver. `[core]`
lists the client types that are part of the agent itself (`http`, `storage`), always served.

`tests/test_integrations.py` fails if a factory connection type is in no table, or in more than
one.

Each integration's Python packages are in `requirements/<name>.in`, and `<name>` is also its pip
extra; see [requirements.md](requirements.md).

## The selection: `MCD_INTEGRATIONS`

A comma-separated list of integration names from the manifest, for example
`MCD_INTEGRATIONS=snowflake,sql-server`.

- Unset, empty or `all`: every integration is served. This is the default and how the agent
  behaved before the selection existed.
- Set: only the connection types of the listed integrations, plus `[core]`, are served. A
  request for another connection type of the manifest is refused before any client code runs.
  Connection types the manifest does not list (custom connectors) are not affected.
- Unknown names select nothing; they are logged as a warning when the agent starts and reported
  in the health response's `warnings`.

`/api/v1/agent/connectors/types` returns only the native connection types the selection
allows. The health response includes `MCD_INTEGRATIONS` in `env`, like any `MCD_` variable.

## The error

A refused connection type, or one whose driver is not installed, fails with:

- error: `This agent image was built without <integration>, so it cannot serve connection type
  <connection type>. ...`
- error type: `IntegrationNotAvailableError`
- error attributes: `{"connection_type": ..., "integration": ...}`, plus `missing_module` when a
  module could not be imported

Without a selection and with every driver installed, as in the images published today, this
error does not occur.

## Adding an integration

Add its factory method to `_CLIENT_FACTORY_MAPPING` with the client imported inside the method,
not at module level, and add its connection types to a table of the manifest. A new table needs
`requirements/<name>.in` with its packages (empty if it runs on core packages), an
`-r requirements/<name>.in` line in `requirements.in` and a recompiled `requirements.txt`;
`tests/test_requirements.py` checks all three.

CI then installs it alone (core plus its extra), imports its driver and clients and runs its unit
tests, and checks that core still starts without it: see [slim-builds-ci.md](slim-builds-ci.md).
