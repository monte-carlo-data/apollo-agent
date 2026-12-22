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

- `all`: every integration is served.
- Unset or empty: the selection in the custom build marker
  ([below](#custom-images-and-remote-upgrades)) is served. Without a marker (a full image),
  every integration is served: the default, and how the agent behaved before the selection
  existed.
- Set: only the connection types of the listed integrations, plus `[core]`, are served. A
  request for another connection type of the manifest is refused before any client code runs.
  Connection types the manifest does not list (custom connectors) are not affected.
- Unknown names select nothing; they are logged as a warning when the agent starts and reported
  in the health response's `warnings`.
- Set on a custom image and different from its marker: the variable wins, and the difference is
  logged at start-up and reported in `warnings`.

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

## Custom images and remote upgrades

An image built with only some integrations (a custom image) has a marker file baked in, next to
the `version` file: `apollo/agent/custom_build`. It holds one line, the integrations the image was
built with, in the same syntax as `MCD_INTEGRATIONS` (for example `snowflake,bigquery`). An image
built with every integration has no marker file. The image build writes the file; the agent only
reads it.

The marker, not an environment variable, decides that an image is custom: deployment templates set
environment variables at run time, so they cannot undo what the image was built as. When the
marker is present:

- Every request to `POST /api/v1/upgrade` (with or without an image, parameter-only updates and
  restarts) is refused, whatever `MCD_AGENT_IS_REMOTE_UPGRADABLE` says, because an upgrade would
  replace the image with a full one. Error type: `RemoteUpgradeNotSupportedError`. To upgrade,
  build a new custom image from the new agent version and redeploy it.
- Without `MCD_INTEGRATIONS`, the agent serves the integrations the marker lists, so an image
  whose builder wrote the marker but did not set the variable still refuses what it was built
  without. A marker that cannot be read or lists no known integration serves no integration
  (core only), not every integration; health reports the problem.
- The health response adds `platform_info.custom_build: true` and
  `platform_info.custom_build_integrations` (the sorted integration names from the marker), and
  reports `env.MCD_AGENT_IS_REMOTE_UPGRADABLE` as `"false"`. When the variable is set to
  `true`, the health `warnings` say it is ignored.

A marker that cannot be read, is empty, lists `all` or lists unknown names still makes the image
custom (refusing an upgrade by mistake is visible and fixed by a rebuild; upgrading a custom image
by mistake silently replaces it). The problem is reported in the health `warnings`.

Without the marker nothing changes: upgrades and health behave as before.

A custom image also has a cloud marker, `apollo/agent/custom_build_cloud`: one line naming the
cloud the image was built for (`aws`, `gcp`, `azure` or `none`; see
[custom-images.md](custom-images.md#cloud)). The agent refuses self-hosted credentials and
storage of any other cloud (the manifest's `[clouds]` lists which belong to which) with
`IntegrationNotAvailableError`, before importing that cloud's SDK. A marker that cannot be read
or names an unknown cloud is treated as `none` (only environment-variable and file credentials,
`S3_COMPATIBLE` storage) and reported in the health `warnings`. Health reports the cloud as
`platform_info.custom_build_cloud`. A cloud marker counts only next to the custom build marker:
alone (a stray local file), it is ignored. Without the marker (a full
image) every cloud is allowed.

## Adding an integration

Add its factory method to `_CLIENT_FACTORY_MAPPING` with the client imported inside the method,
not at module level, and add its connection types to a table of the manifest. A new table needs
`requirements/<name>.in` with its packages (empty if it runs on core packages), an
`-r requirements/<name>.in` line in `requirements.in` and a recompiled `requirements.txt`;
`tests/test_requirements.py` checks all three.

CI then installs it alone (core plus its extra), imports its driver and clients and runs its unit
tests, and checks that core still starts without it: see [slim-builds-ci.md](slim-builds-ci.md).
