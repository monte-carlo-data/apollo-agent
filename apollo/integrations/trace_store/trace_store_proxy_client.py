"""Benchmark: the `trace_store` connection type. Its operations are in trace_store.py."""

from typing import Any

from apollo.integrations.base_proxy_client import BaseProxyClient
from apollo.integrations.trace_store.trace_store import TraceStoreClient


class TraceStoreProxyClient(BaseProxyClient):
    def __init__(self, **kwargs: Any):
        self._client = TraceStoreClient()

    @property
    def wrapped_client(self) -> Any:
        return self._client
