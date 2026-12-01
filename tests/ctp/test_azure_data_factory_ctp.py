# tests/ctp/test_azure_data_factory_ctp.py
from unittest import TestCase

from apollo.credentials.schema import get_credentials_schema
from apollo.integrations.ctp.defaults.azure_data_factory import (
    AZURE_DATA_FACTORY_DEFAULT_CTP,
)
from apollo.integrations.ctp.errors import CtpPipelineError
from apollo.integrations.ctp.pipeline import CtpPipeline
from apollo.integrations.ctp.registry import CtpRegistry

_CREDS = {
    "tenant_id": "tid",
    "client_id": "cid",
    "client_secret": "csec",
    "subscription_id": "sub",
    "resource_group_name": "rg",
    "factory_name": "adf",
}


class TestAzureDataFactoryCtp(TestCase):
    def test_registered(self):
        self.assertIs(
            AZURE_DATA_FACTORY_DEFAULT_CTP, CtpRegistry.get("azure-data-factory")
        )

    def test_flat_credentials_passed_through(self):
        args = CtpPipeline().execute(AZURE_DATA_FACTORY_DEFAULT_CTP, dict(_CREDS))
        self.assertEqual(_CREDS, args)

    def test_resolve_flat_credentials(self):
        # DC sends MC-managed credentials flat, alongside agent_details.
        resolved = CtpRegistry.resolve(
            "azure-data-factory", {**_CREDS, "agent_details": {"agent_id": "a"}}
        )
        self.assertEqual({"connect_args": _CREDS}, resolved)

    def test_resolve_connect_args_wrapped_credentials(self):
        resolved = CtpRegistry.resolve("azure-data-factory", {"connect_args": _CREDS})
        self.assertEqual({"connect_args": _CREDS}, resolved)

    def test_missing_field_rejected(self):
        creds = {k: v for k, v in _CREDS.items() if k != "factory_name"}
        with self.assertRaises(CtpPipelineError) as ctx:
            CtpPipeline().execute(AZURE_DATA_FACTORY_DEFAULT_CTP, creds)
        self.assertIn("factory_name", str(ctx.exception))

    def test_self_hosted_schema_requires_all_fields(self):
        schema = get_credentials_schema("azure-data-factory")
        self.assertEqual(set(_CREDS), set(schema))
        for field in _CREDS:
            self.assertTrue(schema[field]["required"], field)
