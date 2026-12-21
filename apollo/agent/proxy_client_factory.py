import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime
from typing import List, Optional, Dict

from apollo.common.agent.env_vars import CLIENT_CACHE_EXPIRATION_SECONDS_ENV_VAR
from apollo.agent.integrations import (
    check_connection_type_allowed,
    filter_allowed_connection_types,
    missing_driver_error,
)
from apollo.common.agent.models import AgentError
from apollo.common.agent.serde import decode_dictionary
from apollo.integrations.base_proxy_client import BaseProxyClient
from apollo.integrations.ctp.registry import CtpRegistry

logger = logging.getLogger(__name__)


# configure the amount of time connections are cached in memory
# a value < 0 is used to disable caching
_CACHE_EXPIRATION_SECONDS = int(
    os.getenv(CLIENT_CACHE_EXPIRATION_SECONDS_ENV_VAR, "60")
)


def _get_proxy_client_bigquery(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    # import driver modules only when needed
    # in subsequent versions we might not want to bundle all dependencies in a single image
    from apollo.integrations.bigquery.bq_proxy_client import BqProxyClient

    return BqProxyClient(credentials=credentials)


def _get_proxy_client_databricks(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.databricks.databricks_sql_warehouse_proxy_client import (
        DatabricksSqlWarehouseProxyClient,
    )

    return DatabricksSqlWarehouseProxyClient(credentials=credentials)


def _get_proxy_client_databricks_rest(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.databricks.databricks_rest_proxy_client import (
        DatabricksRestProxyClient,
    )

    return DatabricksRestProxyClient(credentials=credentials)


def _get_proxy_client_http(
    credentials: Optional[Dict], platform: Optional[str] = None, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.http.http_proxy_client import HttpProxyClient

    return HttpProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_mulesoft(
    credentials: Optional[Dict], platform: Optional[str] = None, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.http.mulesoft_proxy_client import MulesoftHttpProxyClient

    return MulesoftHttpProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_mcp(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.mcp.mcp_proxy_client import McpProxyClient

    return McpProxyClient(credentials=credentials)


def _get_proxy_client_s3(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.aws.s3_proxy_client import (
        S3ProxyClient,
    )

    return S3ProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_storage(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.storage.storage_proxy_client import StorageProxyClient

    return StorageProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_looker(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.looker.looker_proxy_client import LookerProxyClient

    return LookerProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_git(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.git.git_proxy_client import GitProxyClient

    return GitProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_redshift(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.redshift.redshift_proxy_client import RedshiftProxyClient

    return RedshiftProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_postgres(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.postgres_proxy_client import PostgresProxyClient

    return PostgresProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_sql_server(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.sql_server_proxy_client import SqlServerProxyClient

    return SqlServerProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_snowflake(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.snowflake.snowflake_proxy_client import (
        SnowflakeProxyClient,
    )

    return SnowflakeProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_mysql(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.mysql_proxy_client import MysqlProxyClient

    return MysqlProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_oracle(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.oracle_proxy_client import OracleProxyClient

    return OracleProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_teradata(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.teradata_proxy_client import TeradataProxyClient

    return TeradataProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_azure_database(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.azure_database_proxy_client import (
        AzureDatabaseProxyClient,
    )

    return AzureDatabaseProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_sap_hana(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.sap_hana_proxy_client import (
        SAPHanaProxyClient,
    )

    return SAPHanaProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_motherduck(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.motherduck_proxy_client import (
        MotherDuckProxyClient,
    )

    return MotherDuckProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_trace_store(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.trace_store.trace_store_proxy_client import (
        TraceStoreProxyClient,
    )

    return TraceStoreProxyClient()


def _get_proxy_client_tableau(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.tableau.tableau_proxy_client import (
        TableauProxyClient,
    )

    return TableauProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_power_bi(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.powerbi.powerbi_proxy_client import (
        PowerBiProxyClient,
    )

    return PowerBiProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_azure_data_factory(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.azure_data_factory.adf_proxy_client import (
        AzureDataFactoryProxyClient,
    )

    return AzureDataFactoryProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_glue(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.aws.glue_proxy_client import (
        GlueProxyClient,
    )

    return GlueProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_athena(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.aws.athena_proxy_client import (
        AthenaProxyClient,
    )

    return AthenaProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_presto(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.presto_proxy_client import (
        PrestoProxyClient,
    )

    return PrestoProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_hive(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.hive_proxy_client import (
        HiveProxyClient,
    )

    return HiveProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_msk_connect(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.aws.msk_proxy_client import MskConnectProxyClient

    return MskConnectProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_msk_kafka(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.aws.msk_proxy_client import MskKafkaProxyClient

    return MskKafkaProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_dremio(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.dremio_proxy_client import (
        DremioProxyClient,
    )

    return DremioProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_salesforce_crm(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.salesforce_crm_proxy_client import (
        SalesforceCRMProxyClient,
    )

    return SalesforceCRMProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_salesforce_data_cloud(
    raw_credentials: dict | None,
    platform: str = "",
) -> BaseProxyClient:
    # import driver modules only when needed
    from apollo.integrations.db.salesforce_data_cloud_proxy_client import (
        SalesforceDataCloudCredentials,
        SalesforceDataCloudProxyClient,
    )

    _ATTR_CONNECT_ARGS = "connect_args"
    if not raw_credentials or _ATTR_CONNECT_ARGS not in raw_credentials:
        raise ValueError(
            f"Salesforce Data Cloud agent client requires {_ATTR_CONNECT_ARGS} in credentials"
        )

    connect_args = raw_credentials[_ATTR_CONNECT_ARGS]
    domain = connect_args.get("domain")
    client_id = connect_args.get("client_id")
    client_secret = connect_args.get("client_secret")
    core_token = connect_args.get("core_token")
    refresh_token = connect_args.get("refresh_token")
    dataspace = connect_args.get("dataspace")
    # JWT Bearer (YET-3269); SalesforceDataCloudCredentials picks the auth method
    # and rejects a private key without a username.
    private_key = connect_args.get("private_key")
    username = connect_args.get("username")

    if not all([domain, client_id]) or not (client_secret or private_key):
        raise ValueError("Missing required connection parameters")

    credentials = SalesforceDataCloudCredentials(
        domain=domain,
        client_id=client_id,
        client_secret=client_secret,
        core_token=core_token,
        refresh_token=refresh_token,
        dataspace=dataspace,
        private_key=private_key,
        username=username,
    )
    return SalesforceDataCloudProxyClient(credentials=credentials)


def _get_proxy_client_clickhouse(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.clickhouse_proxy_client import (
        ClickHouseProxyClient,
    )

    return ClickHouseProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_starburst_galaxy(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.starburst_proxy_client import (
        StarburstProxyClient,
    )

    return StarburstProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_starburst_enterprise(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.starburst_enterprise_proxy_client import (
        StarburstEnterpriseProxyClient,
    )

    return StarburstEnterpriseProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_informatica(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.http.informatica_proxy_client import (
        InformaticaProxyClient,
    )

    return InformaticaProxyClient(credentials=credentials)


def _get_proxy_client_db2(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.db2_proxy_client import Db2ProxyClient

    return Db2ProxyClient(credentials=credentials, platform=platform)


def _get_proxy_client_custom(
    credentials: Optional[Dict], connector_dir: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.custom.custom_proxy_client import CustomProxyClient

    return CustomProxyClient(credentials=credentials, connector_dir=connector_dir)


def _get_proxy_client_custom_etl(
    credentials: Optional[Dict], connector_dir: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.custom_etl.custom_etl_proxy_client import (
        CustomEtlProxyClient,
    )

    return CustomEtlProxyClient(credentials=credentials, connector_dir=connector_dir)


def _get_proxy_client_custom_bi(
    credentials: Optional[Dict], connector_dir: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.custom_bi.custom_bi_proxy_client import (
        CustomBiProxyClient,
    )

    return CustomBiProxyClient(credentials=credentials, connector_dir=connector_dir)


def _get_proxy_client_gcp_dataform(
    credentials: Optional[Dict], **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.gcp_dataform.gcp_dataform_proxy_client import (
        GcpDataformProxyClient,
    )

    return GcpDataformProxyClient(credentials=credentials)


def _get_proxy_client_microsoft_fabric(
    credentials: Optional[Dict], platform: str, **kwargs  # type: ignore
) -> BaseProxyClient:
    from apollo.integrations.db.fabric_proxy_client import MsFabricProxyClient

    return MsFabricProxyClient(credentials=credentials, platform=platform)


@dataclass
class ProxyClientCacheEntry:
    created_time: datetime
    client: BaseProxyClient


_CLIENT_FACTORY_MAPPING = {
    "bigquery": _get_proxy_client_bigquery,
    "databricks": _get_proxy_client_databricks,
    "databricks-rest": _get_proxy_client_databricks_rest,
    "db2": _get_proxy_client_db2,
    "http": _get_proxy_client_http,
    "mcp": _get_proxy_client_mcp,
    "s3": _get_proxy_client_s3,
    "storage": _get_proxy_client_storage,
    "looker": _get_proxy_client_looker,
    "git": _get_proxy_client_git,
    "redshift": _get_proxy_client_redshift,
    "postgres": _get_proxy_client_postgres,
    "sql-server": _get_proxy_client_sql_server,
    "snowflake": _get_proxy_client_snowflake,
    "mysql": _get_proxy_client_mysql,
    "oracle": _get_proxy_client_oracle,
    "teradata": _get_proxy_client_teradata,
    "azure-dedicated-sql-pool": _get_proxy_client_azure_database,
    "azure-sql-database": _get_proxy_client_azure_database,
    "tableau": _get_proxy_client_tableau,
    "sap-hana": _get_proxy_client_sap_hana,
    "motherduck": _get_proxy_client_motherduck,
    "trace_store": _get_proxy_client_trace_store,
    "power-bi": _get_proxy_client_power_bi,
    "azure-data-factory": _get_proxy_client_azure_data_factory,
    "glue": _get_proxy_client_glue,
    "athena": _get_proxy_client_athena,
    "presto": _get_proxy_client_presto,
    "hive": _get_proxy_client_hive,
    "msk-connect": _get_proxy_client_msk_connect,
    "msk-kafka": _get_proxy_client_msk_kafka,
    "microsoft-fabric": _get_proxy_client_microsoft_fabric,
    "dremio": _get_proxy_client_dremio,
    "salesforce-crm": _get_proxy_client_salesforce_crm,
    "salesforce-data-cloud": _get_proxy_client_salesforce_data_cloud,
    "clickhouse": _get_proxy_client_clickhouse,
    "starburst-galaxy": _get_proxy_client_starburst_galaxy,
    "starburst-enterprise": _get_proxy_client_starburst_enterprise,
    "informatica": _get_proxy_client_informatica,
    "informatica-v2": _get_proxy_client_informatica,
    # mulesoft uses a subclass of HttpProxyClient that adds the
    # ``extract_mulesoft_sources`` op (YET-1229). The base HTTP surface
    # (``do_request`` / ``download_bytes`` / etc.) is inherited unchanged
    # — DC's MuleSoft REST client invokes both the inherited ops and the
    # MuleSoft-specific op through the same client instance.
    "mulesoft": _get_proxy_client_mulesoft,
    "fivetran": _get_proxy_client_http,
    "gcp-dataform": _get_proxy_client_gcp_dataform,
}


def get_native_connection_types() -> list[str]:
    """
    Return a sorted list of the native (built-in) connection type identifiers this agent serves:
    all of them, or the ones its integration selection (MCD_INTEGRATIONS) allows.
    """
    return filter_allowed_connection_types(sorted(_CLIENT_FACTORY_MAPPING.keys()))


class ProxyClientFactory:
    """
    Factory class used to create the proxy clients for a given connection type.
    Clients are expected to extend :class:`BasedProxyClient` and have a constructor receiving a `credentials` object.
    """

    # cache clients in memory for this instance, clients are cached just for some time as configured by
    # _CACHE_EXPIRATION_SECONDS
    _clients_cache: Dict[str, ProxyClientCacheEntry] = {}

    @classmethod
    def get_proxy_client(
        cls,
        connection_type: str,
        credentials: Optional[Dict],
        skip_cache: bool,
        platform: str,
        ctp_config: Optional[Dict] = None,
    ) -> BaseProxyClient:
        # skip_cache is a flag sent by the client, and can be used to force a new client to be created
        # it defaults to False
        # ctp_config is not included in the cache key, so bypass the cache when a custom CTP is
        # provided to avoid serving a previously cached client with different resolved credentials
        if skip_cache or ctp_config is not None:
            try:
                return cls._create_proxy_client(
                    connection_type, credentials, platform, ctp_config=ctp_config
                )
            except Exception:
                logger.exception(f"Failed to create {connection_type} client")
                raise

        try:
            # create a cache key to search/store the client in cache, it uses the connection type and
            # a hash value derived from the credentials object
            key = cls._get_cache_key(connection_type, credentials)

            # get a non expired client
            client = cls._get_cached_client(key)
            if client:
                logger.info(f"Using cached client for {connection_type}")
            else:
                client = cls._create_proxy_client(
                    connection_type, credentials, platform, ctp_config=ctp_config
                )
                logger.info(f"Caching {connection_type} client")
                cls._cache_client(key, client)
            return client
        except Exception:
            logger.exception("Failed to create or get client from cache")
            raise

    @classmethod
    def dispose_proxy_client(
        cls,
        connection_type: str,
        credentials: Optional[Dict],
        skip_cache: bool,
    ):
        if skip_cache:
            return
        key = cls._get_cache_key(connection_type, credentials)
        cls._dispose_cached_client(key)
        logger.info(f"Discarded {connection_type} client")

    @classmethod
    def _create_proxy_client(
        cls,
        connection_type: str,
        credentials: Optional[Dict],
        platform: str,
        ctp_config: Optional[Dict] = None,
    ) -> BaseProxyClient:
        # Refuse integrations this agent was not built with before any client code runs.
        check_connection_type_allowed(connection_type)
        try:
            return cls._build_proxy_client(
                connection_type, credentials, platform, ctp_config=ctp_config
            )
        except ModuleNotFoundError as exc:
            # A driver that is not installed: report the integration, not the module.
            error = missing_driver_error(connection_type, exc)
            if error:
                raise error from exc
            raise

    @classmethod
    def _build_proxy_client(
        cls,
        connection_type: str,
        credentials: Optional[Dict],
        platform: str,
        ctp_config: Optional[Dict] = None,
    ) -> BaseProxyClient:
        if credentials:
            credentials = decode_dictionary(credentials)
        # Filesystem paths the CTP pipeline materializes (cert/key/ini temp
        # files). Handed to the constructed client so it can delete them on
        # close — see BaseProxyClient.register_temp_files.
        temp_files: List[str] = []
        try:
            if ctp_config is not None and credentials:
                credentials = CtpRegistry.resolve_custom(
                    connection_type,
                    credentials,
                    ctp_config,
                    context={"platform": platform},
                    temp_files=temp_files,
                )
            elif credentials and CtpRegistry.get(connection_type):
                credentials = CtpRegistry.resolve(
                    connection_type,
                    credentials,
                    context={"platform": platform},
                    temp_files=temp_files,
                )
            factory_method = _CLIENT_FACTORY_MAPPING.get(connection_type)
            if factory_method:
                client = factory_method(credentials, platform=platform)
                client.register_temp_files(temp_files)
                return client

            # Check custom connectors before raising an error (opt-in via env var)
            if os.getenv("MCD_CUSTOM_CONNECTORS_ENABLED", "false").lower() == "true":
                from apollo.integrations.custom.custom_connector_loader import (
                    get_custom_connector_registry,
                )

                custom_registry = get_custom_connector_registry()
                connector_dir = custom_registry.get(connection_type)
                if connector_dir:
                    client = _get_proxy_client_custom(
                        credentials, connector_dir=connector_dir
                    )
                    client.register_temp_files(temp_files)
                    return client

                from apollo.integrations.custom_etl.custom_etl_connector_loader import (
                    get_custom_etl_connector_registry,
                )

                custom_etl_registry = get_custom_etl_connector_registry()
                connector_dir = custom_etl_registry.get(connection_type)
                if connector_dir:
                    client = _get_proxy_client_custom_etl(
                        credentials, connector_dir=connector_dir
                    )
                    client.register_temp_files(temp_files)
                    return client

                from apollo.integrations.custom_bi.custom_bi_connector_loader import (
                    get_custom_bi_connector_registry,
                )

                custom_bi_registry = get_custom_bi_connector_registry()
                connector_dir = custom_bi_registry.get(connection_type)
                if connector_dir:
                    client = _get_proxy_client_custom_bi(
                        credentials, connector_dir=connector_dir
                    )
                    client.register_temp_files(temp_files)
                    return client

            raise AgentError(
                f"Connection type not supported by this agent: {connection_type}"
            )
        except BaseException:
            # Construction failed after the CTP pipeline materialized cert/key/ini
            # files but before they were registered on a client, so nothing else
            # will delete them — unlink here so a failed connect doesn't leak the
            # credential files for the container lifetime.
            for path in temp_files:
                try:
                    os.unlink(path)
                except OSError:
                    pass
            raise

    @staticmethod
    def _get_cache_key(connection_type: str, credentials: Optional[Dict]) -> str:
        """
        Returns a cache key used to cache a client for the given connection type and credentials.
        The key is calculated by concatenating the connection type with a sha-256 hash derived from the credentials
        object.
        :param connection_type:
        :param credentials:
        :return:
        """
        if credentials:
            sha = hashlib.sha256()
            sha.update(bytes(json.dumps(credentials), "utf-8"))
            return f"{connection_type}_{sha.hexdigest()}"
        else:
            return connection_type

    @classmethod
    def _cache_client(cls, key: str, client: BaseProxyClient):
        cls._clients_cache[key] = ProxyClientCacheEntry(datetime.now(), client)

    @classmethod
    def _get_cached_client(cls, key: str) -> Optional[BaseProxyClient]:
        if _CACHE_EXPIRATION_SECONDS <= 0:  # cache disabled
            return None
        entry = cls._clients_cache.get(key)

        # check that entry has not expired
        if (
            not entry
            or (datetime.now() - entry.created_time).seconds > _CACHE_EXPIRATION_SECONDS
        ):
            # dispose client and connection, so we don't have two connections open at the same time
            if entry:
                cls._dispose_cached_client(key)
            return None
        return entry.client

    @classmethod
    def _dispose_cached_client(cls, key: str):
        entry = cls._clients_cache.pop(key, None)
        if entry:
            logger.info("Closing cached client")
            entry.client.close()
