from typing import Callable, Dict

from apollo.agent.clouds import (
    CREDENTIALS,
    check_credentials_backend_allowed,
    missing_cloud_sdk_error,
)
from apollo.credentials.base import BaseCredentialsService
from apollo.credentials.env_var import EnvVarCredentialsService
from apollo.credentials.asm import AwsSecretsManagerCredentialsService
from apollo.credentials.file import FileCredentialsService


# The Azure Key Vault and GCP Secret Manager services import their cloud SDKs at module level,
# so they are imported only when a credential of that type is used.
def _azure_key_vault_service() -> BaseCredentialsService:
    from apollo.credentials.akv import AzureKeyVaultCredentialsService

    return AzureKeyVaultCredentialsService()


def _gcp_secret_manager_service() -> BaseCredentialsService:
    from apollo.credentials.gsm import GoogleSecretManagerCredentialsService

    return GoogleSecretManagerCredentialsService()


SELF_HOSTED_CREDENTIALS_TYPE = "self_hosted_credentials_type"
SELF_HOSTED_CREDENTIALS_ENV_VAR = "env_var"
SELF_HOSTED_CREDENTIALS_ASM = "aws_secrets_manager"
SELF_HOSTED_CREDENTIALS_GSM = "gcp_secret_manager"
SELF_HOSTED_CREDENTIALS_AKV = "azure_key_vault"
SELF_HOSTED_CREDENTIALS_FILE = "file"
SELF_HOSTED_CREDENTIALS_TYPES: dict[str, Callable[[], BaseCredentialsService]] = {
    SELF_HOSTED_CREDENTIALS_ENV_VAR: EnvVarCredentialsService,
    SELF_HOSTED_CREDENTIALS_ASM: AwsSecretsManagerCredentialsService,
    SELF_HOSTED_CREDENTIALS_GSM: _gcp_secret_manager_service,
    SELF_HOSTED_CREDENTIALS_AKV: _azure_key_vault_service,
    SELF_HOSTED_CREDENTIALS_FILE: FileCredentialsService,
}


class CredentialsFactory:
    """
    Factory class used to fetch credentials from different sources,
    for example when self-hosted credentials are stored in env vars.
    """

    @staticmethod
    def get_credentials_service(credentials: Dict) -> BaseCredentialsService:
        self_hosted_credentials_type = credentials.get(SELF_HOSTED_CREDENTIALS_TYPE)
        if (
            self_hosted_credentials_type
            and self_hosted_credentials_type in SELF_HOSTED_CREDENTIALS_TYPES
        ):
            # A custom image refuses the backends of another cloud (apollo.agent.clouds).
            check_credentials_backend_allowed(self_hosted_credentials_type)
            try:
                return SELF_HOSTED_CREDENTIALS_TYPES[self_hosted_credentials_type]()
            except ModuleNotFoundError as exc:
                # The backend's cloud SDK is not installed: report the cloud, not the module.
                error = missing_cloud_sdk_error(
                    CREDENTIALS, self_hosted_credentials_type, exc
                )
                if error:
                    raise error from exc
                raise
        elif self_hosted_credentials_type:
            raise ValueError(
                f"Invalid self hosted credentials type: {self_hosted_credentials_type}. Supported types: {SELF_HOSTED_CREDENTIALS_TYPES.keys()}"
            )
        return BaseCredentialsService(provider_name="passthrough")
