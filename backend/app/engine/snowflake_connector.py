"""Snowflake connection factory – configuration-driven, zero hardcoding."""

from __future__ import annotations

import snowflake.connector
from app.models.settings_model import SnowflakeEnvironmentConfig


def get_snowflake_connection(
    config: SnowflakeEnvironmentConfig,
) -> snowflake.connector.SnowflakeConnection:
    """Create a Snowflake connection from a client's environment config."""
    # Key Vault is the source of truth for the password when a matching secret
    # exists there; falls back to config.password (config.json) otherwise.
    from app.services import keyvault_service
    password = keyvault_service.resolve_snowflake_destination_password(config.client_id, config.password)

    return snowflake.connector.connect(
        account=config.account,
        user=config.user,
        password=password,
        role=config.role,
        warehouse=config.warehouses[0].name if config.warehouses else None,
        database=config.databases[0] if config.databases else None,
    )
