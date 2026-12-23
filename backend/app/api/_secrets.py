"""Keep stored secrets (passwords, client secrets, tokens) out of API responses.

Secrets are only ever needed server-side (connections resolve them from Key
Vault, falling back to the stored value). So responses carry them blanked,
and when a form posts a config back with a secret left blank, the stored
value is kept instead of being wiped.
"""

from __future__ import annotations

from typing import Any, Optional

from app.models.client_config import ClientConfig
from app.models.destination_model import FabricConnection
from app.models.settings_model import SnowflakeEnvironmentConfig
from app.models.source_model import SourceConfig, SourceConnection

_FABRIC_SECRET_FIELDS = ("aad_client_secret", "access_token")

# Shown in place of a saved password. Forms display it as dots and post it
# back unchanged, which the save endpoints read as "keep the stored value".
PASSWORD_MASK = "********"


def _mask(pw: Optional[str]) -> str:
    return PASSWORD_MASK if pw else ""


def is_unchanged(pw: Optional[str]) -> bool:
    """True when a posted password means 'keep what is stored'."""
    return not pw or pw == PASSWORD_MASK


# ── Redact (responses) ───────────────────────────────────────────────
def redact_snowflake_env(env: Optional[SnowflakeEnvironmentConfig]):
    return env.model_copy(update={"password": _mask(env.password)}) if env else env


def redact_source_connection(conn: SourceConnection) -> SourceConnection:
    return conn.model_copy(update={"password": _mask(conn.password)})


def redact_sources(sources: list[SourceConfig]) -> list[SourceConfig]:
    return [s.model_copy(update={"connection": redact_source_connection(s.connection)}) for s in sources or []]


def redact_fabric_connection(conn: Optional[FabricConnection]):
    return conn.model_copy(update={f: None for f in _FABRIC_SECRET_FIELDS}) if conn else conn


def redact_fabric_env_dict(env: dict[str, Any]) -> dict[str, Any]:
    if env.get("connection"):
        for f in _FABRIC_SECRET_FIELDS:
            env["connection"][f] = None
    return env


def redact_client(cfg: Optional[ClientConfig]):
    if not cfg:
        return cfg
    update: dict[str, Any] = {"sources": redact_sources(cfg.sources)}
    if cfg.snowflake_env:
        update["snowflake_env"] = redact_snowflake_env(cfg.snowflake_env)
    if getattr(cfg, "fabric_env", None) and cfg.fabric_env.connection:
        update["fabric_env"] = cfg.fabric_env.model_copy(
            update={"connection": redact_fabric_connection(cfg.fabric_env.connection)})
    return cfg.model_copy(update=update)


# ── Keep stored secrets when a form posts them back blank ───────────
def keep_snowflake_password(new: SnowflakeEnvironmentConfig, old: Optional[SnowflakeEnvironmentConfig]):
    if is_unchanged(new.password):
        new.password = old.password if old else ""
    return new


def keep_source_password(new: SourceConnection, old: Optional[SourceConnection]) -> SourceConnection:
    if is_unchanged(new.password):
        new.password = old.password if old else ""
    return new


def keep_fabric_secrets(new: Optional[FabricConnection], old: Optional[FabricConnection]):
    if new and old:
        for f in _FABRIC_SECRET_FIELDS:
            if not getattr(new, f, None) and getattr(old, f, None):
                setattr(new, f, getattr(old, f))
    return new


def keep_client_secrets(new: ClientConfig, old: Optional[ClientConfig]) -> ClientConfig:
    if not old:
        return new
    if new.snowflake_env:
        keep_snowflake_password(new.snowflake_env, old.snowflake_env)
    old_by_id = {s.connection.source_id: s.connection for s in old.sources or []}
    for s in new.sources or []:
        keep_source_password(s.connection, old_by_id.get(s.connection.source_id))
    if getattr(new, "fabric_env", None) and getattr(old, "fabric_env", None):
        keep_fabric_secrets(new.fabric_env.connection, old.fabric_env.connection)
    return new
