"""Azure Key Vault-backed secret retrieval for Test Connection.

Secrets (passwords / client secrets) are never stored in ``config.json`` or
anywhere else on disk. They are fetched from Key Vault only at the moment a
Test Connection is performed, kept in memory for the duration of that single
request, and discarded afterwards.

Different clients may use a different vault and/or a different secret
naming convention. Every lookup function below accepts optional
``vault_name`` / ``vault_url`` / ``secret_name_override`` parameters so the
caller can resolve these dynamically per client_id (see
``connection_config_service.KeyVaultConfig``). When omitted, the platform
default vault (``kv-dbxmigrator-west3``) and the standard
``source-<Type>-password`` / ``destination-<Type>-password`` naming
convention are used.

IMPORTANT: never log secret values. Exception handling below intentionally
logs only the exception *type*, never ``str(exc)``, since some SDK/driver
exceptions can echo back request details.
"""

from __future__ import annotations

import logging
import os
import threading
import time

logger = logging.getLogger(__name__)

# Load backend/.env so DefaultAzureCredential's EnvironmentCredential can pick
# up AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET for local runs.
# Never overrides variables already set in the real environment.
try:  # pragma: no cover - import guard
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv()
except Exception:  # noqa: BLE001
    pass

# ── Platform default vault (used when a client has no override) ──
DEFAULT_KEY_VAULT_NAME = "kv-dbxmigrator-west3"

# Default (convention-based) secret names, per source/destination type.
# Clients can override any of these individually via KeyVaultConfig.
SOURCE_SECRET_NAMES: dict[str, str] = {
    "azure_sql": "source-Azuresql-password",
    "sql_server": "source-Sqlserver-password",
    "snowflake": "source-Snowflake-password",
    "azure_synapse": "source-Azuresynapse-password",
}

DESTINATION_SECRET_NAMES: dict[str, str] = {
    "fabric": "destination-Microsoftfabric-password",
    "snowflake": "destination-Snowflake-password",
}

# ── In-process secret-value cache ──────────────────────────────────
# Every call site that needs a secret (Fabric connection resolution on
# every "/job/active" poll, every layer/control-status check, etc.) used
# to hit Key Vault over the network from scratch every single time — with
# an 8s ambient poller running for the lifetime of a page, that turned
# into a constant stream of Key Vault round-trips that measurably slowed
# down the whole site (all requests share the same limited App Service
# compute/thread pool). Secret values rarely change, so a short TTL cache
# makes repeated lookups near-instant after the first real fetch, while
# still degrading safely (a cache miss/expiry just falls back to a fresh
# Key Vault call).
_SECRET_CACHE: dict[tuple, tuple[str, float]] = {}
_SECRET_CACHE_LOCK = threading.Lock()
_SECRET_CACHE_TTL = 300.0  # 5 minutes


class KeyVaultError(RuntimeError):
    """Raised when a secret cannot be retrieved from Key Vault."""


# ── Per-type secret name overrides ─────────────────────────────────
def _convention_owner(name: str, conventions: dict[str, str]) -> str | None:
    """Type whose standard secret name is ``name`` (case-insensitive), if any."""
    lowered = name.strip().lower()
    return next((t for t, n in conventions.items() if n.lower() == lowered), None)


def _override_for(per_type: dict[str, str] | None, legacy: str | None,
                  conventions: dict[str, str], type_: str) -> str | None:
    """Secret name override for ``type_``: the per-type entry if one is set,
    else the legacy single-name override — but never a legacy name that is
    another type's standard secret (e.g. 'source-Azuresql-password' must not
    be used for a Snowflake source)."""
    if per_type and per_type.get(type_):
        return per_type[type_]
    if legacy:
        owner = _convention_owner(legacy, conventions)
        if owner is None or owner == type_:
            return legacy
    return None


def source_secret_override(kv, source_type: str) -> str | None:
    """Secret name override for this source type from a client's KeyVaultConfig."""
    if not kv:
        return None
    return _override_for(kv.source_secret_names, kv.source_secret_name, SOURCE_SECRET_NAMES, source_type)


def destination_secret_override(kv, destination_type: str) -> str | None:
    """Secret name override for this destination type from a client's KeyVaultConfig."""
    if not kv:
        return None
    return _override_for(kv.destination_secret_names, kv.destination_secret_name,
                         DESTINATION_SECRET_NAMES, destination_type)


def migrate_legacy_overrides(kv):
    """Fold legacy single-name overrides into the per-type maps where the
    owning type is known (the name is a standard convention name), then
    clear them. A custom legacy name with no identifiable type is kept as-is
    so existing behaviour doesn't change for it."""
    for legacy_attr, map_attr, conventions in (
        ("source_secret_name", "source_secret_names", SOURCE_SECRET_NAMES),
        ("destination_secret_name", "destination_secret_names", DESTINATION_SECRET_NAMES),
    ):
        legacy = getattr(kv, legacy_attr)
        owner = _convention_owner(legacy, conventions) if legacy else None
        if owner:
            getattr(kv, map_attr).setdefault(owner, legacy)
            setattr(kv, legacy_attr, None)
    return kv


def local_env_var(secret_name: str) -> str:
    """Env var consulted when Key Vault is unreachable, e.g.
    'destination-Microsoftfabric-password' -> 'DESTINATION_MICROSOFTFABRIC_PASSWORD'."""
    return "".join(c if c.isalnum() else "_" for c in secret_name).upper()


def _local_secret(secret_name: str) -> str | None:
    return os.getenv(local_env_var(secret_name)) or None


def _describe_failure(exc: Exception, secret_name: str, url: str) -> str:
    """Build a user-facing, actionable reason for a Key Vault failure.
    Derived only from the exception type / HTTP status — never from the
    exception text, which may echo request details."""
    name = type(exc).__name__
    status = getattr(exc, "status_code", None)
    if name == "ClientAuthenticationError" and status is None:
        return (
            f"No Azure identity available to access Key Vault '{url}'. Sign in with "
            "'az login' or 'Connect-AzAccount', or set AZURE_TENANT_ID / AZURE_CLIENT_ID / "
            f"AZURE_CLIENT_SECRET in backend/.env, or put the secret in backend/.env as "
            f"{local_env_var(secret_name)}=..., then restart the app."
        )
    if name == "ResourceNotFoundError" or status == 404:
        return f"Secret '{secret_name}' was not found in Key Vault '{url}'."
    if status in (401, 403) or name == "ClientAuthenticationError":
        return (
            f"Access denied reading secret '{secret_name}' from Key Vault '{url}'. "
            "Grant the signed-in identity 'Key Vault Secrets User' (or a Get-secret access policy)."
        )
    if name == "ServiceRequestError":
        return f"Could not reach Key Vault '{url}' (network/DNS error)."
    return f"Could not retrieve secret '{secret_name}' from Key Vault '{url}' ({name})."


def _vault_url(vault_name: str | None, vault_url: str | None) -> str:
    """Resolve the effective vault URL from a name/url pair, falling back
    to the platform default vault."""
    if vault_url:
        return vault_url.rstrip("/")
    name = vault_name or DEFAULT_KEY_VAULT_NAME
    return f"https://{name}.vault.azure.net"


_clients_lock = threading.Lock()
_clients_by_vault_url: dict[str, object] = {}


def _get_client(vault_name: str | None = None, vault_url: str | None = None):
    """Lazily build (and cache) a SecretClient per resolved vault URL, using
    DefaultAzureCredential. Different clients pointing at different vaults
    each get their own cached client."""
    try:
        from azure.identity import DefaultAzureCredential
        from azure.keyvault.secrets import SecretClient
    except Exception as exc:  # noqa: BLE001
        raise KeyVaultError(
            "azure-identity / azure-keyvault-secrets packages are not installed."
        ) from exc

    url = _vault_url(vault_name, vault_url)
    with _clients_lock:
        client = _clients_by_vault_url.get(url)
        if client is None:
            credential = DefaultAzureCredential()
            client = SecretClient(vault_url=url, credential=credential)
            _clients_by_vault_url[url] = client
    return client


def get_secret(secret_name: str, vault_name: str | None = None, vault_url: str | None = None) -> str:
    """Fetch a single secret value by name from the resolved vault. Never
    logs the value. Cached for ``_SECRET_CACHE_TTL`` seconds per (vault,
    secret name) so frequent callers (e.g. an 8s ambient status poller)
    don't each trigger a fresh network round-trip to Key Vault."""
    if not secret_name:
        raise KeyVaultError("Secret name is required.")
    url = _vault_url(vault_name, vault_url)
    cache_key = (url, secret_name)
    now = time.monotonic()
    with _SECRET_CACHE_LOCK:
        cached = _SECRET_CACHE.get(cache_key)
        if cached and cached[1] > now:
            return cached[0]
    try:
        client = _get_client(vault_name, vault_url)
        secret = client.get_secret(secret_name)
        if not secret or not secret.value:
            raise KeyVaultError(f"Secret '{secret_name}' has no value.")
    except KeyVaultError:
        raise
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Key Vault secret retrieval failed for '%s' in vault '%s' (%s)",
            secret_name, url, type(exc).__name__,
        )
        local = _local_secret(secret_name)
        if local:
            logger.info("Using local env fallback %s for '%s'", local_env_var(secret_name), secret_name)
            return local
        raise KeyVaultError(_describe_failure(exc, secret_name, url)) from exc
    with _SECRET_CACHE_LOCK:
        _SECRET_CACHE[cache_key] = (secret.value, now + _SECRET_CACHE_TTL)
    return secret.value


def get_source_secret(
    source_type: str,
    vault_name: str | None = None,
    vault_url: str | None = None,
    secret_name_override: str | None = None,
) -> str:
    """Fetch the password for a given source type (e.g. 'azure_sql').

    ``secret_name_override`` lets a client use a non-standard secret name;
    otherwise the standard ``source-<Type>-password`` convention is used."""
    name = secret_name_override or SOURCE_SECRET_NAMES.get(source_type)
    if not name:
        raise KeyVaultError(f"No Key Vault secret mapped for source type '{source_type}'.")
    return get_secret(name, vault_name=vault_name, vault_url=vault_url)


def get_destination_secret(
    destination_type: str,
    vault_name: str | None = None,
    vault_url: str | None = None,
    secret_name_override: str | None = None,
) -> str:
    """Fetch the secret for a given destination type (e.g. 'fabric').

    ``secret_name_override`` lets a client use a non-standard secret name;
    otherwise the standard ``destination-<Type>-password`` convention is used."""
    name = secret_name_override or DESTINATION_SECRET_NAMES.get(destination_type)
    if not name:
        raise KeyVaultError(f"No Key Vault secret mapped for destination type '{destination_type}'.")
    return get_secret(name, vault_name=vault_name, vault_url=vault_url)


def resolve_fabric_connection_secret(client_id: str, conn):
    """Return a copy of a Fabric ``conn`` (as found in ``fabric_env.connection``)
    with ``aad_client_secret`` populated from Azure Key Vault, honoring any
    per-client vault/secret-name override configured on the Settings page.

    Falls back to ``conn.aad_client_secret`` (if one is already present on
    the object) when Key Vault can't be reached, for backward compatibility
    with any not-yet-migrated stored connections. Raises ``KeyVaultError``
    if no secret can be obtained at all. This is the single, shared place
    every Fabric-consuming service should call instead of returning
    ``cfg.fabric_env.connection`` directly, so the secret is never read
    from — or silently missing because it's no longer persisted in — the
    on-disk client config."""
    from app.services.connection_config_service import ConnectionConfigService

    try:
        kv = ConnectionConfigService().get(client_id).keyvault
        secret = get_destination_secret(
            "fabric",
            vault_name=kv.vault_name if kv else None,
            vault_url=kv.vault_url if kv else None,
            secret_name_override=destination_secret_override(kv, "fabric"),
        )
    except KeyVaultError:
        if conn.aad_client_secret:
            return conn
        raise
    return conn.model_copy(update={"aad_client_secret": secret})


def resolve_source_password(client_id: str, source_type: str, fallback_password: str | None) -> str | None:
    """Return the source password for this client from Key Vault, falling back
    to whatever is already on the connection (e.g. from config.json) when Key
    Vault has no matching secret / isn't reachable. This is the single choke
    point ``get_source_connection`` calls into, so every source-consuming
    feature (Job Configuration discovery, Data Migration, Dashboard,
    Monitoring, Assessment, ...) transparently uses Key Vault without each
    call site needing its own resolution logic."""
    from app.services.connection_config_service import ConnectionConfigService

    try:
        kv = ConnectionConfigService().get(client_id).keyvault
        return get_source_secret(
            source_type,
            vault_name=kv.vault_name if kv else None,
            vault_url=kv.vault_url if kv else None,
            secret_name_override=source_secret_override(kv, source_type),
        )
    except KeyVaultError:
        return fallback_password


def resolve_snowflake_destination_password(client_id: str, fallback_password: str | None) -> str | None:
    """Same as ``resolve_source_password`` but for the Snowflake destination
    environment (``client.snowflake_env``), used throughout the SQL -> Snowflake
    path. Single choke point called from ``get_snowflake_connection``."""
    from app.services.connection_config_service import ConnectionConfigService

    try:
        kv = ConnectionConfigService().get(client_id).keyvault
        return get_destination_secret(
            "snowflake",
            vault_name=kv.vault_name if kv else None,
            vault_url=kv.vault_url if kv else None,
            secret_name_override=destination_secret_override(kv, "snowflake"),
        )
    except KeyVaultError:
        return fallback_password

