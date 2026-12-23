"""Regression tests: an Azure SQL source on a Fabric path must stay Azure SQL.

Runs against a temporary copy of the client store (MIGRATION_STORE_DIR) so the
real migrations/*.json files are never touched."""

import os
import shutil
import tempfile
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parents[1]


@pytest.fixture()
def store(monkeypatch):
    """Point every ClientService (new and already-created module-level ones)
    at a temporary copy of the store, so the real files are never written."""
    import gc
    import app.main  # noqa: F401  (creates the module-level service instances)
    from app.services.client_service import ClientService
    tmp = Path(tempfile.mkdtemp())
    for f in (BACKEND / "migrations").glob("*.json"):
        shutil.copy(f, tmp)
    real = {f.name: f.read_bytes() for f in (BACKEND / "migrations").glob("*.json")}
    monkeypatch.setattr(ClientService.__init__, "__defaults__", (tmp,))
    for obj in gc.get_objects():
        if isinstance(obj, ClientService):
            monkeypatch.setattr(obj, "_dir", tmp)
    yield tmp
    # Guard: the real store must be byte-for-byte unchanged.
    assert {f.name: f.read_bytes() for f in (BACKEND / "migrations").glob("*.json")} == real
    shutil.rmtree(tmp, ignore_errors=True)


def _client():
    from fastapi.testclient import TestClient
    import app.main as m
    c = TestClient(m.app)
    c.cookies.set("mig_session", m._session_signer.dumps(
        {"email": "t@localhost.test", "display_name": "T", "role": "admin"}))
    return c


def test_saving_sql_source_sets_active_source_type(store):
    from app.services.client_service import ClientService
    svc = ClientService()
    cfg = svc.get_client("default")
    if cfg is None:
        pytest.skip("no default client in store")
    cfg.source_type = "snowflake"          # the stale state the bug left behind
    svc.update_client("default", cfg)
    r = _client().post("/api/settings/default/source", json={
        "client_id": "default", "source_id": "regress_src", "source_type": "azure_sql",
        "host": "regress.database.windows.net", "port": 1433, "database": "db1",
        "username": "u", "password": "", "use_ssl": False, "extra_params": {}})
    assert r.status_code == 200, r.text
    assert ClientService().get_client("default").source_type == "azure_sql"


def test_path_context_ignores_source_type_the_path_cannot_use(store):
    from app.services.client_service import ClientService
    from app.services.migration_path_service import MigrationPathService
    svc = ClientService()
    cfg = svc.get_client("default")
    if cfg is None:
        pytest.skip("no default client in store")
    cfg.migration_path, cfg.destination_type, cfg.source_type = "sqlserver_to_fabric", "fabric", "snowflake"
    svc.update_client("default", cfg)
    ctx = MigrationPathService().path_context("default")
    assert ctx["source_type"] in ("sql_server", "azure_sql")
    assert "azure_sql" in ctx["source_types"]


def test_synapse_connector_uses_connection_type_for_key_vault(monkeypatch):
    from app.engine import synapse_source_connector as syn
    from app.models.source_model import SourceConnection
    from app.services import keyvault_service
    seen = {}

    def fake_resolve(client_id, source_type, fallback):
        seen["type"] = source_type
        return None  # forces the "password required" error before any network call

    monkeypatch.setattr(keyvault_service, "resolve_source_password", fake_resolve)
    monkeypatch.setattr(syn, "_require_driver", lambda: None)
    conn = SourceConnection(client_id="default", source_id="x", source_type="azure_sql",
                            host="h.database.windows.net", database="d", username="u", password="")
    with pytest.raises(syn.SynapseSourceError):
        syn.get_synapse_source_connection(conn)
    assert seen["type"] == "azure_sql"
