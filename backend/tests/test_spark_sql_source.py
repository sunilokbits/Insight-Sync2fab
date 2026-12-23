"""Fabric Spark engine: SQL-family sources read over JDBC."""

import ast
from types import SimpleNamespace

from app.engine import fabric_spark_notebook as nb
from app.models.source_model import SourceType
from app.services import fabric_spark_job_service as svc_mod


def test_every_notebook_cell_is_valid_python():
    for cell in nb.build_notebook()["cells"]:
        if cell["cell_type"] == "code":
            ast.parse("".join(cell["source"]))
    # The .py definition format must carry the same new reader.
    src = nb.build_notebook_py_source()
    assert "def read_source(db, sch, tbl" in src and 'sql_host = ""' in src


def test_sql_source_branch_uses_jdbc_and_brackets():
    setup = nb._SETUP_CELL
    assert 'format("jdbc")' in setup and "com.microsoft.sqlserver.jdbc.SQLServerDriver" in setup
    assert 'f"SELECT * FROM [{sch}].[{tbl}]"' in setup
    assert "read_source(db, sch, tbl" in nb._MAIN_LOOP_CELL


def _conn(t, **kw):
    base = dict(source_type=t, account=None, username="u", password="cfg-pw", database="db1",
                warehouse=None, role=None, host="h.database.windows.net", port=1433, client_id="default")
    base.update(kw)
    return SimpleNamespace(**base)


def test_source_params_for_azure_sql(monkeypatch):
    seen = {}

    def fake_resolve(client_id, src_type, fallback):
        seen["type"] = src_type
        return "kv-pw"

    monkeypatch.setattr(svc_mod.keyvault_service, "resolve_source_password", fake_resolve)
    p = svc_mod.FabricSparkJobService._source_params("default", _conn(SourceType.AZURE_SQL))
    assert seen["type"] == "azure_sql"  # Key Vault secret for the SQL source, not Snowflake's
    assert p["source_type"] == "azure_sql"
    assert (p["sql_host"], p["sql_port"], p["sql_database"], p["sql_user"], p["sql_password"]) == \
        ("h.database.windows.net", "1433", "db1", "u", "kv-pw")
    assert p["sf_password"] == "" and p["sf_account"] == ""


def test_source_params_for_snowflake(monkeypatch):
    monkeypatch.setattr(svc_mod.keyvault_service, "resolve_source_password", lambda *a: "kv-pw")
    p = svc_mod.FabricSparkJobService._source_params(
        "default", _conn(SourceType.SNOWFLAKE, account="acct", warehouse="wh", role="r", host=""))
    assert (p["sf_account"], p["sf_password"], p["sf_warehouse"]) == ("acct", "kv-pw", "wh")
    assert p["sql_password"] == "" and p["sql_host"] == ""


def test_spark_service_prefers_active_source():
    cfg = SimpleNamespace(source_type=SourceType.AZURE_SQL, sources=[
        SimpleNamespace(connection=_conn(SourceType.SNOWFLAKE)),
        SimpleNamespace(connection=_conn(SourceType.AZURE_SQL)),
    ])
    svc = svc_mod.FabricSparkJobService(client_service=SimpleNamespace(get_client=lambda _c: cfg))
    assert svc._source("default").source_type == SourceType.AZURE_SQL
