"""Fabric Data Modeling: persistence, T-SQL generation, validation and the sandbox demo."""

import pytest

from app.models.data_modeling_model import ColumnDef, CreateModelRequest
from app.services import fabric_data_modeling_demo as demo
from app.services.fabric_data_modeling_service import FabricDataModelingService, tsql_type


class _NoClients:
    def get_client(self, client_id):
        return None


@pytest.fixture()
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("MIGRATION_STORE_DIR", str(tmp_path))
    return FabricDataModelingService(client_service=_NoClients())


def test_tsql_type_mapping():
    assert tsql_type("VARCHAR") == "VARCHAR(256)"
    assert tsql_type("VARCHAR", 50) == "VARCHAR(50)"
    assert tsql_type("NUMBER") == "DECIMAL(38,0)"
    assert tsql_type("DECIMAL", 12, 2) == "DECIMAL(12,2)"
    assert tsql_type("INTEGER") == "INT"
    assert tsql_type("BOOLEAN") == "BIT"
    assert tsql_type("TIMESTAMP_NTZ") == "DATETIME2(6)"
    assert tsql_type("VARIANT") == "VARCHAR(8000)"


def test_models_persist_across_service_instances(svc, tmp_path):
    m = svc.create_model(CreateModelRequest(name="DIM_X", columns=[ColumnDef(name="X_KEY", data_type="INTEGER")]))
    other = FabricDataModelingService(client_service=_NoClients())
    assert other.get_model(m.model_id).name == "DIM_X"
    assert (tmp_path / "fabric_data_models.json").exists()


def test_view_ddl_and_group_by_expressions(svc):
    svc.load_demo()
    by_name = {m.name: m for m in svc.list_models()}
    view_sql = svc.generate_sql(by_name["VW_CUSTOMER_REVENUE"].model_id)
    assert "CREATE VIEW" in view_sql.ddl.upper()
    agg_sql = svc.generate_sql(by_name["AGG_MONTHLY_SALES"].model_id)
    assert "GROUP BY" in agg_sql.dml.upper()
    assert "COUNT(DISTINCT" in agg_sql.dml.upper()
    fact_sql = svc.generate_sql(by_name["FACT_SALES"].model_id)
    assert "INSERT INTO" in fact_sql.dml.upper()
    assert "CANCELLED" in fact_sql.dml


def test_demo_load_validates_and_summarises(svc):
    loaded = svc.load_demo()
    assert loaded == {"models": 6, "test_cases": 10}
    s = svc.get_summary()
    assert (s.total_models, s.fact_tables, s.dimensions, s.aggregates, s.views) == (6, 1, 3, 1, 1)
    health = svc.validate_all()
    assert all(i["level"] != "error" for issues in health.values() for i in issues)
    er = svc.get_er_diagram()
    fks = [r for r in er.relationships if r["kind"] == "fk"]
    assert len(fks) == 3 and all(r["to_id"] for r in fks)


def test_demo_run_end_to_end(svc):
    result = svc.run_demo("default")
    rows = {s["model"]: s["rows"] for s in result["steps"]}
    assert all(s["success"] for s in result["steps"]), result["steps"]
    assert rows["DIM_CUSTOMER"] == 8 and rows["FACT_SALES"] == 16
    # Dimensions are built before the fact, and the fact before the aggregate.
    order = [s["model"] for s in result["steps"]]
    assert order.index("DIM_CUSTOMER") < order.index("FACT_SALES") < order.index("AGG_MONTHLY_SALES")
    assert result["test_counts"]["pass"] == 9
    assert result["test_counts"]["fail"] == 1
    failing = [t["name"] for t in result["tests"] if t["status"] == "fail"]
    assert failing == ["Every sale has a known customer (fails on purpose: order 5010)"]
    fact = next(m for m in svc.list_models() if m.name == "FACT_SALES")
    preview = svc.preview_model("default", fact.model_id, limit=5)
    assert preview["available"] and len(preview["rows"]) == 5 and preview["total_rows"] == 16


def test_demo_remove_keeps_user_models(svc):
    mine = svc.create_model(CreateModelRequest(name="MY_TABLE", columns=[ColumnDef(name="ID", data_type="INTEGER")]))
    svc.run_demo("default")
    out = svc.remove_demo()
    assert out["models_removed"] == 6
    assert [m.model_id for m in svc.list_models()] == [mine.model_id]
    assert svc.list_test_cases() == []


def test_sandbox_sql_rewrite():
    sql = f"SELECT * FROM [{demo.DEMO_SILVER}].[orders] JOIN {demo.DEMO_GOLD}.DIM_DATE d ON 1=1"
    out = demo.to_sandbox_sql(sql)
    assert f"[{demo.DEMO_SILVER}__orders]" in out
    assert f"{demo.DEMO_GOLD}__DIM_DATE" in out
