"""AI Design Studio: profiling, key detection, star vs snowflake, constraints and validation."""

import pytest

from app.models.data_modeling_model import ColumnDef, CreateModelRequest
from app.services import fabric_data_model_designer as designer
from app.services.fabric_data_modeling_service import FabricDataModelingService

ALL_DEMO = [f"SILVER_DEMO.{t}" for t in ("customers", "products", "orders", "order_items", "categories", "countries")]


class _NoClients:
    def get_client(self, client_id):
        return None


@pytest.fixture()
def svc(tmp_path, monkeypatch):
    monkeypatch.setenv("MIGRATION_STORE_DIR", str(tmp_path))
    return FabricDataModelingService(client_service=_NoClients())


def _by_name(design):
    return {m["name"]: m for m in design["models"]}


def test_normalize_type_handles_sql_and_arrow_types():
    assert designer.normalize_type("DECIMAL(10,2)")[1:] == ("DECIMAL", 10, 2)
    assert designer.normalize_type("decimal128(12, 4)")[1:] == ("DECIMAL", 12, 4)
    assert designer.normalize_type("VARCHAR(50)")[1:3] == ("VARCHAR", 50)
    assert designer.normalize_type("int64")[1] == "BIGINT"
    assert designer.normalize_type("date32[day]")[1] == "DATE"
    assert designer.normalize_type("timestamp[us, tz=UTC]")[1] == "TIMESTAMP"
    assert designer.normalize_type("bool")[1] == "BOOLEAN"


def test_keys_roles_and_star_recommendation(svc):
    d = svc.suggest_design("default", ALL_DEMO, "auto")
    roles = {p["table"].split(".")[1]: (p["role"], p["pk"]) for p in d["profiles"]}
    assert roles["order_items"] == ("fact", "order_item_id")
    assert roles["orders"] == ("header", "order_id")
    assert roles["customers"][0] == roles["products"][0] == "dimension"
    assert roles["categories"][0] == roles["countries"][0] == "subdimension"
    assert d["style"] == d["recommended_style"] == "star"
    rels = {(r["from_table"].split(".")[1], r["from_column"]): r for r in d["relationships"]}
    assert rels[("orders", "customer_id")]["orphans"] == 1          # customer 999
    assert rels[("order_items", "product_id")]["confidence"] == 1.0
    assert ("order_items", "quantity") not in rels                   # value overlap alone is not a key
    models = _by_name(d)
    assert set(models) == {"DIM_DATE", "DIM_CUSTOMER", "DIM_PRODUCT", "FACT_ORDER_ITEMS", "AGG_ORDER_ITEMS_MONTHLY"}
    # Star: lookups are flattened into their dimension.
    assert {"COUNTRY_NAME", "REGION"} <= {c["name"] for c in models["DIM_CUSTOMER"]["columns"]}
    fact_cols = {c["name"]: c for c in models["FACT_ORDER_ITEMS"]["columns"]}
    assert fact_cols["CUSTOMER_KEY"]["fk_references"] == "GOLD_AI_DEMO.DIM_CUSTOMER.CUSTOMER_KEY"
    assert fact_cols["DATE_KEY"]["fk_references"] == "GOLD_AI_DEMO.DIM_DATE.DATE_KEY"
    assert {"GROSS_AMOUNT", "NET_AMOUNT", "ORDER_ID"} <= set(fact_cols)
    assert d["validation"]["valid"], d["validation"]["issues"]


def test_snowflake_keeps_lookups_as_dimensions(svc):
    d = svc.suggest_design("default", ALL_DEMO, "snowflake")
    models = _by_name(d)
    assert {"DIM_CATEGORY", "DIM_COUNTRY"} <= set(models)
    prod = {c["name"]: c for c in models["DIM_PRODUCT"]["columns"]}
    assert prod["CATEGORY_KEY"]["fk_references"] == "GOLD_AI_DEMO.DIM_CATEGORY.CATEGORY_KEY"
    assert "DEPARTMENT" not in prod
    assert d["validation"]["valid"]


def test_apply_builds_and_tests_in_sandbox(svc):
    d = svc.suggest_design("default", ALL_DEMO, "auto")
    res = svc.apply_design(d["models"])
    assert res["success"] and len(res["models"]) == 5 and res["tests_created"] > 10
    run = svc.run_demo("default")
    assert all(s["success"] for s in run["steps"]), run["steps"]
    failing = [t["name"] for t in run["tests"] if t["status"] != "pass"]
    assert failing == ["Every CUSTOMER_KEY exists in DIM_CUSTOMER"]   # the intentional orphan order
    # Applying the same design again is blocked unless replacing.
    again = svc.apply_design(d["models"])
    assert not again["success"] and "already exists" in str(again["validation"]["issues"])
    assert svc.apply_design(d["models"], replace=True)["success"]
    assert len([m for m in svc.list_models() if m.schema_name == "GOLD_AI_DEMO"]) == 5


def test_single_table_becomes_fact(svc):
    d = svc.suggest_design("default", ["SILVER_DEMO.order_items"], "auto")
    fact = _by_name(d)["FACT_ORDER_ITEMS"]
    names = [c["name"] for c in fact["columns"]]
    assert "ORDER_ID" in names and "PRODUCT_ID" in names and "GROSS_AMOUNT" in names


def test_suggest_rejects_bad_input(svc):
    with pytest.raises(ValueError):
        svc.suggest_design("default", [], "auto")
    with pytest.raises(ValueError):
        svc.suggest_design("default", ["SILVER_DEMO.orders"], "galaxy")
    with pytest.raises(ValueError):
        svc.suggest_design("default", ["SILVER_DEMO.orders", "SILVER.real_table"], "auto")


def test_validation_catches_constraint_and_type_errors(svc):
    dim = {"name": "DIM_X", "schema_name": "GOLD", "model_type": "dimension", "source_tables": ["SILVER.x"],
           "columns": [{"name": "X_KEY", "data_type": "INTEGER", "is_primary_key": True, "source_expression": "SILVER.x.[id]"},
                       {"name": "CODE", "data_type": "VARCHAR", "precision": 9000, "source_expression": "SILVER.x.[code]"}]}
    fact = {"name": "1BAD", "schema_name": "GOLD", "model_type": "fact", "source_tables": ["SILVER.y"],
            "columns": [{"name": "QTY", "data_type": "INTEGER", "check_constraint": "[QTYY] > 0"},
                        {"name": "AMT", "data_type": "DECIMAL", "precision": 5, "scale": 9, "default_value": "abc"},
                        {"name": "CODE_FK", "data_type": "VARCHAR", "is_foreign_key": True, "fk_references": "GOLD.DIM_X.CODE"},
                        {"name": "drop", "data_type": "INTEGER", "check_constraint": "1; DROP TABLE t"}]}
    v = svc.validate_design([dim, fact])
    assert not v["valid"]
    dim_msgs = " ".join(i["message"] for i in v["issues"][0])
    fact_msgs = " ".join(i["message"] for i in v["issues"][1])
    assert "VARCHAR length" in dim_msgs
    assert "not a valid identifier" in fact_msgs
    assert "unknown column(s): QTYY" in fact_msgs
    assert "scale must be between" in fact_msgs
    assert "is not a number" in fact_msgs
    assert "not a primary key or UNIQUE" in fact_msgs
    assert "only a boolean condition" in fact_msgs


def test_constraint_ddl_and_tests(svc):
    dim = svc.create_model(CreateModelRequest(name="DIM_A", columns=[
        ColumnDef(name="A_KEY", data_type="INTEGER", is_primary_key=True),
        ColumnDef(name="EMAIL", data_type="VARCHAR", precision=120, is_unique=True)], source_tables=["SILVER.a"]))
    fact = svc.create_model(CreateModelRequest(name="FACT_B", model_type="fact", source_tables=["SILVER.b"], columns=[
        ColumnDef(name="B_KEY", data_type="INTEGER", is_primary_key=True),
        ColumnDef(name="A_KEY", data_type="INTEGER", is_foreign_key=True, fk_references="GOLD.DIM_A.A_KEY"),
        ColumnDef(name="QTY", data_type="INTEGER", check_constraint="[QTY] >= 0", default_value="0",
                  source_expression="SILVER.b.[qty]")]))
    ddl = svc.generate_sql(fact.model_id)
    assert "PRIMARY KEY NONCLUSTERED ([B_KEY]) NOT ENFORCED" in ddl.ddl
    assert "FOREIGN KEY ([A_KEY]) REFERENCES [GOLD].[DIM_A] ([A_KEY]) NOT ENFORCED" in ddl.ddl
    assert "COALESCE(SILVER.b.[qty], 0)" in ddl.dml
    assert "UNIQUE NONCLUSTERED ([EMAIL]) NOT ENFORCED" in svc.generate_sql(dim.model_id).ddl
    made = {t.name: t for t in svc.tests_from_constraints(fact.model_id)}
    assert made["CHECK [QTY] >= 0"].sql_expression.endswith("WHERE NOT ([QTY] >= 0)")
    assert made["Every A_KEY exists in DIM_A"].ref_table == "GOLD.DIM_A"
    assert svc.tests_from_constraints(fact.model_id) == []   # no duplicates on a second call
