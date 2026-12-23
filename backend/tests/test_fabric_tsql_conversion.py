"""T-SQL source (Azure SQL / SQL Server) → Fabric Warehouse conversion."""

from types import SimpleNamespace

from app.engine.fabric_sql_converter import FabricSqlConverter
from app.models.source_model import SourceType
from app.services import fabric_sql_conversion_service as svc_mod

conv = FabricSqlConverter()


def test_tsql_view_is_rewrapped_as_create_or_alter():
    ddl = "CREATE VIEW [dbo].[vOrders] WITH SCHEMABINDING AS\nSELECT o.id FROM dbo.Orders o"
    r = conv.convert_tsql_view("dbo", "vOrders", ddl)
    assert r.converted_sql.startswith("CREATE OR ALTER VIEW [dbo].[vOrders] AS\nSELECT o.id")
    assert r.status == "auto"


def test_tsql_procedure_flags_unsupported_features():
    ddl = ("CREATE PROCEDURE dbo.usp_Load AS\nBEGIN\n"
           "DECLARE c CURSOR FOR SELECT id FROM dbo.T WITH (NOLOCK);\nEND")
    r = conv.convert_tsql_procedure("dbo", "usp_Load", ddl)
    assert r.converted_sql.startswith("CREATE OR ALTER PROCEDURE [dbo].[usp_Load]")
    assert r.status == "needs_review"
    msgs = " ".join(w.message for w in r.warnings)
    assert "Cursors" in msgs and "NOLOCK" in msgs


def test_tsql_header_found_after_leading_comment():
    ddl = "/* Loads activity\n   rows */\nCREATE PROC dbo.usp_X @a int AS SELECT @a"
    r = conv.convert_tsql_procedure("dbo", "usp_X", ddl)
    assert "CREATE OR ALTER PROCEDURE [dbo].[usp_X] @a int" in r.converted_sql
    assert r.converted_sql.startswith("/* Loads activity")
    assert r.status == "auto"
    v = conv.convert_tsql_view("dbo", "v", "-- note\nCREATE VIEW dbo.v AS SELECT 1 AS x")
    assert v.converted_sql == "-- note\nCREATE OR ALTER VIEW [dbo].[v] AS\nSELECT 1 AS x"


def test_tsql_function_is_manual():
    r = conv.convert_tsql_function("dbo", "fnX", "CREATE FUNCTION dbo.fnX() RETURNS INT AS BEGIN RETURN 1 END")
    assert r.status == "manual"


def _src(t):
    return SimpleNamespace(connection=SimpleNamespace(source_type=t))


def test_conversion_service_prefers_active_source():
    cfg = SimpleNamespace(source_type=SourceType.AZURE_SQL,
                          sources=[_src(SourceType.SNOWFLAKE), _src(SourceType.AZURE_SQL)])
    svc = svc_mod.FabricSqlConversionService(client_service=SimpleNamespace(get_client=lambda _cid: cfg))
    conn = svc._source_conn("default")
    assert conn.source_type == SourceType.AZURE_SQL
    assert svc._connector(conn) is svc_mod.synsrc


def test_conversion_service_routes_tsql_ddl_through_sql_connector(monkeypatch):
    cfg = SimpleNamespace(source_type=SourceType.AZURE_SQL, sources=[_src(SourceType.AZURE_SQL)])
    svc = svc_mod.FabricSqlConversionService(client_service=SimpleNamespace(get_client=lambda _cid: cfg))
    monkeypatch.setattr(svc_mod.synsrc, "get_object_ddl",
                        lambda *a, **k: "CREATE VIEW dbo.v AS SELECT 1 AS x")
    ref = SimpleNamespace(object_type="view", schema_name="dbo", name="v", signature=None)
    report = svc.convert_objects("default", "db", [ref])
    assert report.objects[0].target_ddl.startswith("CREATE OR ALTER VIEW [dbo].[v]")
    assert report.views_converted == 1
