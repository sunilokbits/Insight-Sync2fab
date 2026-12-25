"""FinOps cost advisor: capacity fit, pricing, calibration and validation."""

import pytest

from app.services import fabric_cost_estimator as est
from app.services.access_control import check_api

BIG = [{"name": "dbo.sales", "size_gb": 100, "load_type": "full"}]


def _sku(res, sku):
    return next(s for s in res["skus"] if s["sku"] == sku)


def test_in_app_engine_math_and_window_warning():
    res = est.estimate(BIG, {"sku": "F2"})
    sm = res["summary"]
    assert sm["source_gb"] == 100 and sm["delta_gb"] == 25
    # 25 GB Delta written 3x (landing, Bronze, Silver) at 65 CU-s/GB + Silver read of Bronze at 7.6
    assert res["summary"]["initial_cu_hours"] == pytest.approx((75 * 65 + 25 * 7.6) / 3600, abs=1e-3)
    assert sm["verdict"] == "fits"
    # 4e8 rows at the default 8,000 rows/s = 13.9 h, longer than one 8 h window
    assert not sm["fits_time"]
    assert any("longer than your window" in r["title"] for r in res["recommendations"])
    assert sm["capacity_month_usd"] == pytest.approx(2 * 0.18 * 730)


def test_spark_scales_with_sku_and_large_loads_throttle_small_skus():
    tables = [{"name": "dbo.events", "size_gb": 20_000, "load_type": "full"}]
    res = est.estimate(tables, {"engine": "spark", "sku": "F2"})
    assert res["summary"]["verdict"] == "throttles"
    assert res["summary"]["spark_vcores"] == 12           # 2 CU x 2 x 3 burst
    rec = res["summary"]["recommended_sku"]
    assert est.SKU_CU[rec] > 2
    assert _sku(res, rec)["verdict"] == "fits"
    assert any(r["severity"] == "critical" for r in res["recommendations"])
    # more vCores on a bigger SKU -> shorter load
    f64 = est.estimate(tables, {"engine": "spark", "sku": "F64"})
    assert f64["summary"]["initial_duration_sec"] < res["summary"]["initial_duration_sec"]


def test_auto_sku_prefers_known_sku_and_recommends_cheaper_one():
    res = est.estimate(BIG, {"sku": "auto"}, known_sku="F64")
    assert res["summary"]["sku"] == "F64"
    assert res["summary"]["recommended_sku"] == "F2"
    assert any("is enough for this workload" in r["title"] for r in res["recommendations"])
    assert res["confidence"]["level"] in ("low", "medium")


def test_reserved_pricing_and_snowflake_source_cost():
    res = est.estimate(BIG, {"sku": "F8", "pricing": "reserved", "source_type": "snowflake",
                             "snowflake_wh_size": "small", "snowflake_credit_price": 2})
    sm = res["summary"]
    assert sm["capacity_month_usd"] == pytest.approx(8 * 0.18 * 730 * 0.59, abs=0.01)
    sc = sm["source_cost"]
    assert sc["credits_per_hour"] == 2
    assert sc["initial_usd"] == pytest.approx((sm["initial_duration_sec"] + 60) / 3600 * 2 * 2, rel=1e-3)
    assert any(step["label"] == "Snowflake source compute" for step in res["calculation"])


def test_incremental_moves_less_than_full_each_run():
    full = est.estimate([{"name": "t", "rows": 50_000_000, "load_type": "full"}], {"build_silver": False})
    incr = est.estimate([{"name": "t", "rows": 50_000_000, "load_type": "incremental"}], {"build_silver": False})
    assert incr["summary"]["monthly_cu_hours"] < full["summary"]["monthly_cu_hours"]
    assert incr["tables"][0]["change_fraction"] == pytest.approx(0.05)


def test_calibration_from_run_history_is_used():
    runs = [{"results": [{"bronze": {"rows": 100_000}, "duration_sec": 10},
                         {"bronze": {"rows": 300_000}, "duration_sec": 10},
                         {"bronze": {"rows": 5}, "duration_sec": 1}]}]     # too small: ignored
    cal = est.calibrate_from_runs(runs)
    assert cal == {"rows_per_sec": 20_000.0, "samples": 2}
    res = est.estimate([{"name": "t", "rows": 2_000_000}], {}, cal)
    assert res["summary"]["initial_duration_sec"] == pytest.approx(100)
    assert "measured" in res["summary"]["rows_per_sec_source"]


@pytest.mark.parametrize("tables,settings,msg", [
    ([], {}, "at least one table"),
    ([{"name": "t", "rows": -1}], {}, "negative"),
    ([{"name": "t"}], {}, "row count or its size"),
    (BIG, {"sku": "F3"}, "Unknown SKU"),
    (BIG, {"baseline_util_pct": 90, "target_util_pct": 80}, "higher than the baseline"),
    (BIG, {"compression_ratio": "abc"}, "must be a number"),
    (BIG, {"window_days": 0}, "between"),
])
def test_validation(tables, settings, msg):
    with pytest.raises(est.EstimateError, match=msg):
        est.estimate(tables, settings)


def _gov(monkeypatch, jobs, stats=None, error=None):
    from types import SimpleNamespace
    from app.models.source_model import SourceConnection
    from app.services import (assessment_service, fabric_governance_service as fgs, snowflake_assessment_service,
                              source_size_service, synapse_assessment_service)
    for mod in (assessment_service, snowflake_assessment_service, synapse_assessment_service):
        monkeypatch.setattr(mod, "_reports", {}, raising=False)
    conns = [SourceConnection(client_id="c1", source_id="sf", source_type="snowflake", database="SALES"),
             SourceConnection(client_id="c1", source_id="sql", source_type="azure_sql", database="pocdb")]
    cfg = SimpleNamespace(sources=[SimpleNamespace(connection=c) for c in conns])
    clients = SimpleNamespace(get_client=lambda cid: cfg)
    monkeypatch.setattr(fgs.FabricService, "get_table_jobs", lambda self, cid: jobs)
    seen = {}

    def fake_stats(conn):
        seen["source_id"] = conn.source_id
        if error:
            raise RuntimeError(error)
        return {"tables": stats, "method": "test catalog", "elapsed_sec": 0.1}
    monkeypatch.setattr(source_size_service, "table_stats", fake_stats)
    svc = fgs.FabricGovernanceService(client_service=clients)
    svc._movement = SimpleNamespace(get_movement_runs=lambda cid: [])
    return svc, seen


STATS = [{"schema": "dbo", "table": "Orders", "rows": 5_000_000, "size_gb": 2.5, "allocated_gb": 3},
         {"schema": "dbo", "table": "Customers", "rows": 20_000, "size_gb": 0.01, "allocated_gb": 0.02},
         {"schema": "stage", "table": "tmp_load", "rows": 10, "size_gb": 0.0, "allocated_gb": 0.0}]


def test_inventory_lists_only_the_live_source_tables(monkeypatch):
    jobs = [{"source_schema": "dbo", "source_table": "orders", "load_type": "incremental"},
            {"source_schema": "dbo", "source_table": "missing_tbl", "load_type": "full"}]
    svc, seen = _gov(monkeypatch, jobs, STATS)
    inv = svc.estimate_inventory("c1", source_id="sql")
    assert seen["source_id"] == "sql"
    by = {t["name"].lower(): t for t in inv["tables"]}
    assert set(by) == {"dbo.orders", "dbo.customers", "stage.tmp_load"}  # configured-only table dropped
    assert all(t["size_source"] == "source (live)" for t in inv["tables"])
    assert by["dbo.orders"]["rows"] == 5_000_000 and by["dbo.orders"]["size_gb"] == 2.5
    assert by["dbo.orders"]["load_type"] == "incremental" and by["dbo.orders"]["configured"]
    # Configured tables start ticked, the rest don't.
    assert by["dbo.orders"]["selected"] and not by["dbo.customers"]["selected"]
    assert inv["live"]["matched"] == 1 and inv["live"]["missing"] == ["dbo.missing_tbl"]
    assert [s["source_id"] for s in inv["sources"]] == ["sf", "sql"]


def test_inventory_ticks_every_table_when_nothing_is_configured(monkeypatch):
    svc, seen = _gov(monkeypatch, [], STATS)
    inv = svc.estimate_inventory("c1", source_type="snowflake")
    assert seen["source_id"] == "sf" and len(inv["tables"]) == 3
    assert inv["tables"][0]["name"] == "dbo.Orders"  # largest first
    assert all(t["selected"] for t in inv["tables"])


def test_inventory_matches_on_unique_table_name_when_schema_differs(monkeypatch):
    svc, _ = _gov(monkeypatch, [{"source_schema": "BRONZE", "source_table": "CUSTOMERS", "load_type": "incremental"}], STATS)
    inv = svc.estimate_inventory("c1", source_id="sql")
    by = {t["name"]: t for t in inv["tables"]}
    assert len(by) == 3 and by["dbo.Customers"]["configured"] and by["dbo.Customers"]["load_type"] == "incremental"
    assert inv["live"]["matched"] == 1 and not inv["live"]["missing"]


def test_inventory_survives_a_source_that_cannot_be_read(monkeypatch):
    svc, _ = _gov(monkeypatch, [{"source_schema": "dbo", "source_table": "Orders"}], error="Login failed\nsecret detail")
    inv = svc.estimate_inventory("c1", source_id="sql")
    assert inv["tables"][0]["size_source"] == "unknown"
    assert inv["live"]["error"] == "Login failed"
    assert any("Couldn't read sizes" in n for n in inv["notes"])


def test_source_size_rows_are_normalised():
    from app.services.source_size_service import _rows
    out = _rows([("dbo", "t", None, 1024 ** 3, 2 * 1024 ** 3), ("dbo", None, 1, 1, 1)])
    assert out == [{"schema": "dbo", "table": "t", "rows": 0, "size_gb": 1.0, "allocated_gb": 2.0}]


def test_every_role_may_run_an_estimate_but_not_grant_roles():
    viewer = {"role": "viewer"}
    assert check_api(viewer, "POST", "/api/fabric-governance/default/estimate") is None
    assert check_api(viewer, "GET", "/api/fabric-governance/default/estimate/inventory") is None
    assert check_api({"role": "developer"}, "POST", "/api/fabric-governance/default/roles") is not None
