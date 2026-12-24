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


def test_every_role_may_run_an_estimate_but_not_grant_roles():
    viewer = {"role": "viewer"}
    assert check_api(viewer, "POST", "/api/fabric-governance/default/estimate") is None
    assert check_api(viewer, "GET", "/api/fabric-governance/default/estimate/inventory") is None
    assert check_api({"role": "developer"}, "POST", "/api/fabric-governance/default/roles") is not None
