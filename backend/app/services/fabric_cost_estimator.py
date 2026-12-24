"""FinOps cost advisor for migrations into Microsoft Fabric.

Works without capacity-admin access: instead of reading the capacity
metrics, it models the work a migration will do and prices it against the
Fabric F-SKU you pick (or recommends one).

Everything here is a deterministic, explainable estimate — no external AI
service. Each number is traceable through ``calculation`` in the result, and
every rate is an editable assumption. When the app has its own run history,
the measured throughput replaces the default one (calibration).

Model, per table:
  source GB  = size_gb, or rows x avg row bytes
  Delta GB   = source GB / compression ratio            (Parquet + Delta)
  run time   = engine throughput (in-app rows/s, Spark MB/s per vCore,
               or pipeline Copy MB/s per ITO)
  CU-seconds = engine compute (Spark vCores / 2, Copy 1.5 CU per ITO)
             + OneLake I/O (GB written / read x CU-s per GB)
             + Warehouse CU for Gold builds (optional)
Capacity fit: Fabric smooths background jobs over 24 h, so a day's
CU-seconds are compared with SKU CU x 86,400 minus what other workloads
already use (baseline).
"""

from __future__ import annotations

import math
from statistics import median
from typing import Any, Optional

# ── Catalog: list prices and rates (all overridable from the UI) ──────
SKUS = [("F2", 2), ("F4", 4), ("F8", 8), ("F16", 16), ("F32", 32), ("F64", 64),
        ("F128", 128), ("F256", 256), ("F512", 512), ("F1024", 1024), ("F2048", 2048)]
SKU_CU = dict(SKUS)
HOURS_PER_MONTH = 730
SECONDS_PER_DAY = 86_400

# Snowflake warehouse credits per hour by size (standard warehouses).
SNOWFLAKE_CREDITS_PER_HOUR = {"XSMALL": 1, "SMALL": 2, "MEDIUM": 4, "LARGE": 8, "XLARGE": 16,
                              "2XLARGE": 32, "3XLARGE": 64, "4XLARGE": 128}

DEFAULTS: dict[str, Any] = {
    # Capacity & pricing
    "sku": "auto",                    # "auto" or an F-SKU
    "pricing": "payg",                # payg | reserved
    "price_per_cu_hour": 0.18,        # US list price, pay-as-you-go (USD)
    "reserved_discount_pct": 41.0,    # 1-year reservation vs pay-as-you-go
    "baseline_util_pct": 20.0,        # capacity already used by other workloads
    "target_util_pct": 80.0,          # keep total utilisation under this
    # Migration plan
    "engine": "app",                  # app | spark | pipeline
    "window_days": 1,                 # spread the initial load over N days
    "load_window_hours": 8,           # hours per day available for loading
    "build_silver": True,
    "build_gold": False,
    "gold_fraction": 0.3,             # Gold size as a share of Silver
    "runs_per_day": 1,                # ongoing scheduled runs
    "daily_change_pct": 5.0,          # rows changed per day (incremental tables)
    # Data shape
    "avg_row_bytes": 250,
    "compression_ratio": 4.0,         # source bytes -> Delta/Parquet bytes
    "retention_days": 7,              # Delta time-travel kept before VACUUM
    "landing_retention_days": 30,     # raw landing files kept under Files/
    "storage_price_gb_month": 0.023,  # OneLake storage (USD per GB-month)
    # Engine throughput
    "app_rows_per_sec": None,         # None -> calibrate from run history, else default
    "app_rows_per_sec_default": 8_000,
    "spark_pool_vcores": 24,
    "spark_mbps_per_vcore": 2.5,
    "spark_session_startup_sec": 180,
    "pipeline_ito": 4,
    "pipeline_mbps_per_ito": 10.0,
    "pipeline_cu_per_ito": 1.5,
    "pipeline_overhead_sec": 30,
    # Consumption rates
    "onelake_write_cu_per_gb": 65.0,  # ~2,626 CU-s per 10,000 x 4 MB writes via proxy
    "onelake_read_cu_per_gb": 7.6,    # ~306 CU-s per 10,000 x 4 MB reads via proxy
    "warehouse_cu_per_gb": 30.0,      # Gold T-SQL build per GB processed
    "merge_rewrite_factor": 5.0,      # Delta MERGE rewrites ~5x the changed data
    # Source side (Snowflake sources only)
    "source_type": "",
    "snowflake_wh_size": "MEDIUM",
    "snowflake_credit_price": 3.0,    # Enterprise edition list price (USD/credit)
}

_NUMERIC = {k for k, v in DEFAULTS.items() if isinstance(v, (int, float)) and not isinstance(v, bool)}
_LIMITS = {  # (min, max) sanity limits for user input
    "price_per_cu_hour": (0.0, 10.0), "reserved_discount_pct": (0, 90), "baseline_util_pct": (0, 95),
    "target_util_pct": (10, 100), "window_days": (1, 365), "load_window_hours": (1, 24),
    "gold_fraction": (0, 5), "runs_per_day": (0, 96), "daily_change_pct": (0, 100),
    "avg_row_bytes": (8, 1_000_000), "compression_ratio": (1, 50), "retention_days": (0, 365),
    "landing_retention_days": (0, 3650), "storage_price_gb_month": (0, 10),
    "app_rows_per_sec_default": (1, 10_000_000), "spark_pool_vcores": (2, 4096),
    "spark_mbps_per_vcore": (0.01, 1000), "spark_session_startup_sec": (0, 3600),
    "pipeline_ito": (1, 256), "pipeline_mbps_per_ito": (0.01, 1000), "pipeline_cu_per_ito": (0, 100),
    "pipeline_overhead_sec": (0, 3600), "onelake_write_cu_per_gb": (0, 10_000),
    "onelake_read_cu_per_gb": (0, 10_000), "warehouse_cu_per_gb": (0, 10_000),
    "merge_rewrite_factor": (1, 100), "snowflake_credit_price": (0, 100),
}


class EstimateError(ValueError):
    """Bad input for an estimate (shown to the user as-is)."""


def catalog() -> dict:
    return {"skus": [{"sku": s, "cu": cu, "payg_month": round(cu * DEFAULTS["price_per_cu_hour"] * HOURS_PER_MONTH, 2)}
                     for s, cu in SKUS],
            "defaults": DEFAULTS, "snowflake_sizes": list(SNOWFLAKE_CREDITS_PER_HOUR)}


# ── Input handling ─────────────────────────────────────────────────────
def _settings(raw: Optional[dict]) -> dict:
    s = dict(DEFAULTS)
    for k, v in (raw or {}).items():
        if k not in DEFAULTS or v is None or v == "":
            continue
        if k in _NUMERIC or k == "app_rows_per_sec":
            try:
                v = float(v)
            except (TypeError, ValueError):
                raise EstimateError(f"'{k}' must be a number.") from None
            if not math.isfinite(v):
                raise EstimateError(f"'{k}' must be a finite number.")
            lo, hi = _LIMITS.get(k, (0, 1e12))
            if not lo <= v <= hi:
                raise EstimateError(f"'{k}' must be between {lo:g} and {hi:g}.")
        elif isinstance(DEFAULTS[k], bool):
            v = bool(v)
        else:
            v = str(v)
        s[k] = v
    if s["sku"] != "auto" and s["sku"] not in SKU_CU:
        raise EstimateError(f"Unknown SKU '{s['sku']}'. Use one of {', '.join(SKU_CU)} or auto.")
    if s["engine"] not in ("app", "spark", "pipeline"):
        raise EstimateError("engine must be app, spark or pipeline.")
    if s["pricing"] not in ("payg", "reserved"):
        raise EstimateError("pricing must be payg or reserved.")
    if s["target_util_pct"] <= s["baseline_util_pct"]:
        raise EstimateError("Target utilisation must be higher than the baseline already in use.")
    s["snowflake_wh_size"] = s["snowflake_wh_size"].upper()
    if s["snowflake_wh_size"] not in SNOWFLAKE_CREDITS_PER_HOUR:
        raise EstimateError("Unknown Snowflake warehouse size.")
    for k in ("window_days", "runs_per_day", "retention_days", "landing_retention_days", "spark_pool_vcores", "pipeline_ito"):
        s[k] = int(round(s[k]))
    return s


def _tables(raw: list) -> list[dict]:
    if not raw:
        raise EstimateError("Add at least one table (or a scenario) to estimate.")
    if len(raw) > 5000:
        raise EstimateError("Too many tables in one estimate (max 5,000).")
    out = []
    for i, t in enumerate(raw):
        name = str((t or {}).get("name") or f"table_{i + 1}").strip()[:256]
        try:
            rows = float(t.get("rows") or 0)
            size_gb = float(t.get("size_gb") or 0)
        except (TypeError, ValueError):
            raise EstimateError(f"{name}: rows and size must be numbers.") from None
        if rows < 0 or size_gb < 0 or not math.isfinite(rows) or not math.isfinite(size_gb):
            raise EstimateError(f"{name}: rows and size cannot be negative.")
        if rows > 1e13 or size_gb > 5e6:
            raise EstimateError(f"{name}: size is out of range.")
        if rows == 0 and size_gb == 0:
            raise EstimateError(f"{name}: enter its row count or its size.")
        load = str(t.get("load_type") or "full").lower()
        if load not in ("full", "incremental"):
            raise EstimateError(f"{name}: load type must be full or incremental.")
        out.append({"name": name, "rows": rows, "size_gb": size_gb, "load_type": load,
                    "has_pk": bool(t.get("has_pk", True)), "size_source": str(t.get("size_source") or "manual")})
    return out


def calibrate_from_runs(runs: list[dict]) -> dict:
    """Median in-app throughput (rows/s) from past Data Movement runs."""
    samples = []
    for run in runs or []:
        for r in run.get("results") or []:
            rows = ((r.get("bronze") or {}).get("rows") or 0)
            dur = r.get("duration_sec") or 0
            if rows >= 1000 and dur > 0.5:
                samples.append(rows / dur)
    if not samples:
        return {"rows_per_sec": None, "samples": 0}
    return {"rows_per_sec": round(median(samples), 1), "samples": len(samples)}


# ── Per-table engine model ─────────────────────────────────────────────
def _spark_vcores(s: dict, cu: int) -> int:
    # 1 CU = 2 Spark vCores, with up to 3x burst for Spark jobs.
    return max(2, min(s["spark_pool_vcores"], cu * 2 * 3))


def _load_work(s: dict, gb_src: float, rows: float, cu: int, rows_per_sec: float) -> tuple[float, float]:
    """(seconds, engine CU-seconds) to move gb_src of source data once."""
    mb = gb_src * 1000
    if s["engine"] == "spark":
        v = _spark_vcores(s, cu)
        sec = mb / (v * s["spark_mbps_per_vcore"])
        return sec, sec * v / 2
    if s["engine"] == "pipeline":
        sec = mb / (s["pipeline_ito"] * s["pipeline_mbps_per_ito"]) + s["pipeline_overhead_sec"]
        return sec, sec * s["pipeline_ito"] * s["pipeline_cu_per_ito"]
    return rows / rows_per_sec, 0.0          # in-app engine runs on App Service, not on the capacity


def _io_cu(s: dict, written_gb: float, read_gb: float) -> float:
    return written_gb * s["onelake_write_cu_per_gb"] + read_gb * s["onelake_read_cu_per_gb"]


def _table_model(s: dict, t: dict, cu: int, rows_per_sec: float) -> dict:
    gb_src = t["size_gb"] or t["rows"] * s["avg_row_bytes"] / 1e9
    rows = t["rows"] or gb_src * 1e9 / s["avg_row_bytes"]
    gb_delta = gb_src / s["compression_ratio"]
    land = 1 if s["engine"] == "app" else 0           # the in-app engine also keeps raw Parquet under Files/
    silver = 1 if s["build_silver"] else 0
    gold_gb = gb_delta * s["gold_fraction"] if s["build_gold"] else 0.0

    # Initial (full) load
    sec, eng_cu = _load_work(s, gb_src, rows, cu, rows_per_sec)
    written = gb_delta * (land + 1 + silver) + gold_gb
    read = gb_delta * silver + (gb_delta if s["build_gold"] else 0)
    wh_cu = gb_delta * s["warehouse_cu_per_gb"] if s["build_gold"] else 0.0
    init_cu = eng_cu + _io_cu(s, written, read) + wh_cu

    # One ongoing run
    incr = t["load_type"] == "incremental"
    frac = min(1.0, s["daily_change_pct"] / 100 / max(s["runs_per_day"], 1)) if incr else 1.0
    run_src, run_rows = gb_src * frac, rows * frac
    run_sec, run_eng = _load_work(s, run_src, run_rows, cu, rows_per_sec) if frac > 0 else (0.0, 0.0)
    bronze_w = gb_delta * frac * (min(s["merge_rewrite_factor"], 1 / frac) if incr and t["has_pk"] and frac else 1)
    run_written = gb_delta * frac * land + bronze_w + gb_delta * silver + gold_gb   # Silver is rebuilt in full each run
    run_read = gb_delta * silver + (gb_delta if s["build_gold"] else 0)
    run_cu = run_eng + _io_cu(s, run_written, run_read) + wh_cu

    # Steady-state OneLake storage
    versions = s["runs_per_day"] * s["retention_days"]
    bronze_hist = gb_delta * frac * versions if (not incr or t["has_pk"]) else 0.0
    silver_hist = gb_delta * versions * silver
    landing = gb_delta * frac * s["runs_per_day"] * s["landing_retention_days"] * land + gb_delta * land
    storage = gb_delta * (1 + silver) + gold_gb + bronze_hist + silver_hist + landing

    return {"name": t["name"], "load_type": t["load_type"], "size_source": t["size_source"],
            "rows": round(rows), "source_gb": round(gb_src, 3), "delta_gb": round(gb_delta, 3),
            "initial_sec": round(sec, 1), "initial_cu_s": round(init_cu, 1),
            "run_sec": round(run_sec, 1), "run_cu_s": round(run_cu, 1),
            "storage_gb": round(storage, 3), "change_fraction": round(frac, 4),
            "_parts": {"engine_cu": eng_cu, "io_cu": _io_cu(s, written, read), "wh_cu": wh_cu,
                       "written_gb": written, "read_gb": read,
                       "live_gb": gb_delta * (1 + silver) + gold_gb, "versions_gb": bronze_hist + silver_hist,
                       "landing_gb": landing}}


# ── SKU evaluation ─────────────────────────────────────────────────────
def _evaluate_sku(s: dict, tables: list[dict], sku: str, rows_per_sec: float) -> dict:
    cu = SKU_CU[sku]
    models = [_table_model(s, t, cu, rows_per_sec) for t in tables]
    startup = s["spark_session_startup_sec"] if s["engine"] == "spark" else 0
    spark_v = _spark_vcores(s, cu) if s["engine"] == "spark" else 0
    init_sec = sum(m["initial_sec"] for m in models) + startup
    init_cu = sum(m["initial_cu_s"] for m in models) + startup * spark_v / 2
    run_sec = sum(m["run_sec"] for m in models) + startup
    run_cu = sum(m["run_cu_s"] for m in models) + startup * spark_v / 2
    daily_cap = cu * SECONDS_PER_DAY
    headroom = (s["target_util_pct"] - s["baseline_util_pct"]) / 100 * daily_cap
    init_daily_pct = init_cu / s["window_days"] / daily_cap * 100
    ongoing_daily_pct = run_cu * s["runs_per_day"] / daily_cap * 100
    window_sec = s["window_days"] * s["load_window_hours"] * 3600
    fits_cu = init_cu / s["window_days"] <= headroom and run_cu * s["runs_per_day"] <= headroom
    fits_time = init_sec <= window_sec
    total_init = s["baseline_util_pct"] + init_daily_pct
    if total_init > 100 or s["baseline_util_pct"] + ongoing_daily_pct > 100:
        verdict = "throttles"
    elif not fits_cu:
        verdict = "tight"
    else:
        verdict = "fits"
    price = s["price_per_cu_hour"]
    payg = cu * price * HOURS_PER_MONTH
    run_hours_day = max(1.0, run_sec * s["runs_per_day"] / 3600 + 0.5) if s["runs_per_day"] else 1.0
    return {"sku": sku, "cu": cu, "models": models,
            "initial_sec": init_sec, "initial_cu_s": init_cu, "run_sec": run_sec, "run_cu_s": run_cu,
            "daily_capacity_cu_s": daily_cap, "initial_daily_pct": round(init_daily_pct, 2),
            "ongoing_daily_pct": round(ongoing_daily_pct, 2), "fits_cu": fits_cu, "fits_time": fits_time,
            "verdict": verdict, "spark_vcores": spark_v,
            "payg_month": round(payg, 2), "reserved_month": round(payg * (1 - s["reserved_discount_pct"] / 100), 2),
            "paused_month": round(cu * price * min(24, run_hours_day) * 30, 2), "run_hours_day": round(run_hours_day, 2)}


def _fmt_dur(sec: float) -> str:
    if sec < 90:
        return f"{sec:.0f} s"
    if sec < 5400:
        return f"{sec / 60:.0f} min"
    if sec < 172_800:
        return f"{sec / 3600:.1f} h"
    return f"{sec / 86400:.1f} days"


def _money(v: float) -> str:
    return f"${v:,.2f}" if v < 1000 else f"${v:,.0f}"


# ── Main entry point ───────────────────────────────────────────────────
def estimate(tables: list, settings: Optional[dict] = None, calibration: Optional[dict] = None,
             known_sku: Optional[str] = None) -> dict:
    s = _settings(settings)
    tbls = _tables(tables)
    cal = calibration or {}
    if s["app_rows_per_sec"]:
        rps, rps_src = float(s["app_rows_per_sec"]), "entered by you"
    elif cal.get("rows_per_sec"):
        rps, rps_src = float(cal["rows_per_sec"]), f"measured from {cal['samples']} past table load(s)"
    else:
        rps, rps_src = float(s["app_rows_per_sec_default"]), "default (no run history yet)"

    evals = {sku: _evaluate_sku(s, tbls, sku, rps) for sku, _ in SKUS}
    recommended = next((sku for sku, _ in SKUS if evals[sku]["fits_cu"] and evals[sku]["fits_time"]), None)
    if recommended is None:  # time window can't be met by capacity alone (e.g. in-app engine) -> CU fit only
        recommended = next((sku for sku, _ in SKUS if evals[sku]["fits_cu"]), SKUS[-1][0])
    chosen = s["sku"] if s["sku"] != "auto" else (known_sku if known_sku in SKU_CU else recommended)
    ev = evals[chosen]
    price = s["price_per_cu_hour"]
    eff_price = price * (1 - s["reserved_discount_pct"] / 100) if s["pricing"] == "reserved" else price

    models = ev["models"]
    src_gb = sum(m["source_gb"] for m in models)
    delta_gb = sum(m["delta_gb"] for m in models)
    storage_gb = sum(m["storage_gb"] for m in models)
    rows = sum(m["rows"] for m in models)
    init_cu_h = ev["initial_cu_s"] / 3600
    month_cu_h = ev["run_cu_s"] * s["runs_per_day"] * 30 / 3600
    storage_month = storage_gb * s["storage_price_gb_month"]
    capacity_month = ev["reserved_month"] if s["pricing"] == "reserved" else ev["payg_month"]

    src_cost = None
    if s["source_type"] == "snowflake":
        cph = SNOWFLAKE_CREDITS_PER_HOUR[s["snowflake_wh_size"]]
        init_credits = (ev["initial_sec"] + 60) / 3600 * cph
        month_credits = (ev["run_sec"] + 60) / 3600 * cph * s["runs_per_day"] * 30
        src_cost = {"warehouse": s["snowflake_wh_size"], "credits_per_hour": cph,
                    "initial_credits": round(init_credits, 2), "initial_usd": round(init_credits * s["snowflake_credit_price"], 2),
                    "monthly_credits": round(month_credits, 2), "monthly_usd": round(month_credits * s["snowflake_credit_price"], 2)}

    total_tables = sum(m["initial_cu_s"] for m in models) or 1
    table_rows = []
    for m in sorted(models, key=lambda x: -x["initial_cu_s"]):
        share = m["initial_cu_s"] / total_tables
        table_rows.append({k: v for k, v in m.items() if not k.startswith("_")} | {
            "share_pct": round(share * 100, 1),
            "initial_cost_usd": round(m["initial_cu_s"] / 3600 * eff_price, 4),
            "monthly_cost_usd": round(m["run_cu_s"] * s["runs_per_day"] * 30 / 3600 * eff_price
                                      + m["storage_gb"] * s["storage_price_gb_month"], 4),
            "advice": _table_advice(s, m, src_gb)})

    summary = {
        "sku": chosen, "recommended_sku": recommended, "verdict": ev["verdict"],
        "tables": len(models), "rows": rows, "source_gb": round(src_gb, 2), "delta_gb": round(delta_gb, 2),
        "storage_gb": round(storage_gb, 2),
        "storage_parts_gb": {k: round(sum(m["_parts"][k] for m in models), 2) for k in ("live_gb", "versions_gb", "landing_gb")},
        "run_duration_sec": round(ev["run_sec"], 1),
        "initial_duration_sec": round(ev["initial_sec"], 1), "initial_duration": _fmt_dur(ev["initial_sec"]),
        "initial_cu_hours": round(init_cu_h, 3), "initial_cost_usd": round(init_cu_h * eff_price, 2),
        "initial_daily_pct": ev["initial_daily_pct"], "ongoing_daily_pct": ev["ongoing_daily_pct"],
        "baseline_util_pct": s["baseline_util_pct"], "target_util_pct": s["target_util_pct"],
        "run_duration": _fmt_dur(ev["run_sec"]), "monthly_cu_hours": round(month_cu_h, 2),
        "monthly_usage_cost_usd": round(month_cu_h * eff_price, 2),
        "capacity_month_usd": capacity_month, "storage_month_usd": round(storage_month, 2),
        "monthly_total_usd": round(capacity_month + storage_month + (src_cost["monthly_usd"] if src_cost else 0), 2),
        "fits_time": ev["fits_time"], "rows_per_sec": rps, "rows_per_sec_source": rps_src,
        "spark_vcores": ev["spark_vcores"], "source_cost": src_cost, "pricing": s["pricing"],
        "effective_price_per_cu_hour": round(eff_price, 4),
    }
    sku_table = [{k: e[k] for k in ("sku", "cu", "initial_daily_pct", "ongoing_daily_pct", "verdict", "fits_time",
                                     "payg_month", "reserved_month", "paused_month")}
                 | {"initial_duration": _fmt_dur(e["initial_sec"]), "recommended": e["sku"] == recommended,
                    "selected": e["sku"] == chosen}
                 for e in evals.values()]
    return {"summary": summary, "skus": sku_table, "tables": table_rows,
            "recommendations": _recommend(s, ev, evals, recommended, chosen, summary, table_rows, cal),
            "confidence": _confidence(s, tbls, cal, known_sku),
            "calculation": _trace(s, ev, summary, rps, rps_src, eff_price),
            "settings": s}


# ── Explanations ───────────────────────────────────────────────────────
def _table_advice(s: dict, m: dict, total_gb: float) -> str:
    tips = []
    if m["source_gb"] >= 50 and s["engine"] == "app":
        tips.append("Large table: use Fabric Spark or split by date range")
    if m["load_type"] == "full" and m["source_gb"] >= 5 and s["runs_per_day"]:
        tips.append("Switch to incremental (watermark) to avoid reloading it every run")
    if total_gb and m["source_gb"] / total_gb >= 0.4 and len(tips) < 2:
        tips.append("Dominates the volume: migrate it first and on its own")
    return "; ".join(tips) or "OK"


def _recommend(s, ev, evals, recommended, chosen, sm, table_rows, cal) -> list[dict]:
    out = []
    add = lambda sev, title, desc, rec, saving=None: out.append(  # noqa: E731
        {"severity": sev, "title": title, "description": desc, "recommendation": rec, "saving_usd_month": saving})
    cap = ev["daily_capacity_cu_s"]
    if ev["verdict"] == "throttles":
        add("critical", f"{chosen} would throttle during the initial load",
            f"The load needs {sm['initial_daily_pct']:.0f}% of a day's capacity on top of the {s['baseline_util_pct']:.0f}% "
            "already in use. Past 100%, Fabric delays and then rejects background jobs.",
            f"Use {recommended}, or spread the initial load over more days "
            f"(≈{math.ceil(ev['initial_cu_s'] / ((s['target_util_pct'] - s['baseline_util_pct']) / 100 * cap))} days on {chosen}).")
    elif ev["verdict"] == "tight":
        add("warning", f"{chosen} works but leaves little headroom",
            f"Peak day reaches {s['baseline_util_pct'] + sm['initial_daily_pct']:.0f}% of capacity "
            f"(target ≤ {s['target_util_pct']:.0f}%). Interactive reports may slow down while loads run.",
            f"Load outside business hours, spread the initial load over more days, or use {recommended}.")
    else:
        add("info", f"{chosen} can absorb this migration",
            f"Peak day uses {sm['initial_daily_pct']:.1f}% of capacity for the load "
            f"(+{s['baseline_util_pct']:.0f}% baseline), and each scheduled run {sm['ongoing_daily_pct'] / max(s['runs_per_day'], 1):.2f}%.",
            "No capacity change needed for this scope.")
    if chosen != recommended and SKU_CU[recommended] < SKU_CU[chosen]:
        saving = round(evals[chosen]["payg_month"] - evals[recommended]["payg_month"], 2)
        add("info", f"{recommended} is enough for this workload",
            f"The migration fits within target utilisation on {recommended}; {chosen} costs {_money(saving)}/month more (pay-as-you-go).",
            f"If nothing else needs {chosen}'s size, scale down to {recommended} after the initial load.", saving)
    if not sm["fits_time"]:
        need = math.ceil(sm["initial_duration_sec"] / (s["load_window_hours"] * 3600))
        add("warning", f"Initial load takes {sm['initial_duration']}, longer than your window",
            f"You allowed {s['window_days']} day(s) × {s['load_window_hours']} h. "
            + ("The in-app engine is limited by the App Service and the source, not by the capacity."
               if s["engine"] == "app" else "Throughput is limited by the engine size."),
            f"Allow about {need} load window(s)" + (", or use Fabric Spark for the large tables." if s["engine"] == "app" else ", or raise the pool / ITO size."))
    if s["runs_per_day"] and ev["run_sec"] * s["runs_per_day"] > s["load_window_hours"] * 3600:
        overlap = ev["run_sec"] * s["runs_per_day"] > SECONDS_PER_DAY
        add("critical" if overlap else "warning",
            f"Each scheduled run takes {_fmt_dur(ev['run_sec'])}",
            f"{s['runs_per_day']} run(s) a day need {_fmt_dur(ev['run_sec'] * s['runs_per_day'])}, "
            + ("more than 24 hours, so runs would overlap." if overlap else f"longer than your {s['load_window_hours']} h load window."),
            "Make the big tables incremental, run less often, or move large tables to Fabric Spark.")
    if s["pricing"] == "payg" and ev["run_hours_day"] < 12:
        saving = round(ev["payg_month"] - ev["paused_month"], 2)
        if saving > 0:
            add("info", "Pause the capacity between loads",
                f"Scheduled runs need about {ev['run_hours_day']:.1f} h a day. Pausing outside that window "
                f"costs ~{_money(ev['paused_month'])}/month instead of {_money(ev['payg_month'])}.",
                "Only if no reports or users need the capacity around the clock. Pausing settles any smoothed usage immediately.", saving)
    if s["pricing"] == "payg":
        saving = round(ev["payg_month"] - ev["reserved_month"], 2)
        add("info", "Reserve the capacity if it runs 24×7",
            f"A 1-year reservation is ~{s['reserved_discount_pct']:.0f}% cheaper: {_money(ev['reserved_month'])}/month instead of {_money(ev['payg_month'])}.",
            "Worth it once the capacity is on for more than ~60% of the hours in a month.", saving)
    silver_runs = s["build_silver"] and s["runs_per_day"] and any(t["load_type"] == "incremental" for t in table_rows)
    if silver_runs:
        add("info", "Silver is rebuilt in full on every run",
            "Even for incremental tables, the current Silver step rewrites the whole table, so ongoing cost grows with table size, not with the change.",
            "For large incremental tables, consider merging only the changed rows into Silver.")
    full_big = [t for t in table_rows if t["load_type"] == "full" and t["source_gb"] >= 5]
    if full_big and s["runs_per_day"]:
        add("warning", f"{len(full_big)} large table(s) are reloaded in full each run",
            "Full reloads re-read the source, re-write Bronze and add a new Delta version every time: "
            + ", ".join(t["name"] for t in full_big[:5]) + ("…" if len(full_big) > 5 else ""),
            "Set an incremental column (watermark) for them in Job Configuration.")
    if s["engine"] == "app":
        landing_gb = sum(t["delta_gb"] * t["change_fraction"] for t in table_rows) * s["runs_per_day"] * s["landing_retention_days"]
        if landing_gb >= 1:
            add("info", f"Raw landing files hold ~{landing_gb:,.0f} GB",
                f"Each run keeps an immutable Parquet copy under Files/bronze/ for {s['landing_retention_days']} days "
                f"(≈{_money(landing_gb * s['storage_price_gb_month'])}/month).",
                "Lower the landing retention if you don't need to replay old runs.")
    top = table_rows[:3]
    if len(table_rows) > 3:
        top_share = sum(t["share_pct"] for t in top)
        if top_share >= 60:
            add("info", f"3 tables drive {top_share:.0f}% of the load",
                ", ".join(t["name"] for t in top) + " dominate the cost.",
                "Migrate and tune these first; the rest can be batched together.")
    if not cal.get("rows_per_sec") and s["engine"] == "app" and not s["app_rows_per_sec"]:
        add("info", "Durations use a default throughput",
            f"No past runs to learn from, so {s['app_rows_per_sec_default']:,} rows/s is assumed.",
            "Run Data Movement on a few tables; the estimate then calibrates to your real speed automatically.")
    return out


def _confidence(s, tbls, cal, known_sku) -> dict:
    score, why = 0, []
    sized = sum(1 for t in tbls if t["size_source"] in ("source (live)", "assessment", "last run"))
    if sized == len(tbls):
        score += 2; why.append("Table sizes come from the source catalog, Assessment or past runs.")  # noqa: E702
    elif sized:
        score += 1; why.append(f"{sized} of {len(tbls)} table sizes come from the source catalog, Assessment or past runs; the rest were entered.")  # noqa: E702
    else:
        why.append("Table sizes were entered by hand.")
    if s["engine"] != "app" or cal.get("rows_per_sec") or s["app_rows_per_sec"]:
        score += 1; why.append("Throughput is calibrated." if cal.get("rows_per_sec") else "Engine throughput uses the stated rates.")  # noqa: E702
    else:
        why.append("Throughput uses a default (no run history).")
    if known_sku:
        score += 1; why.append(f"Your capacity SKU ({known_sku}) was read from Fabric.")  # noqa: E702
    else:
        why.append("Capacity SKU and baseline utilisation are assumptions (no capacity-admin access).")
    level = "high" if score >= 4 else "medium" if score >= 2 else "low"
    return {"level": level, "score": score, "reasons": why}


def _trace(s, ev, sm, rps, rps_src, eff_price) -> list[dict]:
    cu = ev["cu"]
    steps = [
        {"label": "Source volume", "formula": "Σ size, or rows × avg row bytes",
         "value": f"{sm['source_gb']:,.2f} GB · {sm['rows']:,.0f} rows ({sm['tables']} tables)"},
        {"label": "Delta / Parquet size", "formula": f"source GB ÷ compression {s['compression_ratio']:g}",
         "value": f"{sm['delta_gb']:,.2f} GB per layer"},
    ]
    if s["engine"] == "app":
        steps.append({"label": "Load time (in-app engine)", "formula": f"rows ÷ {rps:,.0f} rows/s ({rps_src})",
                      "value": sm["initial_duration"]})
    elif s["engine"] == "spark":
        steps.append({"label": "Load time (Fabric Spark)",
                      "formula": f"MB ÷ ({ev['spark_vcores']} vCores × {s['spark_mbps_per_vcore']:g} MB/s) + {s['spark_session_startup_sec']} s start-up; "
                                 f"vCores capped at {cu} CU × 2 × 3 burst",
                      "value": sm["initial_duration"]})
    else:
        steps.append({"label": "Load time (pipeline Copy)",
                      "formula": f"MB ÷ ({s['pipeline_ito']} ITO × {s['pipeline_mbps_per_ito']:g} MB/s) + {s['pipeline_overhead_sec']} s per table",
                      "value": sm["initial_duration"]})
    parts = {k: sum(m["_parts"][k] for m in ev["models"]) for k in ("engine_cu", "io_cu", "wh_cu", "written_gb", "read_gb")}
    steps += [
        {"label": "Engine compute", "formula": {"app": "runs on App Service — no capacity CU",
                                                 "spark": "seconds × vCores ÷ 2 (1 CU = 2 vCores)",
                                                 "pipeline": f"seconds × ITO × {s['pipeline_cu_per_ito']:g} CU"}[s["engine"]],
         "value": f"{parts['engine_cu']:,.0f} CU-s"},
        {"label": "OneLake I/O", "formula": f"{parts['written_gb']:,.2f} GB written × {s['onelake_write_cu_per_gb']:g} + "
                                            f"{parts['read_gb']:,.2f} GB read × {s['onelake_read_cu_per_gb']:g} CU-s/GB",
         "value": f"{parts['io_cu']:,.0f} CU-s"},
    ]
    if s["build_gold"]:
        steps.append({"label": "Gold build (Warehouse)", "formula": f"Delta GB × {s['warehouse_cu_per_gb']:g} CU-s/GB",
                      "value": f"{parts['wh_cu']:,.0f} CU-s"})
    steps += [
        {"label": "Initial load consumption", "formula": "engine + OneLake + Warehouse",
         "value": f"{ev['initial_cu_s']:,.0f} CU-s = {sm['initial_cu_hours']:,.3f} CU-hours"},
        {"label": f"Daily capacity of {ev['sku']}", "formula": f"{cu} CU × 86,400 s",
         "value": f"{ev['daily_capacity_cu_s']:,.0f} CU-s / day"},
        {"label": "Peak-day utilisation", "formula": f"initial CU-s ÷ {s['window_days']} day(s) ÷ daily capacity (+{s['baseline_util_pct']:g}% baseline)",
         "value": f"{sm['initial_daily_pct']:.2f}% + {s['baseline_util_pct']:g}% = {sm['initial_daily_pct'] + s['baseline_util_pct']:.1f}% (target ≤ {s['target_util_pct']:g}%)"},
        {"label": "Initial load cost share", "formula": f"CU-hours × ${eff_price:.4f} per CU-hour ({s['pricing']})",
         "value": _money(sm["initial_cost_usd"])},
        {"label": "Ongoing runs", "formula": f"{s['runs_per_day']} run(s)/day × 30; incremental tables move {s['daily_change_pct']:g}%/day; Silver rebuilt each run",
         "value": f"{sm['monthly_cu_hours']:,.2f} CU-hours/month ({_money(sm['monthly_usage_cost_usd'])})"},
        {"label": "OneLake storage", "formula": f"layers + {s['retention_days']} days of Delta versions + {s['landing_retention_days']} days of landing files, × ${s['storage_price_gb_month']}/GB-month",
         "value": f"{sm['storage_gb']:,.1f} GB = {_money(sm['storage_month_usd'])}/month"},
        {"label": f"Capacity {ev['sku']}", "formula": f"{cu} CU × ${s['price_per_cu_hour']} × {HOURS_PER_MONTH} h"
                                                     + (f" × (1 − {s['reserved_discount_pct']:g}%)" if s["pricing"] == "reserved" else ""),
         "value": f"{_money(sm['capacity_month_usd'])}/month"},
    ]
    if sm["source_cost"]:
        sc = sm["source_cost"]
        steps.append({"label": "Snowflake source compute",
                      "formula": f"(load time + 60 s auto-suspend) × {sc['credits_per_hour']} credits/h ({sc['warehouse']}) × ${s['snowflake_credit_price']}/credit",
                      "value": f"initial {_money(sc['initial_usd'])} · monthly {_money(sc['monthly_usd'])}"})
    steps.append({"label": "Monthly run-rate", "formula": "capacity + storage" + (" + Snowflake source" if sm["source_cost"] else ""),
                  "value": f"{_money(sm['monthly_total_usd'])}/month"})
    return steps
