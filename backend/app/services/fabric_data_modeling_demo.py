"""Demo star schema + local sandbox for the Fabric Data Modeling cart.

The demo shows every Data Modeling feature end to end without touching the
customer's Fabric Warehouse:

* sample Silver tables (``SILVER_DEMO.*``) with a handful of rows each,
* Gold models of every kind (3 dimensions, 1 fact, 1 aggregate, 1 view) in
  the ``GOLD_DEMO`` schema, with derived columns, joins, filters, GROUP BY,
  aggregations and foreign keys,
* data-quality test cases of all five rule types - one of them fails on
  purpose (an order from an unknown customer) to show failure detection.

"Deploy" and "Run test" for demo models execute the *same generated T-SQL*
against a small SQLite database in the app's store folder. The T-SQL is kept
to the subset SQLite understands (CASE, CONCAT, YEAR/MONTH/DAY, ROUND, CAST,
NOT EXISTS ...); two-part names are rewritten from ``[SCHEMA].[TABLE]`` to
``[SCHEMA__TABLE]`` because SQLite has no schemas.
"""

from __future__ import annotations

import os
import re
import sqlite3
import threading
from datetime import date
from pathlib import Path

DEMO_TAG = "demo"
DEMO_SILVER = "SILVER_DEMO"
DEMO_GOLD = "GOLD_DEMO"
DEMO_AI_GOLD = "GOLD_AI_DEMO"  # Gold schema for AI designs built from the demo Silver tables
DEMO_SCHEMAS = (DEMO_SILVER, DEMO_GOLD, DEMO_AI_GOLD)

_DB_LOCK = threading.Lock()


def _store_dir() -> Path:
    return Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))


def sandbox_path() -> Path:
    return _store_dir() / "fabric_data_modeling_demo.sqlite"


# ── Sample Silver data ────────────────────────────────────────────

SILVER_TABLES: dict[str, dict] = {
    "customers": {
        "columns": [("customer_id", "INT"), ("first_name", "VARCHAR(50)"), ("last_name", "VARCHAR(50)"),
                    ("email", "VARCHAR(120)"), ("city", "VARCHAR(60)"), ("country", "VARCHAR(60)"),
                    ("signup_date", "DATE"), ("is_active", "BIT"), ("country_code", "VARCHAR(2)")],
        "rows": [
            (1, "Aarav", "Sharma", "aarav.sharma@example.com", "Mumbai", "India", "2024-03-14", 1, "IN"),
            (2, "Emma", "Johnson", "emma.j@example.com", "Seattle", "United States", "2024-07-02", 1, "US"),
            (3, "Liam", "Brown", "liam.brown@example.com", "London", "United Kingdom", "2025-01-20", 1, "GB"),
            (4, "Priya", "Patel", "priya.p@example.com", "Bengaluru", "India", "2025-02-11", 1, "IN"),
            (5, "Noah", "Garcia", "noah.g@example.com", "Madrid", "Spain", "2023-11-30", 0, "ES"),
            (6, "Sofia", "Rossi", "sofia.rossi@example.com", "Milan", "Italy", "2025-05-08", 1, "IT"),
            (7, "Lucas", "Martin", "lucas.m@example.com", "Paris", "France", "2024-09-17", 1, "FR"),
            (8, "Mia", "Chen", "mia.chen@example.com", "Singapore", "Singapore", "2025-06-25", 1, "SG"),
        ],
    },
    "products": {
        "columns": [("product_id", "INT"), ("product_name", "VARCHAR(80)"), ("category", "VARCHAR(40)"),
                    ("unit_cost", "DECIMAL(10,2)"), ("list_price", "DECIMAL(10,2)"), ("category_id", "INT")],
        "rows": [
            (101, "Surface Laptop 7", "Laptops", 820.00, 1199.00, 10),
            (102, "ThinkPad X1 Carbon", "Laptops", 1010.00, 1549.00, 10),
            (103, "Dell UltraSharp 27", "Monitors", 290.00, 459.00, 20),
            (104, "Logitech MX Keys", "Accessories", 52.00, 109.00, 30),
            (105, "Jabra Evolve2 65", "Audio", 110.00, 229.00, 40),
            (106, "Azure Support Plan (1 yr)", "Services", 400.00, 900.00, 50),
        ],
    },
    # Lookup tables: products -> categories and customers -> countries form
    # dimension hierarchies (flattened in a star design, kept in a snowflake).
    "categories": {
        "columns": [("category_id", "INT"), ("category_name", "VARCHAR(40)"), ("department", "VARCHAR(40)")],
        "rows": [
            (10, "Laptops", "Devices"), (20, "Monitors", "Devices"), (30, "Accessories", "Peripherals"),
            (40, "Audio", "Peripherals"), (50, "Services", "Services"),
        ],
    },
    "countries": {
        "columns": [("country_code", "VARCHAR(2)"), ("country_name", "VARCHAR(60)"), ("region", "VARCHAR(20)")],
        "rows": [
            ("IN", "India", "APAC"), ("US", "United States", "AMER"), ("GB", "United Kingdom", "EMEA"),
            ("ES", "Spain", "EMEA"), ("IT", "Italy", "EMEA"), ("FR", "France", "EMEA"), ("SG", "Singapore", "APAC"),
        ],
    },
    "orders": {
        "columns": [("order_id", "INT"), ("customer_id", "INT"), ("order_date", "DATE"),
                    ("status", "VARCHAR(20)"), ("channel", "VARCHAR(20)")],
        "rows": [
            (5001, 1, "2026-01-05", "COMPLETED", "Online"),
            (5002, 2, "2026-01-12", "COMPLETED", "Partner"),
            (5003, 3, "2026-01-28", "COMPLETED", "Online"),
            (5004, 4, "2026-02-03", "COMPLETED", "Direct"),
            (5005, 1, "2026-02-14", "COMPLETED", "Online"),
            (5006, 6, "2026-02-21", "CANCELLED", "Online"),   # filtered out of FACT_SALES
            (5007, 7, "2026-03-02", "COMPLETED", "Partner"),
            (5008, 8, "2026-03-09", "COMPLETED", "Direct"),
            (5009, 2, "2026-03-15", "COMPLETED", "Online"),
            (5010, 999, "2026-03-22", "COMPLETED", "Online"),  # unknown customer -> RI test fails on purpose
            (5011, 5, "2026-03-28", "COMPLETED", "Partner"),
            (5012, 4, "2026-03-30", "COMPLETED", "Online"),
        ],
    },
    "order_items": {
        "columns": [("order_item_id", "INT"), ("order_id", "INT"), ("product_id", "INT"),
                    ("quantity", "INT"), ("unit_price", "DECIMAL(10,2)"), ("discount_pct", "DECIMAL(5,2)")],
        "rows": [
            (1, 5001, 101, 1, 1199.00, 5.0), (2, 5001, 104, 2, 109.00, 0.0),
            (3, 5002, 102, 3, 1549.00, 10.0), (4, 5002, 106, 1, 900.00, 0.0),
            (5, 5003, 103, 2, 459.00, 0.0), (6, 5004, 105, 4, 229.00, 15.0),
            (7, 5004, 104, 4, 109.00, 15.0), (8, 5005, 103, 1, 459.00, 0.0),
            (9, 5006, 101, 1, 1199.00, 0.0), (10, 5007, 102, 2, 1549.00, 8.0),
            (11, 5007, 105, 2, 229.00, 8.0), (12, 5008, 106, 2, 900.00, 12.5),
            (13, 5009, 104, 1, 109.00, 0.0), (14, 5010, 101, 1, 1199.00, 0.0),
            (15, 5011, 103, 3, 459.00, 5.0), (16, 5012, 101, 1, 1199.00, 0.0),
            (17, 5012, 105, 1, 229.00, 0.0),
        ],
    },
}


def silver_catalog() -> list[dict]:
    """Demo Silver tables in the same shape the catalog endpoints return."""
    return [{"table_name": f"{DEMO_SILVER}.{name}", "columns": [
        {"column_name": c, "data_type": t, "ordinal": i + 1} for i, (c, t) in enumerate(spec["columns"])],
        "row_count": len(spec["rows"])} for name, spec in SILVER_TABLES.items()]


# ── Demo Gold models ─────────────────────────────────────────────

def _c(name, data_type, *, pk=False, nullable=True, expr=None, agg=None, fk=None, precision=None,
       scale=None, desc=""):
    return {"name": name, "data_type": data_type, "precision": precision, "scale": scale,
            "nullable": nullable and not pk, "is_primary_key": pk, "is_foreign_key": bool(fk),
            "fk_references": fk, "source_expression": expr, "aggregation": agg, "description": desc}


S, G = DEMO_SILVER, DEMO_GOLD
_DATE_KEY = (f"YEAR({S}.orders.[order_date]) * 10000 + MONTH({S}.orders.[order_date]) * 100 "
             f"+ DAY({S}.orders.[order_date])")

DEMO_MODELS: list[dict] = [
    {
        "name": "DIM_CUSTOMER", "model_type": "dimension",
        "description": "One row per customer, with a derived full name and loyalty segment.",
        "source_tables": [f"{S}.customers"],
        "columns": [
            _c("CUSTOMER_KEY", "INTEGER", pk=True, expr=f"{S}.customers.[customer_id]", desc="Surrogate key"),
            _c("FULL_NAME", "VARCHAR", precision=120,
               expr=f"CONCAT({S}.customers.[first_name], ' ', {S}.customers.[last_name])", desc="Derived"),
            _c("EMAIL", "VARCHAR", precision=120, expr=f"{S}.customers.[email]"),
            _c("CITY", "VARCHAR", precision=60, expr=f"{S}.customers.[city]"),
            _c("COUNTRY", "VARCHAR", precision=60, expr=f"{S}.customers.[country]"),
            _c("CUSTOMER_SEGMENT", "VARCHAR", precision=20,
               expr=f"CASE WHEN {S}.customers.[signup_date] < '2025-01-01' THEN 'Loyal' ELSE 'New' END",
               desc="Business rule: signed up before 2025 = Loyal"),
            _c("IS_ACTIVE", "BOOLEAN", expr=f"{S}.customers.[is_active]"),
        ],
    },
    {
        "name": "DIM_PRODUCT", "model_type": "dimension",
        "description": "Product catalogue with a calculated margin percentage.",
        "source_tables": [f"{S}.products"],
        "columns": [
            _c("PRODUCT_KEY", "INTEGER", pk=True, expr=f"{S}.products.[product_id]"),
            _c("PRODUCT_NAME", "VARCHAR", precision=80, expr=f"{S}.products.[product_name]"),
            _c("CATEGORY", "VARCHAR", precision=40, expr=f"{S}.products.[category]"),
            _c("UNIT_COST", "DECIMAL", precision=10, scale=2, expr=f"{S}.products.[unit_cost]"),
            _c("LIST_PRICE", "DECIMAL", precision=10, scale=2, expr=f"{S}.products.[list_price]"),
            _c("MARGIN_PCT", "DECIMAL", precision=5, scale=2,
               expr=f"ROUND(({S}.products.[list_price] - {S}.products.[unit_cost]) * 100.0 / {S}.products.[list_price], 2)",
               desc="Derived"),
        ],
    },
    {
        "name": "DIM_DATE", "model_type": "dimension",
        "description": "Calendar dimension built from the distinct order dates (GROUP BY).",
        "source_tables": [f"{S}.orders"],
        "columns": [
            _c("DATE_KEY", "INTEGER", pk=True, expr=_DATE_KEY, desc="yyyymmdd"),
            _c("FULL_DATE", "DATE", expr=f"{S}.orders.[order_date]"),
            _c("YEAR", "INTEGER", expr=f"YEAR({S}.orders.[order_date])"),
            _c("QUARTER", "INTEGER", expr=f"(MONTH({S}.orders.[order_date]) + 2) / 3"),
            _c("MONTH", "INTEGER", expr=f"MONTH({S}.orders.[order_date])"),
        ],
        "group_by_columns": ["DATE_KEY", "FULL_DATE", "YEAR", "QUARTER", "MONTH"],
    },
    {
        "name": "FACT_SALES", "model_type": "fact",
        "description": "One row per order line (cancelled orders excluded), with foreign keys to every dimension.",
        "source_tables": [f"{S}.order_items"],
        "relationships": [{"name": "line to order", "from_table": f"{S}.order_items", "from_column": "order_id",
                           "to_table": f"{S}.orders", "to_column": "order_id", "join_type": "INNER",
                           "cardinality": "many-to-one"}],
        "columns": [
            _c("SALES_KEY", "INTEGER", pk=True, expr=f"{S}.order_items.[order_item_id]"),
            _c("ORDER_ID", "INTEGER", nullable=False, expr=f"{S}.order_items.[order_id]"),
            _c("CUSTOMER_KEY", "INTEGER", expr=f"{S}.orders.[customer_id]", fk=f"{G}.DIM_CUSTOMER.CUSTOMER_KEY"),
            _c("PRODUCT_KEY", "INTEGER", expr=f"{S}.order_items.[product_id]", fk=f"{G}.DIM_PRODUCT.PRODUCT_KEY"),
            _c("DATE_KEY", "INTEGER", expr=_DATE_KEY, fk=f"{G}.DIM_DATE.DATE_KEY"),
            _c("CHANNEL", "VARCHAR", precision=20, expr=f"{S}.orders.[channel]"),
            _c("QUANTITY", "INTEGER", expr=f"{S}.order_items.[quantity]"),
            _c("UNIT_PRICE", "DECIMAL", precision=10, scale=2, expr=f"{S}.order_items.[unit_price]"),
            _c("GROSS_AMOUNT", "DECIMAL", precision=12, scale=2,
               expr=f"{S}.order_items.[quantity] * {S}.order_items.[unit_price]", desc="Derived"),
            _c("NET_AMOUNT", "DECIMAL", precision=12, scale=2,
               expr=(f"ROUND({S}.order_items.[quantity] * {S}.order_items.[unit_price] "
                     f"* (1 - {S}.order_items.[discount_pct] / 100.0), 2)"), desc="After discount"),
        ],
        "filter_conditions": [f"{S}.orders.[status] <> 'CANCELLED'"],
    },
    {
        "name": "AGG_MONTHLY_SALES", "model_type": "aggregate",
        "description": "Monthly revenue by product category (SUM, AVG, COUNT DISTINCT).",
        "source_tables": [f"{G}.FACT_SALES"],
        "relationships": [{"name": "sale to product", "from_table": f"{G}.FACT_SALES", "from_column": "PRODUCT_KEY",
                           "to_table": f"{G}.DIM_PRODUCT", "to_column": "PRODUCT_KEY", "join_type": "LEFT",
                           "cardinality": "many-to-one"}],
        "columns": [
            _c("YEAR_MONTH", "INTEGER", expr=f"{G}.FACT_SALES.[DATE_KEY] / 100", desc="yyyymm"),
            _c("CATEGORY", "VARCHAR", precision=40, expr=f"{G}.DIM_PRODUCT.[CATEGORY]"),
            _c("ORDER_COUNT", "INTEGER", expr=f"{G}.FACT_SALES.[ORDER_ID]", agg="COUNT_DISTINCT"),
            _c("UNITS_SOLD", "INTEGER", expr=f"{G}.FACT_SALES.[QUANTITY]", agg="SUM"),
            _c("NET_REVENUE", "DECIMAL", precision=14, scale=2, expr=f"{G}.FACT_SALES.[NET_AMOUNT]", agg="SUM"),
            _c("AVG_LINE_VALUE", "DECIMAL", precision=12, scale=2, expr=f"{G}.FACT_SALES.[NET_AMOUNT]", agg="AVG"),
        ],
        "group_by_columns": ["YEAR_MONTH", "CATEGORY"],
    },
    {
        "name": "VW_CUSTOMER_REVENUE", "model_type": "view",
        "description": "Lifetime revenue per customer - a T-SQL view over the fact and customer dimension.",
        "source_tables": [f"{G}.FACT_SALES"],
        "relationships": [{"name": "sale to customer", "from_table": f"{G}.FACT_SALES", "from_column": "CUSTOMER_KEY",
                           "to_table": f"{G}.DIM_CUSTOMER", "to_column": "CUSTOMER_KEY", "join_type": "INNER",
                           "cardinality": "many-to-one"}],
        "columns": [
            _c("CUSTOMER_KEY", "INTEGER", expr=f"{G}.DIM_CUSTOMER.[CUSTOMER_KEY]"),
            _c("FULL_NAME", "VARCHAR", precision=120, expr=f"{G}.DIM_CUSTOMER.[FULL_NAME]"),
            _c("COUNTRY", "VARCHAR", precision=60, expr=f"{G}.DIM_CUSTOMER.[COUNTRY]"),
            _c("ORDERS", "INTEGER", expr=f"{G}.FACT_SALES.[ORDER_ID]", agg="COUNT_DISTINCT"),
            _c("LIFETIME_REVENUE", "DECIMAL", precision=14, scale=2, expr=f"{G}.FACT_SALES.[NET_AMOUNT]", agg="SUM"),
        ],
        "group_by_columns": ["CUSTOMER_KEY", "FULL_NAME", "COUNTRY"],
    },
]

# (model name, test definition). One test fails on purpose.
DEMO_TESTS: list[tuple[str, dict]] = [
    ("DIM_CUSTOMER", {"name": "DIM_CUSTOMER has at least 5 customers", "rule_type": "row_count", "expected_value": "5"}),
    ("DIM_CUSTOMER", {"name": "Customer key is unique", "rule_type": "unique", "column_name": "CUSTOMER_KEY"}),
    ("DIM_PRODUCT", {"name": "Every product has a category", "rule_type": "not_null", "column_name": "CATEGORY"}),
    ("DIM_DATE", {"name": "One row per calendar day", "rule_type": "unique", "column_name": "DATE_KEY"}),
    ("FACT_SALES", {"name": "Fact has order lines", "rule_type": "row_count", "expected_value": "10"}),
    ("FACT_SALES", {"name": "Every sale has a product", "rule_type": "referential_integrity",
                    "column_name": "PRODUCT_KEY", "ref_table": f"{G}.DIM_PRODUCT", "ref_column": "PRODUCT_KEY"}),
    ("FACT_SALES", {"name": "Every sale has a date", "rule_type": "referential_integrity",
                    "column_name": "DATE_KEY", "ref_table": f"{G}.DIM_DATE", "ref_column": "DATE_KEY"}),
    ("FACT_SALES", {"name": "Every sale has a known customer (fails on purpose: order 5010)",
                    "rule_type": "referential_integrity", "column_name": "CUSTOMER_KEY",
                    "ref_table": f"{G}.DIM_CUSTOMER", "ref_column": "CUSTOMER_KEY"}),
    ("FACT_SALES", {"name": "No negative net amounts", "rule_type": "custom_sql",
                    "sql_expression": f"SELECT COUNT(*) FROM [{G}].[FACT_SALES] WHERE [NET_AMOUNT] < 0"}),
    ("AGG_MONTHLY_SALES", {"name": "Monthly revenue reconciles with the fact", "rule_type": "custom_sql",
                           "sql_expression": (
                               f"SELECT CASE WHEN ABS((SELECT SUM([NET_REVENUE]) FROM [{G}].[AGG_MONTHLY_SALES]) "
                               f"- (SELECT SUM([NET_AMOUNT]) FROM [{G}].[FACT_SALES])) < 0.01 THEN 0 ELSE 1 END")}),
]


# ── Sandbox execution ────────────────────────────────────────────

_TWO_PART_BRACKET = re.compile(r"\[(%s)\]\.\[(\w+)\]" % "|".join(DEMO_SCHEMAS), re.IGNORECASE)
_TWO_PART_PLAIN = re.compile(r"\b(%s)\.(\w+)\b" % "|".join(DEMO_SCHEMAS), re.IGNORECASE)


def to_sandbox_sql(sql: str) -> str:
    """Rewrite T-SQL two-part names to the flat SQLite table names."""
    sql = _TWO_PART_BRACKET.sub(lambda m: f"[{m.group(1).upper()}__{m.group(2)}]", sql)
    return _TWO_PART_PLAIN.sub(lambda m: f"{m.group(1).upper()}__{m.group(2)}", sql)


def _date_part(part: str):
    def fn(v):
        if v is None:
            return None
        d = date.fromisoformat(str(v)[:10])
        return getattr(d, part)
    return fn


def _concat(*args):
    return "".join("" if a is None else str(a) for a in args)


def connect() -> sqlite3.Connection:
    path = sandbox_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    cx = sqlite3.connect(str(path), timeout=10)
    cx.create_function("YEAR", 1, _date_part("year"), deterministic=True)
    cx.create_function("MONTH", 1, _date_part("month"), deterministic=True)
    cx.create_function("DAY", 1, _date_part("day"), deterministic=True)
    cx.create_function("CONCAT", -1, _concat, deterministic=True)
    return cx


def reset_sandbox() -> None:
    """Recreate the sandbox with fresh sample Silver data (drops any Gold objects)."""
    with _DB_LOCK:
        p = sandbox_path()
        if p.exists():
            p.unlink()
        cx = connect()
        try:
            for name, spec in SILVER_TABLES.items():
                cols = ", ".join(f"[{c}] {t}" for c, t in spec["columns"])
                cx.execute(f"CREATE TABLE [{DEMO_SILVER}__{name}] ({cols})")
                marks = ", ".join("?" for _ in spec["columns"])
                cx.executemany(f"INSERT INTO [{DEMO_SILVER}__{name}] VALUES ({marks})", spec["rows"])
            cx.commit()
        finally:
            cx.close()


def _sandbox_current() -> bool:
    """True when the sandbox has every sample Silver table with its current columns."""
    with _DB_LOCK:
        cx = connect()
        try:
            for name, spec in SILVER_TABLES.items():
                cols = [r[1] for r in cx.execute(f"PRAGMA table_info([{DEMO_SILVER}__{name}])")]
                if cols != [c for c, _ in spec["columns"]]:
                    return False
            return True
        finally:
            cx.close()


def ensure_sandbox() -> None:
    # Rebuild a missing sandbox, or one created by an older version of the sample data.
    if not sandbox_path().exists() or not _sandbox_current():
        reset_sandbox()


def deploy(schema: str, name: str, ddl: str, dml: str | None, is_view: bool) -> int | None:
    """Create (and for tables, load) one Gold object in the sandbox. Returns row count."""
    ensure_sandbox()
    flat = f"{schema.upper()}__{name}"
    with _DB_LOCK:
        cx = connect()
        try:
            cx.execute(f"DROP VIEW IF EXISTS [{flat}]")
            cx.execute(f"DROP TABLE IF EXISTS [{flat}]")
            cx.executescript(to_sandbox_sql(ddl))
            if not is_view and dml and not dml.lstrip().startswith("--"):
                cx.execute(to_sandbox_sql(dml).rstrip().rstrip(";"))
            cx.commit()
            return cx.execute(f"SELECT COUNT(*) FROM [{flat}]").fetchone()[0]
        finally:
            cx.close()


def scalar(sql: str):
    ensure_sandbox()
    with _DB_LOCK:
        cx = connect()
        try:
            row = cx.execute(to_sandbox_sql(sql)).fetchone()
            return row[0] if row else None
        finally:
            cx.close()


def preview(schema: str, name: str, limit: int = 25) -> dict:
    ensure_sandbox()
    flat = f"{schema.upper()}__{name}"
    with _DB_LOCK:
        cx = connect()
        try:
            exists = cx.execute("SELECT 1 FROM sqlite_master WHERE name = ?", (flat,)).fetchone()
            if not exists:
                return {"available": False, "message": "Not deployed to the demo sandbox yet - click Deploy."}
            cur = cx.execute(f"SELECT * FROM [{flat}] LIMIT ?", (int(limit),))
            cols = [d[0] for d in cur.description]
            rows = [list(r) for r in cur.fetchall()]
            total = cx.execute(f"SELECT COUNT(*) FROM [{flat}]").fetchone()[0]
            return {"available": True, "columns": cols, "rows": rows, "total_rows": total, "source": "demo sandbox"}
        finally:
            cx.close()


def silver_preview(table: str, limit: int = 25) -> dict:
    """Preview a sample Silver table, e.g. ``SILVER_DEMO.orders``."""
    short = table.split(".", 1)[-1]
    if short not in SILVER_TABLES:
        return {"available": False, "message": "Unknown demo table."}
    return preview(DEMO_SILVER, short, limit)
