"""Data Modeling Service – browse catalog, build Gold-layer models, generate
DDL/DML, deploy to Snowflake, and produce ER diagram data."""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import List, Optional, Dict

from app.models.data_modeling_model import (
    CatalogResponse,
    CatalogTable,
    ColumnDef,
    CreateModelRequest,
    ERDiagramData,
    GoldTableModel,
    JoinType,
    ModelSummary,
    ModelType,
    PreviewSQL,
    RelationshipDef,
    UpdateModelRequest,
)
from app.services.client_service import ClientService
from app.engine.snowflake_connector import get_snowflake_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()

# In-memory store keyed by model_id
_models: dict[str, GoldTableModel] = {}


def _seed_sample_models():
    """Pre-load sample Gold-layer models for demonstration purposes."""
    now = datetime.now(timezone.utc).isoformat()

    # ─── DIM_CUSTOMER ────────────────────────────────────
    _models["demo_dim_cust"] = GoldTableModel(
        model_id="demo_dim_cust",
        name="DIM_CUSTOMER",
        schema_name="GOLD",
        model_type=ModelType.DIMENSION,
        description="Customer dimension combining contact and account data from SILVER layer. SCD Type 2 tracked.",
        source_tables=["SILVER.CUSTOMERS", "SILVER.CUSTOMER_ADDRESSES", "SILVER.CUSTOMER_SEGMENTS"],
        columns=[
            ColumnDef(name="CUSTOMER_SK", data_type="BIGINT", is_primary_key=True, nullable=False, description="Surrogate key"),
            ColumnDef(name="CUSTOMER_ID", data_type="INTEGER", nullable=False, description="Natural key from source"),
            ColumnDef(name="FULL_NAME", data_type="VARCHAR", precision=200, description="Concatenated first + last name", source_expression="CONCAT(c.FIRST_NAME, ' ', c.LAST_NAME)"),
            ColumnDef(name="EMAIL", data_type="VARCHAR", precision=255, description="Primary email address"),
            ColumnDef(name="PHONE", data_type="VARCHAR", precision=30, description="Contact phone number"),
            ColumnDef(name="ADDRESS_LINE1", data_type="VARCHAR", precision=200, description="Street address"),
            ColumnDef(name="CITY", data_type="VARCHAR", precision=100, description="City"),
            ColumnDef(name="STATE", data_type="VARCHAR", precision=50, description="State or Province"),
            ColumnDef(name="COUNTRY", data_type="VARCHAR", precision=50, description="Country code ISO-3166"),
            ColumnDef(name="POSTAL_CODE", data_type="VARCHAR", precision=20, description="ZIP/Postal code"),
            ColumnDef(name="SEGMENT_NAME", data_type="VARCHAR", precision=50, description="Customer segment (Gold/Silver/Bronze)"),
            ColumnDef(name="LIFETIME_VALUE", data_type="DECIMAL", precision=18, scale=2, description="Total customer spend to date"),
            ColumnDef(name="IS_ACTIVE", data_type="BOOLEAN", description="Currently active customer flag"),
            ColumnDef(name="EFFECTIVE_FROM", data_type="TIMESTAMP_NTZ", description="SCD2 row start"),
            ColumnDef(name="EFFECTIVE_TO", data_type="TIMESTAMP_NTZ", description="SCD2 row end"),
            ColumnDef(name="IS_CURRENT", data_type="BOOLEAN", default_value="TRUE", description="Current row indicator"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_cust_addr",
                name="Customer Address",
                from_table="SILVER.CUSTOMERS",
                from_column="CUSTOMER_ID",
                to_table="SILVER.CUSTOMER_ADDRESSES",
                to_column="CUSTOMER_ID",
                join_type=JoinType.LEFT,
                cardinality="one-to-many",
            ),
            RelationshipDef(
                relationship_id="rel_cust_seg",
                name="Customer Segment",
                from_table="SILVER.CUSTOMERS",
                from_column="SEGMENT_ID",
                to_table="SILVER.CUSTOMER_SEGMENTS",
                to_column="SEGMENT_ID",
                join_type=JoinType.LEFT,
                cardinality="many-to-one",
            ),
        ],
        filter_conditions=["c.IS_DELETED = FALSE"],
        tags={"domain": "customer", "owner": "analytics_team", "scd": "type2"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── DIM_PRODUCT ─────────────────────────────────────
    _models["demo_dim_prod"] = GoldTableModel(
        model_id="demo_dim_prod",
        name="DIM_PRODUCT",
        schema_name="GOLD",
        model_type=ModelType.DIMENSION,
        description="Product dimension with category hierarchy and pricing info for analytics.",
        source_tables=["SILVER.PRODUCTS", "SILVER.PRODUCT_CATEGORIES", "SILVER.PRODUCT_PRICING"],
        columns=[
            ColumnDef(name="PRODUCT_SK", data_type="BIGINT", is_primary_key=True, nullable=False, description="Surrogate key"),
            ColumnDef(name="PRODUCT_ID", data_type="INTEGER", nullable=False, description="Natural key"),
            ColumnDef(name="PRODUCT_NAME", data_type="VARCHAR", precision=300, description="Product display name"),
            ColumnDef(name="SKU", data_type="VARCHAR", precision=50, description="Stock Keeping Unit"),
            ColumnDef(name="CATEGORY_L1", data_type="VARCHAR", precision=100, description="Top-level category"),
            ColumnDef(name="CATEGORY_L2", data_type="VARCHAR", precision=100, description="Sub-category"),
            ColumnDef(name="CATEGORY_L3", data_type="VARCHAR", precision=100, description="Leaf category"),
            ColumnDef(name="BRAND", data_type="VARCHAR", precision=100, description="Brand name"),
            ColumnDef(name="UNIT_COST", data_type="DECIMAL", precision=12, scale=2, description="Cost per unit"),
            ColumnDef(name="LIST_PRICE", data_type="DECIMAL", precision=12, scale=2, description="Standard retail price"),
            ColumnDef(name="WEIGHT_KG", data_type="FLOAT", description="Product weight in kilograms"),
            ColumnDef(name="IS_ACTIVE", data_type="BOOLEAN", description="Currently sold flag"),
            ColumnDef(name="LAUNCH_DATE", data_type="DATE", description="Product launch date"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_prod_cat",
                name="Product Category",
                from_table="SILVER.PRODUCTS",
                from_column="CATEGORY_ID",
                to_table="SILVER.PRODUCT_CATEGORIES",
                to_column="CATEGORY_ID",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_prod_price",
                name="Product Pricing",
                from_table="SILVER.PRODUCTS",
                from_column="PRODUCT_ID",
                to_table="SILVER.PRODUCT_PRICING",
                to_column="PRODUCT_ID",
                join_type=JoinType.LEFT,
                cardinality="one-to-one",
            ),
        ],
        filter_conditions=["p.DELETED_AT IS NULL"],
        tags={"domain": "product", "owner": "merchandise_team"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── DIM_DATE ────────────────────────────────────────
    _models["demo_dim_date"] = GoldTableModel(
        model_id="demo_dim_date",
        name="DIM_DATE",
        schema_name="GOLD",
        model_type=ModelType.DIMENSION,
        description="Calendar dimension with fiscal year, holidays, and business day flags. Pre-generated 2020-2030.",
        source_tables=["SILVER.CALENDAR_SEED"],
        columns=[
            ColumnDef(name="DATE_SK", data_type="INTEGER", is_primary_key=True, nullable=False, description="YYYYMMDD integer key"),
            ColumnDef(name="CALENDAR_DATE", data_type="DATE", nullable=False, description="Actual date value"),
            ColumnDef(name="DAY_OF_WEEK", data_type="VARCHAR", precision=10, description="Monday, Tuesday..."),
            ColumnDef(name="DAY_OF_MONTH", data_type="INTEGER", description="Day number 1-31"),
            ColumnDef(name="WEEK_OF_YEAR", data_type="INTEGER", description="ISO Week number"),
            ColumnDef(name="MONTH_NAME", data_type="VARCHAR", precision=15, description="January, February..."),
            ColumnDef(name="MONTH_NUMBER", data_type="INTEGER", description="1-12"),
            ColumnDef(name="QUARTER", data_type="INTEGER", description="1-4"),
            ColumnDef(name="YEAR", data_type="INTEGER", description="Calendar year"),
            ColumnDef(name="FISCAL_YEAR", data_type="INTEGER", description="Fiscal year (Apr-Mar)"),
            ColumnDef(name="FISCAL_QUARTER", data_type="INTEGER", description="Fiscal quarter"),
            ColumnDef(name="IS_WEEKEND", data_type="BOOLEAN", description="Saturday/Sunday flag"),
            ColumnDef(name="IS_HOLIDAY", data_type="BOOLEAN", description="Public holiday flag"),
            ColumnDef(name="IS_BUSINESS_DAY", data_type="BOOLEAN", description="Working day flag"),
        ],
        relationships=[],
        tags={"domain": "date", "owner": "data_engineering", "type": "conformed"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── DIM_EMPLOYEE ────────────────────────────────────
    _models["demo_dim_emp"] = GoldTableModel(
        model_id="demo_dim_emp",
        name="DIM_EMPLOYEE",
        schema_name="GOLD",
        model_type=ModelType.DIMENSION,
        description="Employee dimension with department and manager hierarchy for sales attribution.",
        source_tables=["SILVER.EMPLOYEES", "SILVER.DEPARTMENTS"],
        columns=[
            ColumnDef(name="EMPLOYEE_SK", data_type="BIGINT", is_primary_key=True, nullable=False, description="Surrogate key"),
            ColumnDef(name="EMPLOYEE_ID", data_type="INTEGER", nullable=False, description="Natural key from HR system"),
            ColumnDef(name="EMPLOYEE_NAME", data_type="VARCHAR", precision=200, description="Full name", source_expression="CONCAT(e.FIRST_NAME, ' ', e.LAST_NAME)"),
            ColumnDef(name="JOB_TITLE", data_type="VARCHAR", precision=100, description="Current job title"),
            ColumnDef(name="DEPARTMENT", data_type="VARCHAR", precision=100, description="Department name"),
            ColumnDef(name="MANAGER_NAME", data_type="VARCHAR", precision=200, description="Direct manager name"),
            ColumnDef(name="HIRE_DATE", data_type="DATE", description="Date of hire"),
            ColumnDef(name="REGION", data_type="VARCHAR", precision=50, description="Sales region assignment"),
            ColumnDef(name="IS_ACTIVE", data_type="BOOLEAN", description="Currently employed flag"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_emp_dept",
                name="Employee Department",
                from_table="SILVER.EMPLOYEES",
                from_column="DEPARTMENT_ID",
                to_table="SILVER.DEPARTMENTS",
                to_column="DEPARTMENT_ID",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
        ],
        filter_conditions=[],
        tags={"domain": "hr", "owner": "hr_analytics"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── FACT_SALES ──────────────────────────────────────
    _models["demo_fact_sales"] = GoldTableModel(
        model_id="demo_fact_sales",
        name="FACT_SALES",
        schema_name="GOLD",
        model_type=ModelType.FACT,
        description="Central sales fact table with order line-level grain. Links to all dimensions via surrogate keys. Incremental load daily.",
        source_tables=["SILVER.ORDER_LINES", "SILVER.ORDERS", "SILVER.PAYMENTS"],
        columns=[
            ColumnDef(name="SALES_SK", data_type="BIGINT", is_primary_key=True, nullable=False, description="Surrogate key"),
            ColumnDef(name="ORDER_ID", data_type="INTEGER", nullable=False, description="Order header reference"),
            ColumnDef(name="ORDER_LINE_ID", data_type="INTEGER", nullable=False, description="Line item number"),
            ColumnDef(name="DATE_SK", data_type="INTEGER", is_foreign_key=True, nullable=False, description="FK to DIM_DATE", fk_references="GOLD.DIM_DATE.DATE_SK"),
            ColumnDef(name="CUSTOMER_SK", data_type="BIGINT", is_foreign_key=True, nullable=False, description="FK to DIM_CUSTOMER", fk_references="GOLD.DIM_CUSTOMER.CUSTOMER_SK"),
            ColumnDef(name="PRODUCT_SK", data_type="BIGINT", is_foreign_key=True, nullable=False, description="FK to DIM_PRODUCT", fk_references="GOLD.DIM_PRODUCT.PRODUCT_SK"),
            ColumnDef(name="EMPLOYEE_SK", data_type="BIGINT", is_foreign_key=True, description="FK to DIM_EMPLOYEE (sales rep)", fk_references="GOLD.DIM_EMPLOYEE.EMPLOYEE_SK"),
            ColumnDef(name="QUANTITY", data_type="INTEGER", description="Units sold"),
            ColumnDef(name="UNIT_PRICE", data_type="DECIMAL", precision=12, scale=2, description="Selling price per unit"),
            ColumnDef(name="DISCOUNT_PCT", data_type="DECIMAL", precision=5, scale=2, description="Discount percentage applied"),
            ColumnDef(name="GROSS_AMOUNT", data_type="DECIMAL", precision=18, scale=2, description="Qty × Unit Price", source_expression="ol.QUANTITY * ol.UNIT_PRICE"),
            ColumnDef(name="NET_AMOUNT", data_type="DECIMAL", precision=18, scale=2, description="After discount", source_expression="ol.QUANTITY * ol.UNIT_PRICE * (1 - ol.DISCOUNT_PCT/100)"),
            ColumnDef(name="TAX_AMOUNT", data_type="DECIMAL", precision=12, scale=2, description="Tax charged"),
            ColumnDef(name="SHIPPING_COST", data_type="DECIMAL", precision=12, scale=2, description="Shipping cost allocated to line"),
            ColumnDef(name="PAYMENT_METHOD", data_type="VARCHAR", precision=30, description="Credit Card / PayPal / Wire"),
            ColumnDef(name="ORDER_STATUS", data_type="VARCHAR", precision=20, description="Completed / Pending / Cancelled"),
            ColumnDef(name="LOADED_AT", data_type="TIMESTAMP_NTZ", default_value="CURRENT_TIMESTAMP()", description="ETL load timestamp"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_fact_date",
                name="Sales → Date",
                from_table="GOLD.FACT_SALES",
                from_column="DATE_SK",
                to_table="GOLD.DIM_DATE",
                to_column="DATE_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_fact_cust",
                name="Sales → Customer",
                from_table="GOLD.FACT_SALES",
                from_column="CUSTOMER_SK",
                to_table="GOLD.DIM_CUSTOMER",
                to_column="CUSTOMER_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_fact_prod",
                name="Sales → Product",
                from_table="GOLD.FACT_SALES",
                from_column="PRODUCT_SK",
                to_table="GOLD.DIM_PRODUCT",
                to_column="PRODUCT_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_fact_emp",
                name="Sales → Employee",
                from_table="GOLD.FACT_SALES",
                from_column="EMPLOYEE_SK",
                to_table="GOLD.DIM_EMPLOYEE",
                to_column="EMPLOYEE_SK",
                join_type=JoinType.LEFT,
                cardinality="many-to-one",
            ),
        ],
        filter_conditions=["o.ORDER_STATUS != 'CANCELLED'", "ol.QUANTITY > 0"],
        group_by_columns=[],
        order_by_columns=[],
        tags={"domain": "sales", "owner": "revenue_analytics", "grain": "order_line", "refresh": "daily"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── FACT_INVENTORY ──────────────────────────────────
    _models["demo_fact_inv"] = GoldTableModel(
        model_id="demo_fact_inv",
        name="FACT_INVENTORY",
        schema_name="GOLD",
        model_type=ModelType.FACT,
        description="Daily inventory snapshot fact table. Grain: product × warehouse × date.",
        source_tables=["SILVER.INVENTORY_SNAPSHOTS", "SILVER.WAREHOUSES"],
        columns=[
            ColumnDef(name="INVENTORY_SK", data_type="BIGINT", is_primary_key=True, nullable=False, description="Surrogate key"),
            ColumnDef(name="DATE_SK", data_type="INTEGER", is_foreign_key=True, nullable=False, description="FK to DIM_DATE", fk_references="GOLD.DIM_DATE.DATE_SK"),
            ColumnDef(name="PRODUCT_SK", data_type="BIGINT", is_foreign_key=True, nullable=False, description="FK to DIM_PRODUCT", fk_references="GOLD.DIM_PRODUCT.PRODUCT_SK"),
            ColumnDef(name="WAREHOUSE_ID", data_type="INTEGER", nullable=False, description="Warehouse location"),
            ColumnDef(name="WAREHOUSE_NAME", data_type="VARCHAR", precision=100, description="Warehouse name"),
            ColumnDef(name="QTY_ON_HAND", data_type="INTEGER", description="Current stock quantity"),
            ColumnDef(name="QTY_RESERVED", data_type="INTEGER", description="Reserved for pending orders"),
            ColumnDef(name="QTY_AVAILABLE", data_type="INTEGER", description="Available for sale", source_expression="i.QTY_ON_HAND - i.QTY_RESERVED"),
            ColumnDef(name="REORDER_POINT", data_type="INTEGER", description="Minimum stock threshold"),
            ColumnDef(name="IS_BELOW_REORDER", data_type="BOOLEAN", description="Stock below threshold", source_expression="CASE WHEN i.QTY_ON_HAND < i.REORDER_POINT THEN TRUE ELSE FALSE END"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_inv_date",
                name="Inventory → Date",
                from_table="GOLD.FACT_INVENTORY",
                from_column="DATE_SK",
                to_table="GOLD.DIM_DATE",
                to_column="DATE_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_inv_prod",
                name="Inventory → Product",
                from_table="GOLD.FACT_INVENTORY",
                from_column="PRODUCT_SK",
                to_table="GOLD.DIM_PRODUCT",
                to_column="PRODUCT_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
        ],
        tags={"domain": "supply_chain", "owner": "ops_analytics", "grain": "product_warehouse_day", "refresh": "daily"},
        created_at=now,
        updated_at=now,
        is_deployed=False,
    )

    # ─── AGG_MONTHLY_SALES ───────────────────────────────
    _models["demo_agg_monthly"] = GoldTableModel(
        model_id="demo_agg_monthly",
        name="AGG_MONTHLY_SALES",
        schema_name="GOLD",
        model_type=ModelType.AGGREGATE,
        description="Pre-aggregated monthly sales by product category and region. Optimized for executive dashboards.",
        source_tables=["GOLD.FACT_SALES", "GOLD.DIM_PRODUCT", "GOLD.DIM_CUSTOMER", "GOLD.DIM_DATE"],
        columns=[
            ColumnDef(name="MONTH_SK", data_type="INTEGER", is_primary_key=True, nullable=False, description="YYYYMM key"),
            ColumnDef(name="CATEGORY_L1", data_type="VARCHAR", precision=100, is_primary_key=True, nullable=False, description="Top product category"),
            ColumnDef(name="REGION", data_type="VARCHAR", precision=50, is_primary_key=True, nullable=False, description="Customer region"),
            ColumnDef(name="TOTAL_ORDERS", data_type="INTEGER", description="Count of distinct orders", aggregation="COUNT_DISTINCT"),
            ColumnDef(name="TOTAL_UNITS", data_type="INTEGER", description="Sum of quantities sold", aggregation="SUM"),
            ColumnDef(name="GROSS_REVENUE", data_type="DECIMAL", precision=18, scale=2, description="Total gross revenue", aggregation="SUM"),
            ColumnDef(name="NET_REVENUE", data_type="DECIMAL", precision=18, scale=2, description="Total net revenue after discounts", aggregation="SUM"),
            ColumnDef(name="AVG_ORDER_VALUE", data_type="DECIMAL", precision=12, scale=2, description="Average order amount", aggregation="AVG"),
            ColumnDef(name="UNIQUE_CUSTOMERS", data_type="INTEGER", description="Distinct customers that purchased", aggregation="COUNT_DISTINCT"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_agg_prod",
                name="Agg → Product Dim",
                from_table="GOLD.FACT_SALES",
                from_column="PRODUCT_SK",
                to_table="GOLD.DIM_PRODUCT",
                to_column="PRODUCT_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
            RelationshipDef(
                relationship_id="rel_agg_cust",
                name="Agg → Customer Dim",
                from_table="GOLD.FACT_SALES",
                from_column="CUSTOMER_SK",
                to_table="GOLD.DIM_CUSTOMER",
                to_column="CUSTOMER_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
        ],
        filter_conditions=["d.YEAR >= 2024"],
        group_by_columns=["MONTH_SK", "CATEGORY_L1", "REGION"],
        order_by_columns=["MONTH_SK DESC", "GROSS_REVENUE DESC"],
        tags={"domain": "sales", "owner": "executive_reporting", "refresh": "monthly"},
        created_at=now,
        updated_at=now,
        is_deployed=True,
    )

    # ─── VW_TOP_CUSTOMERS ────────────────────────────────
    _models["demo_vw_topcust"] = GoldTableModel(
        model_id="demo_vw_topcust",
        name="VW_TOP_CUSTOMERS",
        schema_name="GOLD",
        model_type=ModelType.VIEW,
        description="View: Top 100 customers by lifetime value with recent activity metrics. Used in CRM dashboards.",
        source_tables=["GOLD.DIM_CUSTOMER", "GOLD.FACT_SALES", "GOLD.DIM_DATE"],
        columns=[
            ColumnDef(name="CUSTOMER_SK", data_type="BIGINT", is_primary_key=True, description="Customer surrogate key"),
            ColumnDef(name="FULL_NAME", data_type="VARCHAR", precision=200, description="Customer name"),
            ColumnDef(name="SEGMENT_NAME", data_type="VARCHAR", precision=50, description="Customer segment"),
            ColumnDef(name="LIFETIME_VALUE", data_type="DECIMAL", precision=18, scale=2, description="Total spend all-time"),
            ColumnDef(name="TOTAL_ORDERS", data_type="INTEGER", description="Count of all orders", aggregation="COUNT"),
            ColumnDef(name="LAST_ORDER_DATE", data_type="DATE", description="Most recent order date", aggregation="MAX"),
            ColumnDef(name="AVG_ORDER_VALUE", data_type="DECIMAL", precision=12, scale=2, description="Avg order amount", aggregation="AVG"),
            ColumnDef(name="DAYS_SINCE_LAST_ORDER", data_type="INTEGER", description="Recency metric", source_expression="DATEDIFF('DAY', MAX(d.CALENDAR_DATE), CURRENT_DATE())"),
        ],
        relationships=[
            RelationshipDef(
                relationship_id="rel_vw_cust",
                name="View → Customer",
                from_table="GOLD.FACT_SALES",
                from_column="CUSTOMER_SK",
                to_table="GOLD.DIM_CUSTOMER",
                to_column="CUSTOMER_SK",
                join_type=JoinType.INNER,
                cardinality="many-to-one",
            ),
        ],
        filter_conditions=["c.IS_CURRENT = TRUE", "c.IS_ACTIVE = TRUE"],
        group_by_columns=["CUSTOMER_SK", "FULL_NAME", "SEGMENT_NAME", "LIFETIME_VALUE"],
        order_by_columns=["LIFETIME_VALUE DESC"],
        tags={"domain": "customer", "owner": "crm_team", "type": "view"},
        created_at=now,
        updated_at=now,
        is_deployed=False,
    )

class DataModelingService:
    """Browse Snowflake catalog, design Gold tables, generate & deploy SQL."""

    # ── Catalog browsing ─────────────────────────────────

    def get_catalog(self, client_id: str, database: Optional[str] = None) -> CatalogResponse:
        """List databases and tables from Snowflake information_schema."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return CatalogResponse()

        env = client.snowflake_env
        databases: List[str] = []
        tables: List[CatalogTable] = []

        try:
            conn = get_snowflake_connection(env)
            with conn.connect() as c:
                # List databases
                rows = c.execute(__import__("sqlalchemy").text("SHOW DATABASES")).fetchall()
                databases = [r[1] for r in rows]  # name is column index 1

                if database:
                    # Get tables in selected database
                    q = __import__("sqlalchemy").text(
                        f"SELECT TABLE_CATALOG, TABLE_SCHEMA, TABLE_NAME "
                        f"FROM \"{database}\".INFORMATION_SCHEMA.TABLES "
                        f"WHERE TABLE_SCHEMA NOT IN ('INFORMATION_SCHEMA') "
                        f"ORDER BY TABLE_SCHEMA, TABLE_NAME"
                    )
                    rows = c.execute(q).fetchall()
                    for r in rows:
                        tables.append(CatalogTable(
                            database=r[0], schema_name=r[1], table_name=r[2],
                        ))
        except Exception as e:
            logger.warning("Catalog browse failed: %s", e)

        return CatalogResponse(databases=databases, tables=tables)

    def get_table_columns(self, client_id: str, database: str,
                          schema: str, table: str) -> List[Dict]:
        """Return column metadata for a specific table."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return []

        env = client.snowflake_env
        try:
            conn = get_snowflake_connection(env)
            with conn.connect() as c:
                q = __import__("sqlalchemy").text(
                    f"SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, "
                    f"CHARACTER_MAXIMUM_LENGTH, NUMERIC_PRECISION, NUMERIC_SCALE, "
                    f"COLUMN_DEFAULT, ORDINAL_POSITION "
                    f"FROM \"{database}\".INFORMATION_SCHEMA.COLUMNS "
                    f"WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table "
                    f"ORDER BY ORDINAL_POSITION"
                )
                rows = c.execute(q, {"schema": schema, "table": table}).fetchall()
                return [
                    {
                        "name": r[0],
                        "data_type": r[1],
                        "nullable": r[2] == "YES",
                        "max_length": r[3],
                        "precision": r[4],
                        "scale": r[5],
                        "default": r[6],
                        "ordinal": r[7],
                    }
                    for r in rows
                ]
        except Exception as e:
            logger.warning("Column fetch failed: %s", e)
            return []

    # ── Model CRUD ───────────────────────────────────────

    def list_models(self) -> List[GoldTableModel]:
        return list(_models.values())

    def get_model(self, model_id: str) -> Optional[GoldTableModel]:
        return _models.get(model_id)

    def create_model(self, req: CreateModelRequest) -> GoldTableModel:
        mid = str(uuid.uuid4())[:12]
        now = datetime.now(timezone.utc).isoformat()
        # auto-assign relationship IDs
        for i, rel in enumerate(req.relationships):
            if not rel.relationship_id:
                rel.relationship_id = f"rel_{mid}_{i}"
        m = GoldTableModel(
            model_id=mid,
            name=req.name,
            schema_name=req.schema_name,
            model_type=req.model_type,
            description=req.description,
            source_tables=req.source_tables,
            columns=req.columns,
            relationships=req.relationships,
            filter_conditions=req.filter_conditions,
            group_by_columns=req.group_by_columns,
            tags=req.tags,
            created_at=now,
            updated_at=now,
        )
        _models[mid] = m
        return m

    def update_model(self, model_id: str, req: UpdateModelRequest) -> Optional[GoldTableModel]:
        m = _models.get(model_id)
        if not m:
            return None
        update_data = req.model_dump(exclude_unset=True)
        for k, v in update_data.items():
            setattr(m, k, v)
        m.updated_at = datetime.now(timezone.utc).isoformat()
        _models[model_id] = m
        return m

    def delete_model(self, model_id: str) -> bool:
        return _models.pop(model_id, None) is not None

    # ── SQL Generation ───────────────────────────────────

    def generate_sql(self, model_id: str) -> PreviewSQL:
        m = _models.get(model_id)
        if not m:
            return PreviewSQL()

        ddl = self._build_ddl(m)
        dml = self._build_dml(m)
        m.generated_ddl = ddl
        m.generated_dml = dml
        return PreviewSQL(ddl=ddl, dml=dml, model_id=model_id)

    def _build_ddl(self, m: GoldTableModel) -> str:
        lines = [f'CREATE OR REPLACE TABLE "{m.schema_name}"."{m.name}" (']
        col_lines = []
        pk_cols = []
        for col in m.columns:
            dtype = col.data_type
            if col.precision and col.scale:
                dtype += f"({col.precision},{col.scale})"
            elif col.precision:
                dtype += f"({col.precision})"
            s = f'  "{col.name}" {dtype}'
            if not col.nullable:
                s += " NOT NULL"
            if col.default_value:
                s += f" DEFAULT {col.default_value}"
            col_lines.append(s)
            if col.is_primary_key:
                pk_cols.append(f'"{col.name}"')
        if pk_cols:
            col_lines.append(f"  PRIMARY KEY ({', '.join(pk_cols)})")
        lines.append(",\n".join(col_lines))
        lines.append(");")
        if m.description:
            lines.append(f"\nCOMMENT ON TABLE \"{m.schema_name}\".\"{m.name}\" IS '{m.description}';")
        for col in m.columns:
            if col.description:
                lines.append(
                    f"COMMENT ON COLUMN \"{m.schema_name}\".\"{m.name}\".\"{col.name}\" "
                    f"IS '{col.description}';"
                )
        return "\n".join(lines)

    def _build_dml(self, m: GoldTableModel) -> str:
        if not m.source_tables or not m.columns:
            return f"-- No source tables or columns defined for {m.name}"

        select_parts = []
        for col in m.columns:
            if col.source_expression:
                select_parts.append(f"  {col.source_expression} AS \"{col.name}\"")
            elif col.aggregation:
                agg = col.aggregation.upper()
                if agg == "COUNT_DISTINCT":
                    select_parts.append(f"  COUNT(DISTINCT \"{col.name}\") AS \"{col.name}\"")
                else:
                    select_parts.append(f"  {agg}(\"{col.name}\") AS \"{col.name}\"")
            else:
                select_parts.append(f"  \"{col.name}\"")

        sql = f'INSERT INTO "{m.schema_name}"."{m.name}"\nSELECT\n'
        sql += ",\n".join(select_parts)
        sql += f"\nFROM {m.source_tables[0]}"

        # Joins
        for rel in m.relationships:
            sql += (
                f"\n{rel.join_type.value} JOIN {rel.to_table} "
                f"ON {rel.from_table}.\"{rel.from_column}\" = "
                f"{rel.to_table}.\"{rel.to_column}\""
            )

        # Filters
        if m.filter_conditions:
            sql += "\nWHERE " + "\n  AND ".join(m.filter_conditions)

        # Group by
        if m.group_by_columns:
            sql += "\nGROUP BY " + ", ".join(f'"{c}"' for c in m.group_by_columns)

        # Order by
        if m.order_by_columns:
            sql += "\nORDER BY " + ", ".join(f'"{c}"' for c in m.order_by_columns)

        sql += ";"
        return sql

    # ── Deploy to Snowflake ──────────────────────────────

    def deploy_model(self, client_id: str, model_id: str) -> Dict:
        m = _models.get(model_id)
        if not m:
            return {"success": False, "error": "Model not found"}

        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return {"success": False, "error": "Snowflake not configured"}

        env = client.snowflake_env
        ddl = m.generated_ddl or self._build_ddl(m)

        try:
            conn = get_snowflake_connection(env)
            with conn.connect() as c:
                db = env.databases[0] if env.databases else "MIGRATION_DB"
                c.execute(__import__("sqlalchemy").text(f'USE DATABASE "{db}"'))
                c.execute(__import__("sqlalchemy").text(
                    f'CREATE SCHEMA IF NOT EXISTS "{m.schema_name}"'
                ))
                for stmt in ddl.split(";"):
                    stmt = stmt.strip()
                    if stmt:
                        c.execute(__import__("sqlalchemy").text(stmt))
                c.commit()
            m.is_deployed = True
            m.updated_at = datetime.now(timezone.utc).isoformat()
            return {"success": True, "message": f"Table {m.schema_name}.{m.name} deployed"}
        except Exception as e:
            logger.error("Deploy failed: %s", e)
            return {"success": False, "error": str(e)}

    # ── ER Diagram Data ──────────────────────────────────

    def get_er_diagram(self) -> ERDiagramData:
        tables = []
        relationships = []
        for m in _models.values():
            cols = [
                {
                    "name": c.name,
                    "type": c.data_type,
                    "pk": c.is_primary_key,
                    "fk": c.is_foreign_key,
                    "nullable": c.nullable,
                }
                for c in m.columns
            ]
            tables.append({
                "id": m.model_id,
                "name": f"{m.schema_name}.{m.name}",
                "type": m.model_type.value,
                "columns": cols,
                "deployed": m.is_deployed,
            })
            for rel in m.relationships:
                relationships.append({
                    "id": rel.relationship_id,
                    "from_table": rel.from_table,
                    "from_column": rel.from_column,
                    "to_table": rel.to_table,
                    "to_column": rel.to_column,
                    "join_type": rel.join_type.value,
                    "cardinality": rel.cardinality,
                })
        return ERDiagramData(tables=tables, relationships=relationships)

    # ── Summary ──────────────────────────────────────────

    def get_summary(self) -> ModelSummary:
        models = list(_models.values())
        return ModelSummary(
            total_models=len(models),
            fact_tables=sum(1 for m in models if m.model_type.value == "fact"),
            dimensions=sum(1 for m in models if m.model_type.value == "dimension"),
            aggregates=sum(1 for m in models if m.model_type.value == "aggregate"),
            views=sum(1 for m in models if m.model_type.value in ("view", "materialized_view")),
            deployed=sum(1 for m in models if m.is_deployed),
            not_deployed=sum(1 for m in models if not m.is_deployed),
        )


# ── Initialize sample data AFTER class is defined ────────────────────────
_seed_sample_models()
_svc_init = DataModelingService()
for _mid in list(_models.keys()):
    _svc_init.generate_sql(_mid)
