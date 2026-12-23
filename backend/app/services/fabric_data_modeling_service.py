"""Snowflake → Fabric Data Modeling service.

Fabric-native counterpart to ``data_modeling_service.py``: browse the
Silver Lakehouse Delta catalog, design Gold-layer models (reusing the same
``GoldTableModel``/``ColumnDef``/``RelationshipDef`` models — they are
database-agnostic), generate T-SQL DDL/DML for the Fabric Gold Warehouse,
and deploy (DDL only, mirroring the original's deploy_model behaviour).
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Optional

from app.engine import fabric_connector as fabric
from app.models.data_modeling_model import (
    CatalogResponse, CatalogTable, CreateModelRequest, ERDiagramData,
    GoldTableModel, ModelSummary, PreviewSQL, RelationshipDef, UpdateModelRequest,
    CreateTestCaseRequest, TestCase, TestCaseStatus, TestRuleType,
)
from app.services.client_service import ClientService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

# In-memory store, separate from the Snowflake-target Data Modeling cart.
_fabric_models: dict[str, GoldTableModel] = {}
_fabric_test_cases: dict[str, TestCase] = {}


class FabricDataModelingService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    # ── target resolution ────────────────────────────────
    def _cfg(self, client_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        return cfg

    def _fabric_conn(self, client_id: str):
        cfg = self._cfg(client_id)
        if not cfg.fabric_env:
            raise ValueError("No Fabric destination configured. Set it up on the Connection page.")
        try:
            return keyvault_service.resolve_fabric_connection_secret(client_id, cfg.fabric_env.connection)
        except keyvault_service.KeyVaultError as exc:
            raise ValueError(f"Could not retrieve credentials from Azure Key Vault: {exc}") from exc

    def _layer_target(self, client_id: str, layer: str) -> dict:
        cfg = self._cfg(client_id)
        conn = self._fabric_conn(client_id)
        lt = (cfg.fabric_env.layer_targets or {}).get(layer)
        if lt and lt.item_name:
            it = lt.item_type.value if hasattr(lt.item_type, "value") else str(lt.item_type)
            return fabric.resolve_item_target(conn, it, lt.item_name)
        return fabric.resolve_target(conn)

    # ── Catalog (browse Silver Lakehouse Delta tables) ────
    def get_catalog(self, client_id: str) -> CatalogResponse:
        """Browse the SILVER Lakehouse — the source layer for Gold models."""
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "silver")
        except ValueError:
            return CatalogResponse(databases=[], tables=[])
        listing = fabric.list_lakehouse_tables(conn, target)
        if not listing.get("success"):
            return CatalogResponse(databases=[], tables=[])
        tables = [CatalogTable(database="SILVER", schema_name="SILVER", table_name=t) for t in listing.get("tables", [])]
        return CatalogResponse(databases=["SILVER"], tables=tables)

    def get_table_columns(self, client_id: str, table: str) -> list[dict]:
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "silver")
        except ValueError:
            return []
        stats = fabric.delta_table_stats(conn, target, table)
        if not stats.get("success"):
            return []
        cols = stats.get("columns", [])
        types = stats.get("column_types", [])
        return [{"column_name": c, "data_type": (types[i] if i < len(types) else "string"), "ordinal": i + 1}
                for i, c in enumerate(cols)]

    # ── Models CRUD (mirrors data_modeling_service.py) ────
    def list_models(self) -> list[GoldTableModel]:
        return list(_fabric_models.values())

    def get_model(self, model_id: str) -> Optional[GoldTableModel]:
        return _fabric_models.get(model_id)

    def create_model(self, req: CreateModelRequest) -> GoldTableModel:
        model_id = uuid.uuid4().hex[:12]
        now = datetime.now(timezone.utc).isoformat()
        rels = []
        for r in req.relationships:
            rd = r if isinstance(r, RelationshipDef) else RelationshipDef(**r)
            if not rd.relationship_id:
                rd.relationship_id = uuid.uuid4().hex[:8]
            rels.append(rd)
        m = GoldTableModel(
            model_id=model_id, name=req.name, schema_name=req.schema_name or "GOLD",
            model_type=req.model_type, description=req.description,
            source_tables=req.source_tables, columns=req.columns, relationships=rels,
            filter_conditions=req.filter_conditions, group_by_columns=req.group_by_columns,
            tags=req.tags, created_at=now, updated_at=now,
        )
        _fabric_models[model_id] = m
        return m

    def update_model(self, model_id: str, req: UpdateModelRequest) -> Optional[GoldTableModel]:
        m = _fabric_models.get(model_id)
        if not m:
            return None
        updates = req.model_dump(exclude_unset=True)
        for k, v in updates.items():
            setattr(m, k, v)
        m.updated_at = datetime.now(timezone.utc).isoformat()
        return m

    def delete_model(self, model_id: str) -> bool:
        return _fabric_models.pop(model_id, None) is not None

    # ── SQL generation (T-SQL, bracket-quoted for Fabric Warehouse) ──
    def _build_ddl(self, m: GoldTableModel) -> str:
        lines = [f"CREATE TABLE [{m.schema_name}].[{m.name}] ("]
        col_lines = []
        pk_cols = []
        for col in m.columns:
            dtype = col.data_type
            if col.precision and col.scale:
                dtype += f"({col.precision},{col.scale})"
            elif col.precision:
                dtype += f"({col.precision})"
            s = f"  [{col.name}] {dtype}"
            if not col.nullable:
                s += " NOT NULL"
            if col.default_value:
                s += f" DEFAULT {col.default_value}"
            col_lines.append(s)
            if col.is_primary_key:
                pk_cols.append(f"[{col.name}]")
        lines.append(",\n".join(col_lines))
        lines.append(");")
        # Fabric Warehouse T-SQL does not support inline PK in CREATE TABLE with CTAS-style
        # column defs the way Snowflake does across all editions; emit as a comment for review.
        if pk_cols:
            lines.append(f"\n-- Suggested primary key (add via constraint if supported): {', '.join(pk_cols)}")
        return "\n".join(lines)

    def _build_dml(self, m: GoldTableModel) -> str:
        if not m.source_tables or not m.columns:
            return f"-- No source tables or columns defined for {m.name}"
        select_parts = []
        for col in m.columns:
            if col.source_expression:
                select_parts.append(f"  {col.source_expression} AS [{col.name}]")
            elif col.aggregation:
                agg = col.aggregation.upper()
                if agg == "COUNT_DISTINCT":
                    select_parts.append(f"  COUNT(DISTINCT [{col.name}]) AS [{col.name}]")
                else:
                    select_parts.append(f"  {agg}([{col.name}]) AS [{col.name}]")
            else:
                select_parts.append(f"  [{col.name}]")
        sql = f"INSERT INTO [{m.schema_name}].[{m.name}]\nSELECT\n" + ",\n".join(select_parts)
        sql += f"\nFROM {m.source_tables[0]}"
        for rel in m.relationships:
            sql += (f"\n{rel.join_type.value} JOIN {rel.to_table} "
                    f"ON {rel.from_table}.[{rel.from_column}] = {rel.to_table}.[{rel.to_column}]")
        if m.filter_conditions:
            sql += "\nWHERE " + "\n  AND ".join(m.filter_conditions)
        if m.group_by_columns:
            sql += "\nGROUP BY " + ", ".join(f"[{c}]" for c in m.group_by_columns)
        if m.order_by_columns:
            sql += "\nORDER BY " + ", ".join(f"[{c}]" for c in m.order_by_columns)
        sql += ";"
        return sql

    def generate_sql(self, model_id: str) -> PreviewSQL:
        m = _fabric_models.get(model_id)
        if not m:
            return PreviewSQL()
        m.generated_ddl = self._build_ddl(m)
        m.generated_dml = self._build_dml(m)
        return PreviewSQL(ddl=m.generated_ddl, dml=m.generated_dml, model_id=model_id)

    # ── Deploy (DDL only, to the Gold Warehouse) ──────────
    def deploy_model(self, client_id: str, model_id: str) -> dict:
        m = _fabric_models.get(model_id)
        if not m:
            return {"success": False, "error": "Model not found"}
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "gold")
        except ValueError as exc:
            return {"success": False, "error": str(exc)}
        if str(target.get("item_type", "")).lower() != "warehouse":
            return {"success": False, "error": "Gold layer target must be a Fabric Warehouse. Configure it on the Connection page."}

        ddl = m.generated_ddl or self._build_ddl(m)
        try:
            server = fabric.get_warehouse_sql_endpoint(conn, target)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": f"Could not resolve warehouse endpoint: {exc}"}
        try:
            import re as _re  # noqa: PLC0415
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) "
                    f"EXEC('CREATE SCHEMA [{m.schema_name}]')", m.schema_name,
                )
                cur.execute(f"DROP TABLE IF EXISTS [{m.schema_name}].[{m.name}]")
                for stmt in _re.split(r";\s*(?=\n|$)", ddl):
                    stmt = stmt.strip()
                    if stmt and not stmt.startswith("--"):
                        cur.execute(stmt)
                cx.commit()
                cur.close()
            finally:
                cx.close()
            m.is_deployed = True
            m.updated_at = datetime.now(timezone.utc).isoformat()
            return {"success": True, "message": f"Table [{m.schema_name}].[{m.name}] deployed to the Gold Warehouse."}
        except Exception as exc:  # noqa: BLE001
            logger.error("Fabric Gold deploy failed: %s", exc)
            return {"success": False, "error": str(exc)}

    # ── ER Diagram & Summary ───────────────────────────────
    def get_er_diagram(self) -> ERDiagramData:
        tables, relationships = [], []
        for m in _fabric_models.values():
            tables.append({
                "id": m.model_id, "name": m.name, "type": m.model_type.value,
                "columns": [{"name": c.name, "type": c.data_type, "pk": c.is_primary_key,
                            "fk": c.is_foreign_key, "nullable": c.nullable} for c in m.columns],
                "deployed": m.is_deployed,
            })
            for rel in m.relationships:
                relationships.append({
                    "id": rel.relationship_id, "from_table": rel.from_table, "from_column": rel.from_column,
                    "to_table": rel.to_table, "to_column": rel.to_column,
                    "join_type": rel.join_type.value, "cardinality": rel.cardinality,
                })
        return ERDiagramData(tables=tables, relationships=relationships)

    def get_summary(self) -> ModelSummary:
        models = list(_fabric_models.values())
        s = ModelSummary(total_models=len(models))
        for m in models:
            if m.model_type.value == "fact":
                s.fact_tables += 1
            elif m.model_type.value == "dimension":
                s.dimensions += 1
            elif m.model_type.value == "aggregate":
                s.aggregates += 1
            elif m.model_type.value in ("view", "materialized_view"):
                s.views += 1
            if m.is_deployed:
                s.deployed += 1
            else:
                s.not_deployed += 1
        return s

    # ── Test Cases (data-quality assertions run against the deployed Gold Warehouse) ──
    def list_test_cases(self, model_id: Optional[str] = None) -> list[TestCase]:
        cases = list(_fabric_test_cases.values())
        if model_id:
            cases = [t for t in cases if t.model_id == model_id]
        return cases

    def create_test_case(self, req: CreateTestCaseRequest) -> TestCase:
        test_id = uuid.uuid4().hex[:12]
        t = TestCase(
            test_id=test_id, model_id=req.model_id, name=req.name, rule_type=req.rule_type,
            column_name=req.column_name, expected_value=req.expected_value,
            ref_table=req.ref_table, ref_column=req.ref_column, sql_expression=req.sql_expression,
            created_at=datetime.now(timezone.utc).isoformat(),
        )
        _fabric_test_cases[test_id] = t
        return t

    def delete_test_case(self, test_id: str) -> bool:
        return _fabric_test_cases.pop(test_id, None) is not None

    def _test_case_sql(self, m: GoldTableModel, t: TestCase):
        """Returns (sql, description) - sql selects a single failing-row COUNT(*) that
        should be 0 for the test to pass (ROW_COUNT is the one exception, checked separately)."""
        fq = "[{}].[{}]".format(m.schema_name, m.name)
        if t.rule_type == TestRuleType.ROW_COUNT:
            return "SELECT COUNT(*) FROM {}".format(fq), "row count"
        if t.rule_type == TestRuleType.NOT_NULL:
            col = t.column_name or ""
            return "SELECT COUNT(*) FROM {} WHERE [{}] IS NULL".format(fq, col), "NULL count for {}".format(col)
        if t.rule_type == TestRuleType.UNIQUE:
            col = t.column_name or ""
            return "SELECT COUNT(*) - COUNT(DISTINCT [{}]) FROM {}".format(col, fq), "duplicate count for {}".format(col)
        if t.rule_type == TestRuleType.REFERENTIAL_INTEGRITY:
            col = t.column_name or ""
            ref_t = t.ref_table or ""
            ref_c = t.ref_column or col
            sql = (
                "SELECT COUNT(*) FROM {} t WHERE t.[{}] IS NOT NULL "
                "AND NOT EXISTS (SELECT 1 FROM {} r WHERE r.[{}] = t.[{}])"
            ).format(fq, col, ref_t, ref_c, col)
            return sql, "orphan count for {} -> {}.{}".format(col, ref_t, ref_c)
        # CUSTOM_SQL - the user supplies a full SELECT that returns a failing-row count
        return t.sql_expression or "SELECT 0", "custom SQL"

    def run_test_case(self, client_id: str, test_id: str) -> TestCase:
        t = _fabric_test_cases.get(test_id)
        if not t:
            raise ValueError("Test case not found")
        m = _fabric_models.get(t.model_id)
        now = datetime.now(timezone.utc).isoformat()
        if not m:
            t.status = TestCaseStatus.ERROR
            t.message = "Gold model no longer exists."
            t.last_run_at = now
            return t
        if not m.is_deployed:
            t.status = TestCaseStatus.ERROR
            t.message = "Model is not deployed to the Gold Warehouse yet."
            t.last_run_at = now
            return t
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "gold")
        except ValueError as exc:
            t.status = TestCaseStatus.ERROR
            t.message = str(exc)
            t.last_run_at = now
            return t
        if str(target.get("item_type", "")).lower() != "warehouse":
            t.status = TestCaseStatus.ERROR
            t.message = "Gold layer target must be a Fabric Warehouse."
            t.last_run_at = now
            return t

        sql, desc = self._test_case_sql(m, t)
        t.last_run_at = now
        try:
            server = fabric.get_warehouse_sql_endpoint(conn, target)
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(sql)
                row = cur.fetchone()
                result = int(row[0]) if row and row[0] is not None else 0
                cur.close()
            finally:
                cx.close()
            t.actual_result = str(result)
            if t.rule_type == TestRuleType.ROW_COUNT:
                raw = (t.expected_value or "").strip()
                expected = int(raw) if raw.lstrip("-").isdigit() else 0
                if result >= expected:
                    t.status = TestCaseStatus.PASS
                    t.message = "{}: {} >= {}".format(desc, result, expected)
                else:
                    t.status = TestCaseStatus.FAIL
                    t.message = "{}: {} < expected minimum {}".format(desc, result, expected)
            else:
                if result == 0:
                    t.status = TestCaseStatus.PASS
                    t.message = "{}: 0 (passed)".format(desc)
                else:
                    t.status = TestCaseStatus.FAIL
                    t.message = "{}: {} failing row(s)".format(desc, result)
        except Exception as exc:  # noqa: BLE001
            logger.error("Test case run failed: %s", exc)
            t.status = TestCaseStatus.ERROR
            t.message = str(exc)
        return t
