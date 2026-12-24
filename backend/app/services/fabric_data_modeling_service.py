"""Any source → Fabric Data Modeling service.

Browse the Silver Lakehouse Delta catalog, design Gold-layer models (reusing
the database-agnostic ``GoldTableModel``/``ColumnDef``/``RelationshipDef``
models), generate Fabric Warehouse T-SQL, deploy, and run data-quality tests.

Models and test cases are stored in ``$MIGRATION_STORE_DIR/fabric_data_models.json``
so they survive restarts and are shared by every worker process.

Demo models (tag ``demo=true``, see ``fabric_data_modeling_demo``) are deployed
and tested against a local SQLite sandbox instead of the customer's warehouse.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.engine import fabric_connector as fabric
from app.models.data_modeling_model import (
    CatalogResponse, CatalogTable, CreateModelRequest, ERDiagramData,
    GoldTableModel, ModelSummary, PreviewSQL, RelationshipDef, UpdateModelRequest,
    CreateTestCaseRequest, TestCase, TestCaseStatus, TestRuleType,
)
from app.services import fabric_data_modeling_demo as demo
from app.services.client_service import ClientService
from app.services import keyvault_service

logger = logging.getLogger(__name__)

_STORE_LOCK = threading.RLock()
_VIEW_TYPES = ("view",)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _store_file() -> Path:
    return Path(os.getenv("MIGRATION_STORE_DIR", "./migrations")) / "fabric_data_models.json"


def _load() -> tuple[dict[str, GoldTableModel], dict[str, TestCase]]:
    p = _store_file()
    if not p.exists():
        return {}, {}
    try:
        raw = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        logger.error("Could not read %s: %s", p, exc)
        return {}, {}
    models = {k: GoldTableModel(**v) for k, v in (raw.get("models") or {}).items()}
    tests = {k: TestCase(**v) for k, v in (raw.get("test_cases") or {}).items()}
    return models, tests


def _save(models: dict[str, GoldTableModel], tests: dict[str, TestCase]) -> None:
    p = _store_file()
    p.parent.mkdir(parents=True, exist_ok=True)
    data = {"models": {k: m.model_dump(mode="json") for k, m in models.items()},
            "test_cases": {k: t.model_dump(mode="json") for k, t in tests.items()}}
    tmp = p.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=2), encoding="utf-8")
    os.replace(tmp, p)


def is_demo(m: GoldTableModel) -> bool:
    return str((m.tags or {}).get(demo.DEMO_TAG, "")).lower() == "true"


# ── T-SQL type mapping for Fabric Warehouse ───────────────────────

def tsql_type(data_type: str, precision: Optional[int] = None, scale: Optional[int] = None) -> str:
    """Map the cart's (Snowflake-flavoured) type names to Fabric Warehouse T-SQL."""
    t = (data_type or "VARCHAR").strip().upper()
    if "(" in t:  # already sized, e.g. VARCHAR(50)
        return t
    if t in ("VARCHAR", "STRING", "TEXT", "CHAR", "NVARCHAR"):
        return f"VARCHAR({precision or 256})"
    if t in ("VARIANT", "OBJECT", "ARRAY"):
        return "VARCHAR(8000)"
    if t in ("NUMBER", "NUMERIC", "DECIMAL"):
        p = precision or (38 if t == "NUMBER" else 18)
        s = scale if scale is not None else (0 if t == "NUMBER" else 2)
        return f"DECIMAL({p},{s})"
    if t in ("INTEGER", "INT"):
        return "INT"
    if t in ("DOUBLE", "FLOAT", "REAL"):
        return "FLOAT"
    if t == "BOOLEAN":
        return "BIT"
    if t.startswith("TIMESTAMP") or t == "DATETIME":
        return "DATETIME2(6)"
    if precision and scale is not None:
        return f"{t}({precision},{scale})"
    if precision:
        return f"{t}({precision})"
    return t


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

    def _has_demo(self) -> bool:
        models, _ = _load()
        return any(is_demo(m) for m in models.values())

    # ── Catalog (browse Silver Lakehouse Delta tables) ────
    def get_catalog(self, client_id: str) -> CatalogResponse:
        """Browse the SILVER Lakehouse — the source layer for Gold models.
        Demo sample tables are listed too while the demo is loaded."""
        databases, tables = [], []
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "silver")
            listing = fabric.list_lakehouse_tables(conn, target)
            if listing.get("success"):
                databases.append("SILVER")
                tables += [CatalogTable(database="SILVER", schema_name="SILVER", table_name=t)
                           for t in listing.get("tables", [])]
        except Exception as exc:  # noqa: BLE001 - catalog must never break the page
            logger.info("Silver catalog unavailable: %s", exc)
        if self._has_demo():
            databases.append(demo.DEMO_SILVER)
            tables += [CatalogTable(database=demo.DEMO_SILVER, schema_name=demo.DEMO_SILVER,
                                    table_name=t["table_name"], row_count=t["row_count"])
                       for t in demo.silver_catalog()]
        return CatalogResponse(databases=databases, tables=tables)

    def get_table_columns(self, client_id: str, table: str) -> list[dict]:
        if table.upper().startswith(demo.DEMO_SILVER + "."):
            return next((t["columns"] for t in demo.silver_catalog() if t["table_name"] == table), [])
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

    # ── Models CRUD ──────────────────────────────────────
    def list_models(self) -> list[GoldTableModel]:
        models, _ = _load()
        return sorted(models.values(), key=lambda m: (not is_demo(m), m.created_at or "", m.name))

    def get_model(self, model_id: str) -> Optional[GoldTableModel]:
        models, _ = _load()
        return models.get(model_id)

    def create_model(self, req: CreateModelRequest) -> GoldTableModel:
        rels = []
        for r in req.relationships:
            rd = r if isinstance(r, RelationshipDef) else RelationshipDef(**r)
            if not rd.relationship_id:
                rd.relationship_id = uuid.uuid4().hex[:8]
            rels.append(rd)
        now = _now()
        m = GoldTableModel(
            model_id=uuid.uuid4().hex[:12], name=req.name, schema_name=req.schema_name or "GOLD",
            model_type=req.model_type, description=req.description,
            source_tables=req.source_tables, columns=req.columns, relationships=rels,
            filter_conditions=req.filter_conditions, group_by_columns=req.group_by_columns,
            tags=req.tags, created_at=now, updated_at=now,
        )
        with _STORE_LOCK:
            models, tests = _load()
            models[m.model_id] = m
            _save(models, tests)
        return m

    def update_model(self, model_id: str, req: UpdateModelRequest) -> Optional[GoldTableModel]:
        with _STORE_LOCK:
            models, tests = _load()
            m = models.get(model_id)
            if not m:
                return None
            for k, v in req.model_dump(exclude_unset=True).items():
                setattr(m, k, v)
            m.relationships = [r if isinstance(r, RelationshipDef) else RelationshipDef(**r) for r in m.relationships]
            for r in m.relationships:
                r.relationship_id = r.relationship_id or uuid.uuid4().hex[:8]
            m.generated_ddl = m.generated_dml = None  # stale after an edit
            m.updated_at = _now()
            models[model_id] = GoldTableModel(**m.model_dump())
            _save(models, tests)
            return models[model_id]

    def delete_model(self, model_id: str) -> bool:
        with _STORE_LOCK:
            models, tests = _load()
            if models.pop(model_id, None) is None:
                return False
            tests = {k: t for k, t in tests.items() if t.model_id != model_id}
            _save(models, tests)
            return True

    # ── SQL generation (T-SQL, bracket-quoted for Fabric Warehouse) ──
    def _select_sql(self, m: GoldTableModel) -> str:
        cols_by_name = {c.name: c for c in m.columns}
        select_parts = []
        for col in m.columns:
            value = col.source_expression or f"[{col.name}]"
            agg = (col.aggregation or "").upper()
            if agg == "COUNT_DISTINCT":
                value = f"COUNT(DISTINCT {value})"
            elif agg == "LISTAGG":
                value = f"STRING_AGG({value}, ', ')"
            elif agg:
                value = f"{agg}({value})"
            select_parts.append(f"  {value} AS [{col.name}]")
        sql = "SELECT\n" + ",\n".join(select_parts)
        sql += f"\nFROM {m.source_tables[0]}"
        for rel in m.relationships:
            jt = rel.join_type.value if hasattr(rel.join_type, "value") else str(rel.join_type)
            sql += (f"\n{jt} JOIN {rel.to_table} "
                    f"ON {rel.from_table}.[{rel.from_column}] = {rel.to_table}.[{rel.to_column}]")
        if m.filter_conditions:
            sql += "\nWHERE " + "\n  AND ".join(m.filter_conditions)
        if m.group_by_columns:
            # T-SQL can't GROUP BY a SELECT alias: use the column's expression when it has one.
            def grp(name: str) -> str:
                c = cols_by_name.get(name)
                return c.source_expression if c and c.source_expression and not c.aggregation else f"[{name}]"
            sql += "\nGROUP BY " + ",\n  ".join(grp(c) for c in m.group_by_columns)
        return sql

    def _build_ddl(self, m: GoldTableModel) -> str:
        if m.model_type.value in _VIEW_TYPES:
            if not m.source_tables or not m.columns:
                return f"-- Add source tables and columns to generate the view [{m.schema_name}].[{m.name}]"
            return f"CREATE VIEW [{m.schema_name}].[{m.name}] AS\n{self._select_sql(m)};"
        col_lines, notes, pk_cols = [], [], []
        for col in m.columns:
            s = f"  [{col.name}] {tsql_type(col.data_type, col.precision, col.scale)}"
            if not col.nullable or col.is_primary_key:
                s += " NOT NULL"
            col_lines.append(s)
            if col.default_value:
                notes.append(f"-- Default for [{col.name}]: {col.default_value} (Fabric Warehouse has no DEFAULT constraints; set it in the load)")
            if col.is_primary_key:
                pk_cols.append(f"[{col.name}]")
            if col.is_foreign_key and col.fk_references:
                notes.append(f"-- [{col.name}] references {col.fk_references}")
        ddl = f"CREATE TABLE [{m.schema_name}].[{m.name}] (\n" + ",\n".join(col_lines) + "\n);"
        if pk_cols:
            notes.insert(0, f"-- Primary key: {', '.join(pk_cols)} (Fabric Warehouse PKs are NOT ENFORCED; "
                            f"add with ALTER TABLE ... ADD CONSTRAINT ... PRIMARY KEY NONCLUSTERED (...) NOT ENFORCED)")
        return ddl + ("\n\n" + "\n".join(notes) if notes else "")

    def _build_dml(self, m: GoldTableModel) -> str:
        if m.model_type.value in _VIEW_TYPES:
            return f"-- [{m.schema_name}].[{m.name}] is a view: no load step - it is computed on query."
        if not m.source_tables or not m.columns:
            return f"-- No source tables or columns defined for {m.name}"
        cols = ", ".join(f"[{c.name}]" for c in m.columns)
        return f"INSERT INTO [{m.schema_name}].[{m.name}] ({cols})\n{self._select_sql(m)};"

    def generate_sql(self, model_id: str) -> PreviewSQL:
        with _STORE_LOCK:
            models, tests = _load()
            m = models.get(model_id)
            if not m:
                return PreviewSQL()
            m.generated_ddl = self._build_ddl(m)
            m.generated_dml = self._build_dml(m)
            _save(models, tests)
            return PreviewSQL(ddl=m.generated_ddl, dml=m.generated_dml, model_id=model_id)

    # ── Validation ───────────────────────────────────────
    def validate_model(self, m: GoldTableModel, all_models: list[GoldTableModel]) -> list[dict]:
        issues: list[dict] = []

        def add(level, msg):
            issues.append({"level": level, "message": msg})

        names = [c.name for c in m.columns]
        if not m.columns:
            add("error", "No columns defined.")
        dupes = sorted({n for n in names if names.count(n) > 1})
        if dupes:
            add("error", f"Duplicate column names: {', '.join(dupes)}.")
        if not m.source_tables:
            add("error", "No source table.")
        mt = m.model_type.value
        if mt == "dimension" and not any(c.is_primary_key for c in m.columns):
            add("warning", "Dimension has no primary (surrogate) key.")
        if mt == "fact" and not any(c.is_foreign_key for c in m.columns):
            add("warning", "Fact has no foreign keys to dimensions.")
        if mt == "aggregate":
            if not m.group_by_columns:
                add("warning", "Aggregate has no GROUP BY columns.")
            if not any(c.aggregation for c in m.columns):
                add("warning", "Aggregate has no aggregated measures (SUM, COUNT ...).")
        non_agg = [c.name for c in m.columns if not c.aggregation]
        if any(c.aggregation for c in m.columns) and m.group_by_columns:
            missing = [n for n in non_agg if n not in m.group_by_columns]
            if missing:
                add("error", f"Non-aggregated columns missing from GROUP BY: {', '.join(missing)}.")
        known = {f"{x.schema_name}.{x.name}".upper(): x for x in all_models}
        for c in m.columns:
            if c.is_foreign_key:
                ref = (c.fk_references or "").split(".")
                if len(ref) < 3:
                    add("warning", f"[{c.name}] is a foreign key without a SCHEMA.TABLE.COLUMN reference.")
                    continue
                target = known.get(".".join(ref[:-1]).upper())
                if not target:
                    add("warning", f"[{c.name}] references {'.'.join(ref[:-1])}, which is not a model here.")
                elif ref[-1] not in [tc.name for tc in target.columns]:
                    add("error", f"[{c.name}] references missing column {c.fk_references}.")
        if not issues:
            add("ok", "Looks good.")
        return issues

    def validate_all(self) -> dict[str, list[dict]]:
        models = self.list_models()
        return {m.model_id: self.validate_model(m, models) for m in models}

    # ── Deploy ───────────────────────────────────────────
    def _deploy_demo(self, m: GoldTableModel) -> dict:
        ddl, dml = self._build_ddl(m), self._build_dml(m)
        rows = demo.deploy(m.schema_name, m.name, ddl, dml, m.model_type.value in _VIEW_TYPES)
        return {"success": True, "rows": rows, "sandbox": True,
                "message": f"[{m.schema_name}].[{m.name}] built in the demo sandbox ({rows} rows)."}

    def _mark_deployed(self, model_id: str) -> None:
        with _STORE_LOCK:
            models, tests = _load()
            if model_id in models:
                models[model_id].is_deployed = True
                models[model_id].updated_at = _now()
                _save(models, tests)

    def deploy_model(self, client_id: str, model_id: str) -> dict:
        m = self.get_model(model_id)
        if not m:
            return {"success": False, "error": "Model not found"}
        if is_demo(m):
            try:
                result = self._deploy_demo(m)
            except Exception as exc:  # noqa: BLE001
                return {"success": False, "error": f"Demo sandbox build failed: {exc}"}
            self._mark_deployed(model_id)
            return result
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "gold")
        except ValueError as exc:
            return {"success": False, "error": str(exc)}
        if str(target.get("item_type", "")).lower() != "warehouse":
            return {"success": False, "error": "Gold layer target must be a Fabric Warehouse. Configure it on the Connection page."}

        ddl = self._build_ddl(m)
        is_view = m.model_type.value in _VIEW_TYPES
        try:
            server = fabric.get_warehouse_sql_endpoint(conn, target)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": f"Could not resolve warehouse endpoint: {exc}"}
        try:
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) "
                    f"EXEC('CREATE SCHEMA [{m.schema_name}]')", m.schema_name,
                )
                cur.execute(f"DROP {'VIEW' if is_view else 'TABLE'} IF EXISTS [{m.schema_name}].[{m.name}]")
                for stmt in re.split(r";\s*(?=\n|$)", ddl):
                    stmt = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
                    if stmt:
                        cur.execute(stmt)
                cx.commit()
                cur.close()
            finally:
                cx.close()
            self._mark_deployed(model_id)
            kind = "View" if is_view else "Table"
            return {"success": True, "message": f"{kind} [{m.schema_name}].[{m.name}] deployed to the Gold Warehouse."}
        except Exception as exc:  # noqa: BLE001
            logger.error("Fabric Gold deploy failed: %s", exc)
            return {"success": False, "error": str(exc)}

    # ── Data preview ─────────────────────────────────────
    def preview_model(self, client_id: str, model_id: str, limit: int = 25) -> dict:
        m = self.get_model(model_id)
        if not m:
            return {"available": False, "message": "Model not found."}
        if is_demo(m):
            return demo.preview(m.schema_name, m.name, limit)
        if not m.is_deployed:
            return {"available": False, "message": "Deploy the model to the Gold Warehouse first."}
        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "gold")
            server = fabric.get_warehouse_sql_endpoint(conn, target)
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(f"SELECT TOP {int(limit)} * FROM [{m.schema_name}].[{m.name}]")
                cols = [d[0] for d in cur.description]
                rows = [[None if v is None else str(v) for v in r] for r in cur.fetchall()]
                cur.close()
            finally:
                cx.close()
            return {"available": True, "columns": cols, "rows": rows, "source": "Gold Warehouse"}
        except Exception as exc:  # noqa: BLE001
            return {"available": False, "message": f"Preview failed: {exc}"}

    # ── ER Diagram & Summary ─────────────────────────────
    def get_er_diagram(self) -> ERDiagramData:
        tables, relationships = [], []
        models = self.list_models()
        by_full = {f"{m.schema_name}.{m.name}".upper(): m for m in models}
        for m in models:
            tables.append({
                "id": m.model_id, "name": m.name, "full_name": f"{m.schema_name}.{m.name}",
                "type": m.model_type.value, "demo": is_demo(m),
                "columns": [{"name": c.name, "type": tsql_type(c.data_type, c.precision, c.scale),
                             "pk": c.is_primary_key, "fk": c.is_foreign_key, "nullable": c.nullable,
                             "agg": c.aggregation} for c in m.columns],
                "deployed": m.is_deployed,
            })
            for c in m.columns:  # Gold-to-Gold foreign keys
                ref = (c.fk_references or "").split(".")
                if c.is_foreign_key and len(ref) >= 3:
                    target = by_full.get(".".join(ref[:-1]).upper())
                    relationships.append({
                        "id": f"fk-{m.model_id}-{c.name}", "kind": "fk",
                        "from_id": m.model_id, "to_id": target.model_id if target else None,
                        "from_table": f"{m.schema_name}.{m.name}", "from_column": c.name,
                        "to_table": ".".join(ref[:-1]), "to_column": ref[-1],
                        "join_type": "FK", "cardinality": "many-to-one",
                    })
            for rel in m.relationships:  # joins used to build the model
                target = by_full.get(rel.to_table.upper())
                relationships.append({
                    "id": rel.relationship_id, "kind": "join", "model": m.name,
                    "from_id": m.model_id, "to_id": target.model_id if target else None,
                    "from_table": rel.from_table, "from_column": rel.from_column,
                    "to_table": rel.to_table, "to_column": rel.to_column,
                    "join_type": rel.join_type.value, "cardinality": rel.cardinality,
                })
        return ERDiagramData(tables=tables, relationships=relationships)

    def get_summary(self) -> ModelSummary:
        models = self.list_models()
        s = ModelSummary(total_models=len(models))
        for m in models:
            mt = m.model_type.value
            if mt == "fact":
                s.fact_tables += 1
            elif mt == "dimension":
                s.dimensions += 1
            elif mt == "aggregate":
                s.aggregates += 1
            elif mt in ("view", "materialized_view"):
                s.views += 1
            if m.is_deployed:
                s.deployed += 1
            else:
                s.not_deployed += 1
        return s

    # ── Test Cases ───────────────────────────────────────
    def list_test_cases(self, model_id: Optional[str] = None) -> list[TestCase]:
        _, tests = _load()
        cases = sorted(tests.values(), key=lambda t: t.created_at or "")
        if model_id:
            cases = [t for t in cases if t.model_id == model_id]
        return cases

    def create_test_case(self, req: CreateTestCaseRequest) -> TestCase:
        t = TestCase(
            test_id=uuid.uuid4().hex[:12], model_id=req.model_id, name=req.name, rule_type=req.rule_type,
            column_name=req.column_name, expected_value=req.expected_value,
            ref_table=req.ref_table, ref_column=req.ref_column, sql_expression=req.sql_expression,
            created_at=_now(),
        )
        with _STORE_LOCK:
            models, tests = _load()
            tests[t.test_id] = t
            _save(models, tests)
        return t

    def delete_test_case(self, test_id: str) -> bool:
        with _STORE_LOCK:
            models, tests = _load()
            if tests.pop(test_id, None) is None:
                return False
            _save(models, tests)
            return True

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

    @staticmethod
    def _judge(t: TestCase, result: int, desc: str) -> None:
        t.actual_result = str(result)
        if t.rule_type == TestRuleType.ROW_COUNT:
            raw = (t.expected_value or "").strip()
            expected = int(raw) if raw.lstrip("-").isdigit() else 0
            ok = result >= expected
            t.status = TestCaseStatus.PASS if ok else TestCaseStatus.FAIL
            t.message = (f"{desc}: {result} >= {expected}" if ok
                         else f"{desc}: {result} < expected minimum {expected}")
        else:
            t.status = TestCaseStatus.PASS if result == 0 else TestCaseStatus.FAIL
            t.message = f"{desc}: 0 (passed)" if result == 0 else f"{desc}: {result} failing row(s)"

    def _save_test(self, t: TestCase) -> TestCase:
        with _STORE_LOCK:
            models, tests = _load()
            if t.test_id in tests:
                tests[t.test_id] = t
                _save(models, tests)
        return t

    def run_test_case(self, client_id: str, test_id: str) -> TestCase:
        models, tests = _load()
        t = tests.get(test_id)
        if not t:
            raise ValueError("Test case not found")
        m = models.get(t.model_id)
        t.last_run_at = _now()
        if not m:
            t.status, t.message = TestCaseStatus.ERROR, "Gold model no longer exists."
            return self._save_test(t)
        if not m.is_deployed:
            where = "the demo sandbox" if is_demo(m) else "the Gold Warehouse"
            t.status, t.message = TestCaseStatus.ERROR, f"Model is not deployed to {where} yet."
            return self._save_test(t)

        sql, desc = self._test_case_sql(m, t)
        if is_demo(m):
            try:
                value = demo.scalar(sql)
                self._judge(t, int(value or 0), desc)
            except Exception as exc:  # noqa: BLE001
                t.status, t.message = TestCaseStatus.ERROR, f"Sandbox query failed: {exc}"
            return self._save_test(t)

        try:
            conn = self._fabric_conn(client_id)
            target = self._layer_target(client_id, "gold")
        except ValueError as exc:
            t.status, t.message = TestCaseStatus.ERROR, str(exc)
            return self._save_test(t)
        if str(target.get("item_type", "")).lower() != "warehouse":
            t.status, t.message = TestCaseStatus.ERROR, "Gold layer target must be a Fabric Warehouse."
            return self._save_test(t)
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
            self._judge(t, result, desc)
        except Exception as exc:  # noqa: BLE001
            logger.error("Test case run failed: %s", exc)
            t.status, t.message = TestCaseStatus.ERROR, str(exc)
        return self._save_test(t)

    def run_all_tests(self, client_id: str, model_id: Optional[str] = None) -> list[TestCase]:
        return [self.run_test_case(client_id, t.test_id) for t in self.list_test_cases(model_id)]

    # ── Demo ─────────────────────────────────────────────
    def _deploy_order(self, models: list[GoldTableModel]) -> list[GoldTableModel]:
        """Models whose sources are other models are built after them."""
        by_full = {f"{m.schema_name}.{m.name}".upper(): m for m in models}
        done, ordered = set(), []

        def visit(m, stack=()):
            if m.model_id in done or m.model_id in stack:
                return
            deps = [*m.source_tables, *[r.to_table for r in m.relationships]]
            for d in deps:
                dep = by_full.get(d.upper())
                if dep and dep.model_id != m.model_id:
                    visit(dep, (*stack, m.model_id))
            done.add(m.model_id)
            ordered.append(m)

        for m in models:
            visit(m)
        return ordered

    def remove_demo(self) -> dict:
        with _STORE_LOCK:
            models, tests = _load()
            demo_ids = {k for k, m in models.items() if is_demo(m)}
            models = {k: m for k, m in models.items() if k not in demo_ids}
            removed_tests = [k for k, t in tests.items() if t.model_id in demo_ids]
            tests = {k: t for k, t in tests.items() if t.model_id not in demo_ids}
            _save(models, tests)
        try:
            demo.sandbox_path().unlink(missing_ok=True)
        except OSError:
            pass
        return {"models_removed": len(demo_ids), "tests_removed": len(removed_tests)}

    def load_demo(self) -> dict:
        """(Re)create the demo star schema and its test cases. Real models are untouched."""
        self.remove_demo()
        created: dict[str, GoldTableModel] = {}
        for spec in demo.DEMO_MODELS:
            req = CreateModelRequest(schema_name=demo.DEMO_GOLD, tags={demo.DEMO_TAG: "true"},
                                     **{k: v for k, v in spec.items() if k != "schema_name"})
            created[spec["name"]] = self.create_model(req)
        tests = []
        for model_name, spec in demo.DEMO_TESTS:
            tests.append(self.create_test_case(CreateTestCaseRequest(model_id=created[model_name].model_id, **spec)))
        demo.reset_sandbox()
        return {"models": len(created), "test_cases": len(tests)}

    def run_demo(self, client_id: str) -> dict:
        """Build every demo model in the sandbox (dependency order), then run all demo tests."""
        demo_models = [m for m in self.list_models() if is_demo(m)]
        if not demo_models:
            self.load_demo()
            demo_models = [m for m in self.list_models() if is_demo(m)]
        demo.reset_sandbox()
        steps = []
        for m in self._deploy_order(demo_models):
            r = self.deploy_model(client_id, m.model_id)
            steps.append({"model": m.name, "type": m.model_type.value, "success": r["success"],
                          "rows": r.get("rows"), "message": r.get("message") or r.get("error")})
        ids = {m.model_id for m in demo_models}
        results = [self.run_test_case(client_id, t.test_id) for t in self.list_test_cases() if t.model_id in ids]
        counts = {s.value: 0 for s in TestCaseStatus}
        for t in results:
            counts[t.status.value] += 1
        return {"steps": steps, "tests": [t.model_dump(mode="json") for t in results], "test_counts": counts}

    def silver_preview(self, table: str, limit: int = 25) -> dict:
        if not table.upper().startswith(demo.DEMO_SILVER + "."):
            return {"available": False, "message": "Data preview is available for the demo sample tables."}
        return demo.silver_preview(table, limit)
