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
import time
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
from pydantic import ValidationError

from app.services import fabric_data_model_designer as designer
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
    for attempt in range(10):
        try:
            os.replace(tmp, p)
            return
        except PermissionError:  # Windows: a reader (or virus scanner) briefly holds the file
            if attempt == 9:
                raise
            time.sleep(0.05 * (attempt + 1))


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


# ── Validation helpers ───────────────────────────────────────────

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_TWO_PART = re.compile(r"^\[?[A-Za-z_][A-Za-z0-9_]*\]?\.\[?[A-Za-z_][A-Za-z0-9_ ]*\]?$")
_RESERVED = {
    "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "BEGIN", "BETWEEN", "BY", "CASE", "CHECK", "COLUMN",
    "CONSTRAINT", "CREATE", "CROSS", "CURRENT", "DATABASE", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP",
    "ELSE", "END", "EXEC", "EXISTS", "FOREIGN", "FROM", "FULL", "FUNCTION", "GROUP", "HAVING", "IN", "INDEX",
    "INNER", "INSERT", "INTO", "IS", "JOIN", "KEY", "LEFT", "LIKE", "NOT", "NULL", "OF", "ON", "OR", "ORDER",
    "OUTER", "PERCENT", "PRIMARY", "PROCEDURE", "REFERENCES", "RIGHT", "SELECT", "SET", "TABLE", "THEN", "TO",
    "TOP", "UNION", "UNIQUE", "UPDATE", "USER", "VALUES", "VIEW", "WHEN", "WHERE", "WITH",
}
_FORBIDDEN_SQL = re.compile(r";|--|/\*|\b(SELECT|INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|EXEC|EXECUTE|MERGE|TRUNCATE|GRANT)\b",
                            re.IGNORECASE)
_NUMERIC_TYPES = {"INTEGER", "INT", "BIGINT", "DECIMAL", "NUMBER", "NUMERIC", "FLOAT", "DOUBLE", "REAL"}


def _balanced(expr: str) -> bool:
    depth, quote = 0, False
    for ch in expr:
        if ch == "'":
            quote = not quote
        elif not quote and ch == "(":
            depth += 1
        elif not quote and ch == ")":
            depth -= 1
            if depth < 0:
                return False
    return depth == 0 and not quote


def _check_expression_problem(expr: str, columns: list[str]) -> Optional[str]:
    """Why a CHECK expression is unusable, or None. CHECKs run as `WHERE NOT (<expr>)`."""
    e = (expr or "").strip()
    if not e:
        return "empty expression."
    if _FORBIDDEN_SQL.search(e):
        return "only a boolean condition is allowed (no statements, ';' or comments)."
    if not _balanced(e):
        return "unbalanced parentheses or quotes."
    refs = re.findall(r"\[([^\]]+)\]", e)
    if not refs:
        return "reference the column in brackets, e.g. [QUANTITY] >= 0."
    unknown = [r for r in refs if r not in columns]
    if unknown:
        return f"unknown column(s): {', '.join(unknown)}."
    if not re.search(r"(<>|!=|<=|>=|=|<|>|\bIN\b|\bBETWEEN\b|\bLIKE\b|\bIS\b)", e, re.IGNORECASE):
        return "must be a comparison, e.g. [QUANTITY] >= 0 or [STATUS] IN ('A','B')."
    return None


def _default_problem(value: str, data_type: str) -> Optional[str]:
    v = str(value).strip()
    if _FORBIDDEN_SQL.search(v) or not _balanced(v):
        return "must be a literal or a simple function such as GETDATE()."
    if v.upper() in ("NULL",):
        return None
    if data_type in _NUMERIC_TYPES and not re.fullmatch(r"-?\d+(\.\d+)?", v):
        return f"'{v}' is not a number."
    if data_type == "BOOLEAN" and v not in ("0", "1"):
        return "use 0 or 1 for a BOOLEAN default."
    if data_type in ("VARCHAR", "STRING", "TEXT", "CHAR", "DATE") and not (v.startswith("'") and v.endswith("'")) \
            and not re.fullmatch(r"[A-Za-z_]+\(\)", v):
        return "quote text and date defaults, e.g. 'Unknown'."
    return None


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
    def get_catalog(self, client_id: str, include_demo: bool = False) -> CatalogResponse:
        """Browse the SILVER Lakehouse — the source layer for Gold models.
        Demo sample tables are listed too while the demo is loaded (or when asked)."""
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
        if include_demo or self._has_demo():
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
            elif col.default_value not in (None, ""):
                # Fabric Warehouse has no DEFAULT constraints: apply the default in the load.
                value = f"COALESCE({value}, {col.default_value})"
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

    @staticmethod
    def _constraint_name(prefix: str, *parts: str) -> str:
        return re.sub(r"[^0-9A-Za-z_]", "_", "_".join((prefix, *parts)))[:128]

    def _ddl_parts(self, m: GoldTableModel) -> tuple[str, list[tuple[str, str]], list[str]]:
        """(CREATE statement, [(kind, constraint statement)], comment notes).

        Fabric Warehouse supports PRIMARY KEY / UNIQUE / FOREIGN KEY only as
        NOT ENFORCED constraints, and has no CHECK or DEFAULT. CHECK and UNIQUE
        are verified by data-quality tests; DEFAULT is applied in the load."""
        if m.model_type.value in _VIEW_TYPES:
            if not m.source_tables or not m.columns:
                return f"-- Add source tables and columns to generate the view [{m.schema_name}].[{m.name}]", [], []
            return f"CREATE VIEW [{m.schema_name}].[{m.name}] AS\n{self._select_sql(m)};", [], []
        fq = f"[{m.schema_name}].[{m.name}]"
        col_lines, notes, cons = [], [], []
        pk_cols = [c.name for c in m.columns if c.is_primary_key]
        for col in m.columns:
            s = f"  [{col.name}] {tsql_type(col.data_type, col.precision, col.scale)}"
            if not col.nullable or col.is_primary_key:
                s += " NOT NULL"
            col_lines.append(s)
            if col.default_value not in (None, ""):
                notes.append(f"-- DEFAULT {col.default_value} for [{col.name}] is applied in the load (COALESCE).")
            if col.check_constraint:
                notes.append(f"-- CHECK ({col.check_constraint}) is verified by a data-quality test "
                             "(Fabric Warehouse has no CHECK constraints).")
        create = f"CREATE TABLE {fq} (\n" + ",\n".join(col_lines) + "\n);"
        if pk_cols:
            cons.append(("pk", f"ALTER TABLE {fq} ADD CONSTRAINT [{self._constraint_name('PK', m.name)}] "
                               f"PRIMARY KEY NONCLUSTERED ({', '.join(f'[{c}]' for c in pk_cols)}) NOT ENFORCED;"))
        for col in m.columns:
            if col.is_unique and not (col.is_primary_key and len(pk_cols) == 1):
                cons.append(("unique", f"ALTER TABLE {fq} ADD CONSTRAINT [{self._constraint_name('UQ', m.name, col.name)}] "
                                       f"UNIQUE NONCLUSTERED ([{col.name}]) NOT ENFORCED;"))
        for col in m.columns:
            ref = (col.fk_references or "").split(".")
            if col.is_foreign_key and len(ref) >= 3:
                cons.append(("fk", f"ALTER TABLE {fq} ADD CONSTRAINT [{self._constraint_name('FK', m.name, col.name)}] "
                                   f"FOREIGN KEY ([{col.name}]) REFERENCES [{ref[-3]}].[{ref[-2]}] ([{ref[-1]}]) NOT ENFORCED;"))
        return create, cons, notes

    def _build_ddl(self, m: GoldTableModel, constraints: bool = True) -> str:
        create, cons, notes = self._ddl_parts(m)
        out = create
        if constraints and cons:
            out += "\n\n-- Constraints (NOT ENFORCED: used by the query optimizer and semantic models)\n"
            out += "\n".join(stmt for _, stmt in cons)
        if notes:
            out += "\n\n" + "\n".join(notes)
        return out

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
        mt = m.model_type.value
        is_view = mt in _VIEW_TYPES
        if not _IDENT.match(m.name or ""):
            add("error", f"Model name '{m.name}' is not a valid identifier (letters, digits, _; max 128; not starting with a digit).")
        if not _IDENT.match(m.schema_name or ""):
            add("error", f"Schema '{m.schema_name}' is not a valid identifier.")
        if not m.columns:
            add("error", "No columns defined.")
        upper = [n.upper() for n in names]
        dupes = sorted({n for n in upper if upper.count(n) > 1})
        if dupes:
            add("error", f"Duplicate column names (case-insensitive): {', '.join(dupes)}.")
        if len(m.columns) > 1024:
            add("error", "A Fabric Warehouse table can have at most 1024 columns.")
        if not m.source_tables:
            add("error", "No source table.")
        for st in m.source_tables:
            if not _TWO_PART.match(st):
                add("error", f"Source table '{st}' must be SCHEMA.TABLE.")
        for c in m.columns:
            label = f"[{c.name}]"
            if not _IDENT.match(c.name or ""):
                add("error", f"Column name '{c.name}' is not a valid identifier.")
            elif c.name.upper() in _RESERVED:
                add("warning", f"{label} is a T-SQL reserved word; it works bracket-quoted but is awkward to query.")
            dt = (c.data_type or "").upper()
            if dt in ("DECIMAL", "NUMBER", "NUMERIC"):
                p = c.precision or (38 if dt == "NUMBER" else 18)
                s = c.scale if c.scale is not None else (0 if dt == "NUMBER" else 2)
                if not 1 <= p <= 38:
                    add("error", f"{label}: DECIMAL precision must be 1-38 (got {p}).")
                if not 0 <= s <= p:
                    add("error", f"{label}: DECIMAL scale must be between 0 and the precision (got {s}).")
            if dt in ("VARCHAR", "STRING", "TEXT", "CHAR") and c.precision is not None and not 1 <= c.precision <= 8000:
                add("error", f"{label}: VARCHAR length must be 1-8000 (got {c.precision}).")
            if c.is_primary_key and c.aggregation:
                add("error", f"{label}: a primary key column cannot be aggregated.")
            if is_view and (c.is_primary_key or c.is_unique or c.check_constraint):
                add("warning", f"{label}: constraints are ignored on views.")
            if c.check_constraint:
                err = _check_expression_problem(c.check_constraint, names)
                if err:
                    add("error", f"{label} CHECK: {err}")
            if c.default_value not in (None, ""):
                err = _default_problem(c.default_value, dt)
                if err:
                    add("error", f"{label} DEFAULT: {err}")
                if c.aggregation:
                    add("warning", f"{label}: DEFAULT is ignored for aggregated columns.")
            if c.source_expression and re.search(r";|--|/\*", c.source_expression):
                add("error", f"{label}: the source expression may not contain ';' or comments.")
            if not c.source_expression and not is_view:
                add("warning", f"{label} has no source expression - it is loaded as [{c.name}] from the source.")
        for g in m.group_by_columns:
            if g not in names:
                add("error", f"GROUP BY column [{g}] is not a column of the model.")
        if mt == "fact" and not any(c.is_primary_key for c in m.columns):
            add("warning", "Fact has no primary key - duplicates cannot be detected.")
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
                    continue
                tcol = next((tc for tc in target.columns if tc.name == ref[-1]), None)
                if not tcol:
                    add("error", f"[{c.name}] references missing column {c.fk_references}.")
                    continue
                if not (tcol.is_primary_key or tcol.is_unique):
                    add("error", f"[{c.name}] references {c.fk_references}, which is not a primary key or UNIQUE "
                                 "column (Fabric requires one for a FOREIGN KEY).")
                if tsql_type(c.data_type, c.precision, c.scale).split("(")[0] != \
                        tsql_type(tcol.data_type, tcol.precision, tcol.scale).split("(")[0]:
                    add("warning", f"[{c.name}] type {tsql_type(c.data_type, c.precision, c.scale)} differs from "
                                   f"{c.fk_references} ({tsql_type(tcol.data_type, tcol.precision, tcol.scale)}).")
        if not issues:
            add("ok", "Looks good.")
        return issues

    def validate_all(self) -> dict[str, list[dict]]:
        models = self.list_models()
        return {m.model_id: self.validate_model(m, models) for m in models}

    # ── Deploy ───────────────────────────────────────────
    def _deploy_demo(self, m: GoldTableModel) -> dict:
        # SQLite has no ALTER TABLE ... ADD CONSTRAINT; the constraints are covered by tests.
        ddl, dml = self._build_ddl(m, constraints=False), self._build_dml(m)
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

        create, cons, _ = self._ddl_parts(m)
        is_view = m.model_type.value in _VIEW_TYPES
        try:
            server = fabric.get_warehouse_sql_endpoint(conn, target)
        except Exception as exc:  # noqa: BLE001
            return {"success": False, "error": f"Could not resolve warehouse endpoint: {exc}"}
        warnings: list[str] = []
        try:
            cx = fabric._warehouse_pyodbc_connect(conn, server, conn.warehouse)  # noqa: SLF001
            try:
                cur = cx.cursor()
                cur.execute(
                    "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ?) "
                    f"EXEC('CREATE SCHEMA [{m.schema_name}]')", m.schema_name,
                )
                if not is_view:
                    # Foreign keys from other tables block DROP TABLE: drop them first.
                    cur.execute(
                        "SELECT QUOTENAME(SCHEMA_NAME(t.schema_id)) + '.' + QUOTENAME(t.name), QUOTENAME(fk.name), t.name "
                        "FROM sys.foreign_keys fk JOIN sys.tables t ON t.object_id = fk.parent_object_id "
                        "WHERE fk.referenced_object_id = OBJECT_ID(?)", f"[{m.schema_name}].[{m.name}]")
                    for parent, fk_name, parent_name in cur.fetchall():
                        cur.execute(f"ALTER TABLE {parent} DROP CONSTRAINT {fk_name}")
                        warnings.append(f"Dropped foreign key {fk_name} on {parent_name}; redeploy {parent_name} to restore it.")
                cur.execute(f"DROP {'VIEW' if is_view else 'TABLE'} IF EXISTS [{m.schema_name}].[{m.name}]")
                cur.execute(create.rstrip().rstrip(";"))
                for kind, stmt in cons:
                    if kind != "fk":
                        cur.execute(stmt.rstrip(";"))
                cx.commit()
                # Each FK in its own transaction: one whose parent isn't deployed yet must not undo the table.
                for kind, stmt in cons:
                    if kind != "fk":
                        continue
                    try:
                        cur.execute(stmt.rstrip(";"))
                        cx.commit()
                    except Exception as exc:  # noqa: BLE001
                        cx.rollback()
                        warnings.append(f"Foreign key skipped ({exc}). Deploy the referenced table first, then redeploy.")
                cur.close()
            finally:
                cx.close()
            self._mark_deployed(model_id)
            kind = "View" if is_view else "Table"
            msg = f"{kind} [{m.schema_name}].[{m.name}] deployed to the Gold Warehouse"
            msg += f" with {len(cons)} constraint(s)." if cons else "."
            return {"success": True, "message": msg + (" " + " ".join(warnings) if warnings else ""),
                    "warnings": warnings}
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
        return self._er(self.list_models())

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

    # ── AI Design Studio ─────────────────────────────────
    def _profile_sources(self, client_id: str, tables: list[str], sample_rows: int = 5000) -> list[designer.TableProfile]:
        is_demo_src = [t.upper().startswith(demo.DEMO_SILVER + ".") for t in tables]
        if any(is_demo_src) and not all(is_demo_src):
            raise ValueError("Design from either the demo sample tables or your own Silver tables, not both.")
        profiles = []
        if all(is_demo_src):
            for t in tables:
                short = t.split(".", 1)[1]
                spec = demo.SILVER_TABLES.get(short)
                if not spec:
                    raise ValueError(f"Unknown demo table '{t}'.")
                names = [c for c, _ in spec["columns"]]
                rows = [dict(zip(names, r)) for r in spec["rows"]]
                profiles.append(designer.profile_table(f"{demo.DEMO_SILVER}.{short}", spec["columns"], rows))
            return profiles
        conn = self._fabric_conn(client_id)
        target = self._layer_target(client_id, "silver")
        for t in tables:
            name = t.split(".", 1)[1] if "." in t else t
            got = fabric.read_delta_sample(conn, target, name, sample_rows)
            if not got.get("success"):
                raise ValueError(f"Could not read Silver table '{name}': {got.get('message')}")
            cols = list(zip(got["columns"], got["column_types"]))
            profiles.append(designer.profile_table(f"SILVER.{name}", cols, got["rows"], got["num_rows"]))
        return profiles

    def suggest_design(self, client_id: str, tables: list[str], style: str = "auto", schema: str = "GOLD",
                       include_date_dim: bool = True, include_aggregate: bool = True) -> dict:
        tables = [t.strip() for t in tables if t and t.strip()]
        if not tables:
            raise ValueError("Select at least one Silver table.")
        if len(set(t.upper() for t in tables)) != len(tables):
            raise ValueError("The same table was selected twice.")
        if style not in ("auto", "star", "snowflake"):
            raise ValueError("Style must be auto, star or snowflake.")
        demo_src = all(t.upper().startswith(demo.DEMO_SILVER + ".") for t in tables)
        schema = demo.DEMO_AI_GOLD if demo_src else (schema or "GOLD").strip().upper()
        if not _IDENT.match(schema):
            raise ValueError(f"Schema '{schema}' is not a valid identifier.")
        profiles = self._profile_sources(client_id, tables)
        result = designer.design(profiles, style=style, schema=schema,
                                 include_date_dim=include_date_dim, include_aggregate=include_aggregate)
        for m in result["models"]:
            m["tags"] = {"ai_design": "true", **({demo.DEMO_TAG: "true"} if demo_src else {})}
        result["sandbox"] = demo_src
        result["validation"] = self.validate_design(result["models"])
        result["test_count"] = sum(len(designer.constraint_tests(m)) for m in result["models"])
        return result

    def _er(self, models: list[GoldTableModel]) -> ERDiagramData:
        tables, relationships = [], []
        by_full = {f"{m.schema_name}.{m.name}".upper(): m for m in models}
        for m in models:
            tables.append({
                "id": m.model_id, "name": m.name, "full_name": f"{m.schema_name}.{m.name}",
                "type": m.model_type.value, "demo": is_demo(m), "description": m.description,
                "is_date": m.name.upper() in ("DIM_DATE", "DIM_CALENDAR"),
                "columns": [{"name": c.name, "type": tsql_type(c.data_type, c.precision, c.scale),
                             "pk": c.is_primary_key, "fk": c.is_foreign_key, "nullable": c.nullable,
                             "agg": c.aggregation, "unique": c.is_unique, "check": bool(c.check_constraint),
                             "ref": c.fk_references or "", "desc": c.description}
                            for c in m.columns],
                "deployed": m.is_deployed,
            })
            for c in m.columns:  # Gold-to-Gold foreign keys
                ref = (c.fk_references or "").split(".")
                if c.is_foreign_key and len(ref) >= 3:
                    target = by_full.get(".".join(ref[:-1]).upper())
                    card = c.fk_cardinality or ("one-to-one" if (c.is_primary_key or c.is_unique) else "many-to-one")
                    relationships.append({
                        "id": f"fk-{m.model_id}-{c.name}", "kind": "fk",
                        "from_id": m.model_id, "to_id": target.model_id if target else None,
                        "from_table": f"{m.schema_name}.{m.name}", "from_column": c.name,
                        "to_table": ".".join(ref[:-1]), "to_column": ref[-1],
                        "join_type": "FK", "cardinality": card,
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

    def _build_design_models(self, models: list[dict]) -> tuple[list[Optional[GoldTableModel]], list[list[dict]]]:
        built, issues = [], []
        for i, raw in enumerate(models):
            try:
                req = CreateModelRequest(**{k: v for k, v in (raw or {}).items() if not k.startswith("_")})
                rels = [RelationshipDef(**{**r.model_dump(), "relationship_id": r.relationship_id or f"d{i}-{j}"})
                        for j, r in enumerate(req.relationships)]
                built.append(GoldTableModel(model_id=f"design-{i}", **{**req.model_dump(), "relationships": rels}))
                issues.append([])
            except ValidationError as exc:
                err = exc.errors()[0]
                where = ".".join(str(x) for x in err.get("loc", ()))
                built.append(None)
                issues.append([{"level": "error", "message": f"Invalid definition ({where}): {err.get('msg')}"}])
        return built, issues

    def validate_design(self, models: list[dict], replace: bool = False) -> dict:
        built, issues = self._build_design_models(models)
        ok_models = [m for m in built if m]
        full = [f"{m.schema_name}.{m.name}".upper() if m else None for m in built]
        existing = {f"{m.schema_name}.{m.name}".upper(): m for m in self.list_models()}
        pool = ok_models + [m for k, m in existing.items() if k not in full]
        for i, m in enumerate(built):
            if not m:
                continue
            lst = [x for x in self.validate_model(m, pool) if x["level"] != "ok"]
            if full.count(full[i]) > 1:
                lst.insert(0, {"level": "error", "message": f"{m.schema_name}.{m.name} appears more than once in the design."})
            if full[i] in existing:
                if replace:
                    lst.append({"level": "warning", "message": "Replaces the existing model with this name (its tests are recreated)."})
                else:
                    lst.insert(0, {"level": "error", "message": f"{m.schema_name}.{m.name} already exists - rename it "
                                                                "or tick 'Replace existing models'."})
            for st in m.source_tables:
                if st.upper().split(".")[0] == m.schema_name.upper() and st.upper() not in full and st.upper() not in existing:
                    lst.append({"level": "error", "message": f"Source {st} is a Gold model that is not in the design."})
            issues[i] += lst
        errors = sum(1 for lst in issues for x in lst if x["level"] == "error")
        warnings = sum(1 for lst in issues for x in lst if x["level"] == "warning")
        return {"valid": errors == 0, "errors": errors, "warnings": warnings, "issues": issues,
                "er": self._er(ok_models).model_dump(), "script": self.design_script(ok_models)}

    def design_script(self, models: list[GoldTableModel]) -> str:
        """One T-SQL script for the whole design, in dependency order: every CREATE,
        then every load, then the NOT ENFORCED constraints (so foreign keys never
        point at a table that does not exist yet)."""
        if not models:
            return ""
        rank = {"dimension": 0, "fact": 1, "aggregate": 2}
        models = sorted(models, key=lambda m: rank.get(m.model_type.value, 3))
        try:
            ordered = self._deploy_order(models)
        except Exception:  # noqa: BLE001 - a cycle in a half-edited design: keep the given order
            ordered = list(models)
        schemas = sorted({m.schema_name for m in ordered})
        out = ["-- Gold-layer model generated by Insight Migration Studio (AI Design Studio)",
               "-- Target: Fabric Warehouse. Constraints are NOT ENFORCED; data-quality tests verify them.", ""]
        for s in schemas:
            out.append(f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{s}') EXEC('CREATE SCHEMA [{s}]');")
        out.append("")
        all_cons = []
        for m in ordered:
            create, cons, notes = self._ddl_parts(m)
            out += [f"-- ── {m.model_type.value.replace('_', ' ').upper()}: [{m.schema_name}].[{m.name}] ──",
                    *(["-- " + m.description] if m.description else []), create, *notes, ""]
            all_cons += cons
        out.append("-- ── Load ──")
        for m in ordered:
            if m.model_type.value not in _VIEW_TYPES:
                out += [self._build_dml(m), ""]
        if all_cons:
            out.append("-- ── Keys and relationships (NOT ENFORCED) ──")
            order = {"pk": 0, "unique": 1, "fk": 2}
            out += [stmt for _, stmt in sorted(all_cons, key=lambda x: order.get(x[0], 3))]
        return "\n".join(out).rstrip() + "\n"

    def apply_design(self, models: list[dict], replace: bool = False, create_tests: bool = True) -> dict:
        v = self.validate_design(models, replace)
        if not v["valid"]:
            return {"success": False, "validation": v,
                    "error": f"The design has {v['errors']} error(s). Fix them before creating the models."}
        built, _ = self._build_design_models(models)
        existing = {f"{m.schema_name}.{m.name}".upper(): m for m in self.list_models()}
        for m in built:
            old = existing.get(f"{m.schema_name}.{m.name}".upper())
            if old and replace:
                self.delete_model(old.model_id)
        created, n_tests = [], 0
        for m in self._deploy_order(built):
            tags = {**(m.tags or {}), "ai_design": "true"}
            req = CreateModelRequest(**{**m.model_dump(include=set(CreateModelRequest.model_fields)), "tags": tags})
            new = self.create_model(req)
            created.append({"model_id": new.model_id, "name": new.name, "schema": new.schema_name})
            if create_tests:
                for spec in designer.constraint_tests(new.model_dump(mode="json")):
                    self.create_test_case(CreateTestCaseRequest(model_id=new.model_id, **spec))
                    n_tests += 1
        return {"success": True, "models": created, "tests_created": n_tests, "validation": v}

    def tests_from_constraints(self, model_id: str) -> list[TestCase]:
        m = self.get_model(model_id)
        if not m:
            raise ValueError("Model not found")
        have = {t.name for t in self.list_test_cases(model_id)}
        out = []
        for spec in designer.constraint_tests(m.model_dump(mode="json")):
            if spec["name"] not in have:
                out.append(self.create_test_case(CreateTestCaseRequest(model_id=model_id, **spec)))
        return out
