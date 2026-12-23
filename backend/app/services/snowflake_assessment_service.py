"""Snowflake → Fabric assessment service.

Mirrors the SQL Server → Snowflake AssessmentService but for a Snowflake
SOURCE analysed for compatibility with a Microsoft FABRIC target. Returns
the same ``AssessmentReport`` model so the existing Excel exporter and UI
renderers are reused unchanged.

Cost-aware: opens ONE Snowflake connection per run and discovers everything
from INFORMATION_SCHEMA / SHOW (cloud-services metadata, no warehouse
scans; row counts come from INFORMATION_SCHEMA.TABLES.ROW_COUNT — free).
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine import snowflake_source_connector as sfsrc
from app.models.assessment_model import (
    AssessmentReport, TableAssessment, ObjectAssessment, ObjectSummary,
    UnsupportedFeature, Severity, PIColumnSuggestion,
)
from app.models.source_model import SourceType
from app.services.client_service import ClientService

logger = logging.getLogger(__name__)

# Module cache keyed by "client:source" (mirrors AssessmentService._reports)
_reports: dict[str, AssessmentReport] = {}

# Snowflake types that don't map 1:1 to Fabric Delta/Warehouse.
_FABRIC_TYPE_ISSUES = {
    "variant": (Severity.WARNING, "Semi-structured VARIANT → serialised to JSON STRING in Fabric Delta."),
    "object":  (Severity.WARNING, "Semi-structured OBJECT → serialised to JSON STRING (or MAP) in Fabric."),
    "array":   (Severity.WARNING, "Semi-structured ARRAY → serialised to JSON STRING (or ARRAY) in Fabric."),
    "geography": (Severity.WARNING, "GEOGRAPHY has no native Fabric type → stored as WKT/GeoJSON STRING."),
    "geometry":  (Severity.WARNING, "GEOMETRY has no native Fabric type → stored as WKT STRING."),
    "time":    (Severity.INFO, "Snowflake TIME has no Delta equivalent → stored as STRING (HH:MM:SS)."),
    "timestamp_tz":  (Severity.INFO, "TIMESTAMP_TZ normalised to UTC TIMESTAMP in Fabric Delta."),
    "timestamp_ltz": (Severity.INFO, "TIMESTAMP_LTZ normalised to UTC TIMESTAMP in Fabric Delta."),
}

# Compact PI/PII column-name patterns (normalised, no separators).
_PI_PATTERNS = {
    "ssn": "Social Security Number", "socialsecurity": "Social Security Number",
    "taxid": "Tax ID", "tin": "Tax ID", "passport": "Passport Number",
    "nationalid": "National ID", "aadhaar": "National ID", "pan": "National ID",
    "email": "Email Address", "emailaddress": "Email Address",
    "phone": "Phone Number", "mobile": "Phone Number", "phonenumber": "Phone Number",
    "firstname": "Personal Name", "lastname": "Personal Name", "fullname": "Personal Name",
    "middlename": "Personal Name", "surname": "Personal Name", "maidenname": "Personal Name",
    "dob": "Date of Birth", "dateofbirth": "Date of Birth", "birthdate": "Date of Birth",
    "address": "Physical Address", "street": "Physical Address", "city": "Physical Address",
    "zip": "Physical Address", "zipcode": "Physical Address", "postalcode": "Physical Address",
    "salary": "Financial - Salary", "wage": "Financial - Salary", "compensation": "Financial - Salary",
    "bankaccount": "Financial - Bank", "accountnumber": "Financial - Bank", "iban": "Financial - Bank",
    "routingnumber": "Financial - Bank", "creditcard": "Credit Card", "cardnumber": "Credit Card",
    "cvv": "Credit Card", "ccnumber": "Credit Card", "password": "Credential", "pwd": "Credential",
    "secret": "Credential", "token": "Credential", "apikey": "Credential",
    "ipaddress": "IP Address", "gender": "Demographic", "race": "Demographic",
    "ethnicity": "Demographic", "religion": "Demographic", "maritalstatus": "Demographic",
}


def _norm(name: str) -> str:
    return name.lower().replace("_", "").replace("-", "").replace(" ", "")


def _object_readiness(issues: list[UnsupportedFeature]) -> str:
    sev = {i.severity for i in issues}
    if Severity.BLOCKER in sev or Severity.ERROR in sev:
        return "blocked"
    if Severity.WARNING in sev:
        return "needs_review"
    return "ready"


def _summary(score: float) -> str:
    if score >= 90:
        return "Excellent – migration to Fabric is straightforward"
    if score >= 70:
        return "Good – minor items need review"
    if score >= 50:
        return "Fair – several items require manual attention"
    return "Poor – significant blockers exist"


class SnowflakeAssessmentService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    # ── connection resolution ────────────────────────────
    def _source(self, client_id: str, source_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
        if not src:
            src = next((s for s in cfg.sources if s.connection.source_type == SourceType.SNOWFLAKE), None)
        if not src:
            raise ValueError("No Snowflake source configured. Set it up on the Connection page.")
        return src.connection

    @staticmethod
    def _rows_as_dicts(cur):
        cols = [d[0].upper() for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    # ── main ─────────────────────────────────────────────
    def run_assessment(self, client_id: str, source_id: str, database: Optional[str] = None) -> AssessmentReport:
        conn = self._source(client_id, source_id)
        db = (database or conn.database or "").strip()
        if not db:
            raise ValueError("Select a Snowflake database to assess.")

        c = sfsrc.get_snowflake_source_connection(conn)
        try:
            cur = c.cursor()

            # ── Tables (row_count + bytes from metadata, no warehouse scan) ──
            cur.execute(
                f'SELECT TABLE_SCHEMA, TABLE_NAME, COALESCE(ROW_COUNT,0), COALESCE(BYTES,0) '
                f'FROM "{db}".INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = \'BASE TABLE\' '
                f"AND TABLE_SCHEMA <> 'INFORMATION_SCHEMA' ORDER BY TABLE_SCHEMA, TABLE_NAME"
            )
            table_rows = cur.fetchall()

            # ── All columns for the DB in ONE query (grouped in Python) ──
            cur.execute(
                f'SELECT TABLE_SCHEMA, TABLE_NAME, COLUMN_NAME, DATA_TYPE, IS_IDENTITY '
                f'FROM "{db}".INFORMATION_SCHEMA.COLUMNS '
                f"WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA' ORDER BY TABLE_SCHEMA, TABLE_NAME, ORDINAL_POSITION"
            )
            cols_by_table: dict[tuple, list] = {}
            for sch, tbl, col, dtype, is_ident in cur.fetchall():
                cols_by_table.setdefault((sch, tbl), []).append(
                    {"name": col, "type": (dtype or "").lower(), "identity": (is_ident == "YES")}
                )

            # ── Primary keys (one SHOW for the whole DB) ──
            pk_by_table: dict[tuple, list] = {}
            try:
                cur.execute(f'SHOW PRIMARY KEYS IN DATABASE "{db}"')
                for r in self._rows_as_dicts(cur):
                    key = (r.get("SCHEMA_NAME"), r.get("TABLE_NAME"))
                    pk_by_table.setdefault(key, []).append((r.get("KEY_SEQUENCE") or 0, r.get("COLUMN_NAME")))
            except Exception as exc:  # noqa: BLE001
                logger.info("SHOW PRIMARY KEYS unavailable: %s", exc)

            tables: list[TableAssessment] = []
            for sch, tbl, rowcount, nbytes in table_rows:
                cols = cols_by_table.get((sch, tbl), [])
                issues: list[UnsupportedFeature] = []
                unsupported_types: list[str] = []
                pi_sugs: list[PIColumnSuggestion] = []
                has_identity = False
                for col in cols:
                    base = col["type"].split("(")[0].strip()
                    if base in _FABRIC_TYPE_ISSUES:
                        sev, desc = _FABRIC_TYPE_ISSUES[base]
                        unsupported_types.append(col["type"])
                        issues.append(UnsupportedFeature(
                            feature_name=f"Type: {base}", source_object=f"{sch}.{tbl}.{col['name']}",
                            severity=sev, description=desc,
                            recommendation="Handled automatically by the Conversion type-mapping; verify downstream consumers.",
                        ))
                    if col["identity"]:
                        has_identity = True
                    reason = _PI_PATTERNS.get(_norm(col["name"]))
                    if reason:
                        pi_sugs.append(PIColumnSuggestion(column_name=col["name"], reason=reason, accepted=True))
                if has_identity:
                    issues.append(UnsupportedFeature(
                        feature_name="Identity column", source_object=f"{sch}.{tbl}",
                        severity=Severity.INFO, description="Snowflake identity/AUTOINCREMENT column.",
                        recommendation="Use a Fabric identity/GENERATED column or surrogate key.",
                    ))
                pk = [c for _, c in sorted(pk_by_table.get((sch, tbl), []))]
                tables.append(TableAssessment(
                    schema_name=sch, table_name=tbl, row_count=int(rowcount),
                    size_mb=round(int(nbytes) / 1024 / 1024, 2), column_count=len(cols),
                    has_identity=has_identity, pk_columns=pk,
                    pi_columns=[p.column_name for p in pi_sugs], pi_suggestions=pi_sugs,
                    columns=[c["name"] for c in cols],
                    unsupported_types=unsupported_types, unsupported_features=issues,
                    readiness=_object_readiness(issues),
                ))

            objects: list[ObjectAssessment] = []
            summary = ObjectSummary()

            def _add_objs(query, otype, sev, desc, reco, complexity="low"):
                try:
                    cur.execute(query)
                    rows = cur.fetchall()
                except Exception as exc:  # noqa: BLE001
                    logger.info("%s discovery skipped: %s", otype, exc)
                    return 0
                n = 0
                for sch, name in rows:
                    iss = [UnsupportedFeature(feature_name=otype.title(), source_object=f"{sch}.{name}",
                                              severity=sev, description=desc, recommendation=reco)] if sev else []
                    objects.append(ObjectAssessment(
                        object_type=otype, schema_name=sch, object_name=name,
                        complexity=complexity, issues=iss, readiness=_object_readiness(iss)))
                    n += 1
                return n

            summary.views = _add_objs(
                f'SELECT TABLE_SCHEMA, TABLE_NAME FROM "{db}".INFORMATION_SCHEMA.VIEWS '
                f"WHERE TABLE_SCHEMA <> 'INFORMATION_SCHEMA'",
                "VIEW", Severity.WARNING,
                "View definition must be validated/rewritten for the Fabric SQL dialect.",
                "Recreate as a Fabric Lakehouse/Warehouse view or a Silver transformation.", "medium")

            summary.procedures = _add_objs(
                f'SELECT PROCEDURE_SCHEMA, PROCEDURE_NAME FROM "{db}".INFORMATION_SCHEMA.PROCEDURES '
                f"WHERE PROCEDURE_SCHEMA <> 'INFORMATION_SCHEMA'",
                "PROCEDURE", Severity.ERROR,
                "Snowflake stored procedure (SQL/JavaScript/Python) is not auto-convertible to Fabric.",
                "Re-implement as a Fabric notebook (PySpark) or Warehouse T-SQL stored procedure.", "high")

            summary.functions = _add_objs(
                f'SELECT FUNCTION_SCHEMA, FUNCTION_NAME FROM "{db}".INFORMATION_SCHEMA.FUNCTIONS '
                f"WHERE FUNCTION_SCHEMA <> 'INFORMATION_SCHEMA'",
                "FUNCTION", Severity.WARNING,
                "Snowflake UDF must be rewritten for Fabric (Spark SQL / T-SQL).",
                "Port the function logic to a Fabric notebook UDF or T-SQL function.", "medium")

            summary.sequences = _add_objs(
                f'SELECT SEQUENCE_SCHEMA, SEQUENCE_NAME FROM "{db}".INFORMATION_SCHEMA.SEQUENCES '
                f"WHERE SEQUENCE_SCHEMA <> 'INFORMATION_SCHEMA'",
                "SEQUENCE", Severity.INFO,
                "Snowflake sequence.", "Use a Fabric identity/GENERATED column for sequence behaviour.")

            # Streams / Tasks via SHOW (folded into "Other")
            def _add_show(show_sql, otype, desc, reco):
                try:
                    cur.execute(show_sql)
                    rows = self._rows_as_dicts(cur)
                except Exception as exc:  # noqa: BLE001
                    logger.info("%s discovery skipped: %s", otype, exc)
                    return 0
                for r in rows:
                    sch = r.get("SCHEMA_NAME") or ""
                    name = r.get("NAME") or ""
                    iss = [UnsupportedFeature(feature_name=otype.title(), source_object=f"{sch}.{name}",
                                              severity=Severity.WARNING, description=desc, recommendation=reco)]
                    objects.append(ObjectAssessment(object_type=otype, schema_name=sch, object_name=name,
                                                    complexity="medium", issues=iss, readiness="needs_review"))
                return len(rows)

            summary.streams = _add_show(
                f'SHOW STREAMS IN DATABASE "{db}"', "STREAM",
                "Snowflake Stream (CDC) has no direct Fabric equivalent.",
                "Rebuild change capture as a Fabric pipeline / Dataflow incremental (watermark).")
            summary.tasks = _add_show(
                f'SHOW TASKS IN DATABASE "{db}"', "TASK",
                "Snowflake Task (scheduler) has no direct Fabric equivalent.",
                "Recreate as a scheduled Fabric Data Pipeline.")

            cur.close()
        finally:
            c.close()

        all_issues: list[UnsupportedFeature] = []
        for t in tables:
            all_issues.extend(t.unsupported_features)
        for o in objects:
            all_issues.extend(o.issues)

        readiness = [t.readiness for t in tables] + [o.readiness for o in objects]
        ready = sum(1 for r in readiness if r == "ready")
        review = sum(1 for r in readiness if r == "needs_review")
        score = (ready + review * 0.5) / max(len(readiness), 1) * 100

        report = AssessmentReport(
            client_id=client_id, source_id=source_id,
            total_tables=len(tables), total_views=summary.views,
            total_procedures=summary.procedures, total_functions=summary.functions,
            total_objects=len(objects), total_rows=sum(t.row_count for t in tables),
            total_size_mb=round(sum(t.size_mb for t in tables), 2),
            object_summary=summary, tables=tables, objects=objects,
            unsupported_features=all_issues, readiness_score=round(score, 1),
            readiness_summary=_summary(score),
        )
        _reports[f"{client_id}:{source_id}"] = report
        return report

    # ── cached accessors (mirror AssessmentService) ──────
    def get_report(self, client_id: str, source_id: str) -> Optional[AssessmentReport]:
        return _reports.get(f"{client_id}:{source_id}")

    def get_table_columns(self, client_id: str, source_id: str) -> list[dict]:
        rep = self.get_report(client_id, source_id)
        if not rep:
            return []
        return [{
            "schema_name": t.schema_name, "table_name": t.table_name,
            "pk_columns": t.pk_columns, "pi_columns": [p.column_name for p in t.pi_suggestions if p.accepted],
            "incremental_column": t.incremental_column,
            "columns": t.columns,
        } for t in rep.tables]

    def update_pi_columns(self, client_id: str, source_id: str, updates: list[dict]) -> bool:
        rep = self.get_report(client_id, source_id)
        if not rep:
            return False
        idx = {(u["schema_name"], u["table_name"], u["column_name"]): u["accepted"] for u in updates}
        for t in rep.tables:
            for p in t.pi_suggestions:
                key = (t.schema_name, t.table_name, p.column_name)
                if key in idx:
                    p.accepted = idx[key]
            t.pi_columns = [p.column_name for p in t.pi_suggestions if p.accepted]
        _reports[f"{client_id}:{source_id}"] = rep
        return True
