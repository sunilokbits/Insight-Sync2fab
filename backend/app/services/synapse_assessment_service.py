"""Azure Synapse Analytics → Fabric assessment service.

Mirrors ``snowflake_assessment_service.py`` but for an Azure Synapse
Analytics SOURCE analysed for compatibility with a Microsoft FABRIC
target. Discovery uses T-SQL sys.* catalog views / INFORMATION_SCHEMA
(same dialect as the original SQL Server AssessmentService), while issue
detection targets Fabric compatibility (mirroring the Snowflake variant's
_FABRIC_TYPE_ISSUES/PI pattern). Returns the same ``AssessmentReport``
model so the existing Excel exporter and UI renderers are reused
unchanged.
"""

from __future__ import annotations

import logging
from typing import Optional

from app.engine import synapse_source_connector as synsrc
from app.models.assessment_model import (
    AssessmentReport, TableAssessment, ObjectAssessment, ObjectSummary,
    UnsupportedFeature, Severity, PIColumnSuggestion,
)
from app.models.source_model import SourceType
from app.services.client_service import ClientService

logger = logging.getLogger(__name__)

# Module cache keyed by "client:source" (mirrors AssessmentService._reports)
_reports: dict[str, AssessmentReport] = {}

# T-SQL types that don't map 1:1 to Fabric Delta/Warehouse.
_FABRIC_TYPE_ISSUES = {
    "xml": (Severity.WARNING, "XML → serialised to STRING in Fabric Delta."),
    "sql_variant": (Severity.WARNING, "sql_variant has no Fabric equivalent → serialised to STRING."),
    "geography": (Severity.WARNING, "GEOGRAPHY has no native Fabric type → stored as WKT/GeoJSON STRING."),
    "geometry": (Severity.WARNING, "GEOMETRY has no native Fabric type → stored as WKT STRING."),
    "hierarchyid": (Severity.WARNING, "hierarchyid has no Fabric equivalent → stored as STRING."),
    "time": (Severity.INFO, "T-SQL TIME has no Delta equivalent → stored as STRING (HH:MM:SS)."),
    "datetimeoffset": (Severity.INFO, "DATETIMEOFFSET normalised to UTC TIMESTAMP in Fabric Delta (offset dropped)."),
    "uniqueidentifier": (Severity.INFO, "uniqueidentifier stored as STRING in Fabric Delta."),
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


class SynapseAssessmentService:
    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or ClientService()

    # ── connection resolution ────────────────────────────
    def _source(self, client_id: str, source_id: str):
        cfg = self._clients.get_client(client_id)
        if not cfg:
            raise ValueError(f"Client '{client_id}' not found")
        src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
        if not src:
            src = next(
                (s for s in cfg.sources
                 if s.connection.source_type in (SourceType.AZURE_SYNAPSE, SourceType.SQL_SERVER, SourceType.AZURE_SQL)),
                None,
            )
        if not src:
            raise ValueError("No Azure Synapse, SQL Server or Azure SQL source configured. Set it up on the Connection page.")
        return src.connection

    # ── main ─────────────────────────────────────────────
    def run_assessment(self, client_id: str, source_id: str, database: Optional[str] = None) -> AssessmentReport:
        conn = self._source(client_id, source_id)
        db = (database or conn.database or "").strip()

        c = synsrc.get_synapse_source_connection(conn)
        try:
            cur = c.cursor()

            # ── Tables (row_count + size from sys.partitions, no data scan) ──
            cur.execute(
                "SELECT s.name AS SCHEMA_NAME, t.name AS TABLE_NAME, "
                "SUM(p.rows) AS ROW_COUNT, "
                "SUM(a.total_pages) * 8.0 * 1024 AS BYTES "
                "FROM sys.tables t "
                "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                "JOIN sys.partitions p ON t.object_id = p.object_id AND p.index_id IN (0, 1) "
                "JOIN sys.allocation_units a ON p.partition_id = a.container_id "
                "WHERE s.name <> 'sys' "
                "GROUP BY s.name, t.name ORDER BY s.name, t.name"
            )
            table_rows = cur.fetchall()

            # ── All columns for the DB in ONE query (grouped in Python) ──
            cur.execute(
                "SELECT c.TABLE_SCHEMA, c.TABLE_NAME, c.COLUMN_NAME, c.DATA_TYPE, "
                "COLUMNPROPERTY(OBJECT_ID(c.TABLE_SCHEMA + '.' + c.TABLE_NAME), c.COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY "
                "FROM INFORMATION_SCHEMA.COLUMNS c "
                "WHERE c.TABLE_SCHEMA <> 'sys' ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION"
            )
            cols_by_table: dict[tuple, list] = {}
            for sch, tbl, col, dtype, is_ident in cur.fetchall():
                cols_by_table.setdefault((sch, tbl), []).append(
                    {"name": col, "type": (dtype or "").lower(), "identity": bool(is_ident)}
                )

            # ── Primary keys (one query for the whole DB) ──
            pk_by_table: dict[tuple, list] = {}
            try:
                cur.execute(
                    "SELECT s.name AS SCHEMA_NAME, t.name AS TABLE_NAME, c.name AS COLUMN_NAME, "
                    "ic.key_ordinal AS KEY_SEQUENCE "
                    "FROM sys.key_constraints kc "
                    "JOIN sys.tables t ON kc.parent_object_id = t.object_id "
                    "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                    "JOIN sys.index_columns ic ON ic.object_id = t.object_id AND ic.index_id = kc.unique_index_id "
                    "JOIN sys.columns c ON c.object_id = t.object_id AND c.column_id = ic.column_id "
                    "WHERE kc.type = 'PK'"
                )
                for sch, tbl, col, seq in cur.fetchall():
                    pk_by_table.setdefault((sch, tbl), []).append((seq or 0, col))
            except Exception as exc:  # noqa: BLE001
                logger.info("Primary key discovery unavailable: %s", exc)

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
                        severity=Severity.INFO, description="Synapse IDENTITY column.",
                        recommendation="Use a Fabric identity/GENERATED column or surrogate key.",
                    ))
                pk = [c for _, c in sorted(pk_by_table.get((sch, tbl), []))]
                tables.append(TableAssessment(
                    schema_name=sch, table_name=tbl, row_count=int(rowcount or 0),
                    size_mb=round(int(nbytes or 0) / 1024 / 1024, 2), column_count=len(cols),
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
                "SELECT TABLE_SCHEMA, TABLE_NAME FROM INFORMATION_SCHEMA.VIEWS WHERE TABLE_SCHEMA <> 'sys'",
                "VIEW", Severity.WARNING,
                "View definition must be validated/rewritten for the Fabric SQL dialect.",
                "Recreate as a Fabric Lakehouse/Warehouse view or a Silver transformation.", "medium")

            summary.procedures = _add_objs(
                "SELECT s.name, p.name FROM sys.procedures p JOIN sys.schemas s ON p.schema_id = s.schema_id",
                "PROCEDURE", Severity.ERROR,
                "Synapse stored procedure (T-SQL) is not auto-convertible to Fabric.",
                "Re-implement as a Fabric notebook (PySpark) or Warehouse T-SQL stored procedure.", "high")

            summary.functions = _add_objs(
                "SELECT s.name, o.name FROM sys.objects o JOIN sys.schemas s ON o.schema_id = s.schema_id "
                "WHERE o.type IN ('FN','IF','TF','FS','FT')",
                "FUNCTION", Severity.WARNING,
                "Synapse UDF must be rewritten for Fabric (Spark SQL / T-SQL).",
                "Port the function logic to a Fabric notebook UDF or T-SQL function.", "medium")

            # External tables — a Synapse-specific concept with no direct Fabric equivalent.
            n_ext = _add_objs(
                "SELECT s.name, t.name FROM sys.external_tables t JOIN sys.schemas s ON t.schema_id = s.schema_id",
                "EXTERNAL_TABLE", Severity.WARNING,
                "Synapse external table (PolyBase) has no direct Fabric equivalent.",
                "Recreate as a Fabric Lakehouse shortcut or ingest the underlying files directly.", "medium")
            summary.synonyms = n_ext  # reuse the "synonyms" bucket for the Other-Objects tile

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
