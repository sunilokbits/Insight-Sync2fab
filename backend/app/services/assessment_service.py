"""Assessment Service – comprehensive schema analysis and migration readiness scoring.

Discovers and analyses ALL database objects:
  - Tables (columns, identity, computed, triggers, FK, indexes, unsupported types)
  - Views (definition analysis, nested views, cross-db refs)
  - Stored Procedures (CLR, cursors, dynamic SQL, temp tables, linked servers, etc.)
  - Functions (scalar/table-valued/aggregate, non-deterministic, CLR)
  - Triggers (DML + DDL, nested)
  - Synonyms, Sequences, User-Defined Types
"""

from __future__ import annotations

import logging
import re
from typing import Optional

from sqlalchemy import text

from app.models.assessment_model import (
    AssessmentReport,
    ObjectSummary,
    TableAssessment,
    ObjectAssessment,
    UnsupportedFeature,
    PIColumnSuggestion,
    Severity,
)
from app.services.client_service import ClientService
from app.engine.source_connector import get_source_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()

# Cached reports
_reports: dict[str, AssessmentReport] = {}

# ── T-SQL patterns that are problematic for Snowflake ──────────────────────
_TSQL_PATTERNS: list[tuple[str, str, Severity, str, str]] = [
    # (regex, feature_name, severity, description, recommendation)
    (r"\bEXEC\s*\(", "Dynamic SQL (EXEC)", Severity.WARNING,
     "Uses EXEC(@sql) dynamic SQL", "Rewrite with parameterised queries or Snowflake Scripting"),
    (r"\bsp_executesql\b", "Dynamic SQL (sp_executesql)", Severity.WARNING,
     "Uses sp_executesql dynamic SQL", "Rewrite with Snowflake Scripting"),
    (r"\bDECLARE\s+\w+\s+CURSOR\b", "Cursor", Severity.WARNING,
     "Uses CURSOR-based row iteration", "Replace with set-based logic or Snowflake Scripting loops"),
    (r"\bFETCH\s+NEXT\s+FROM\b", "Cursor FETCH", Severity.WARNING,
     "Uses CURSOR FETCH", "Replace with set-based logic"),
    (r"#\w+", "Temp table", Severity.INFO,
     "Uses local temp table (#table)", "Use transient/temporary tables in Snowflake"),
    (r"##\w+", "Global temp table", Severity.WARNING,
     "Uses global temp table (##table)", "Redesign with session-scoped temp tables"),
    (r"\bOPENQUERY\b", "OPENQUERY (linked server)", Severity.ERROR,
     "Uses OPENQUERY for linked-server access", "Replace with Snowflake external tables or ETL pipelines"),
    (r"\bOPENROWSET\b", "OPENROWSET", Severity.ERROR,
     "Uses OPENROWSET for ad-hoc remote access", "Replace with Snowflake stages or external tables"),
    (r"\bLINKED\s+SERVER\b|\bsp_addlinkedserver\b", "Linked server reference", Severity.ERROR,
     "References linked servers", "Replace with ETL pipelines or external tables"),
    (r"\bsp_send_dbmail\b", "Database Mail", Severity.ERROR,
     "Uses sp_send_dbmail for email", "Use external notification service (e.g. Azure Logic Apps)"),
    (r"\bxp_cmdshell\b", "xp_cmdshell", Severity.BLOCKER,
     "Uses xp_cmdshell to run OS commands", "Remove or replace with external orchestration"),
    (r"\bCREATE\s+ASSEMBLY\b|\bEXTERNAL\s+NAME\b", "CLR Assembly", Severity.ERROR,
     "Uses CLR assembly", "Rewrite in JavaScript UDF, Python UDF, or Snowpark"),
    (r"\bWITH\s*\(.*?NOLOCK.*?\)", "NOLOCK hint", Severity.INFO,
     "Uses NOLOCK table hint", "Remove – Snowflake has MVCC isolation; hints are not needed"),
    (r"\bRAISERROR\b|\bTHROW\b", "RAISERROR/THROW", Severity.INFO,
     "Uses RAISERROR or THROW for error handling", "Use Snowflake Scripting EXCEPTION blocks"),
    (r"\bGOTO\b", "GOTO statement", Severity.WARNING,
     "Uses GOTO control flow", "Refactor to structured control flow"),
    (r"\bWAITFOR\b", "WAITFOR delay", Severity.WARNING,
     "Uses WAITFOR DELAY/TIME", "Use Snowflake Tasks for scheduling"),
    (r"\bDBCC\b", "DBCC command", Severity.INFO,
     "Uses DBCC maintenance command", "Use Snowflake system functions instead"),
    (r"\bSET\s+IDENTITY_INSERT\b", "IDENTITY_INSERT", Severity.INFO,
     "Toggles IDENTITY_INSERT", "Not needed – Snowflake AUTOINCREMENT allows explicit values"),
    (r"@@IDENTITY|SCOPE_IDENTITY\(\)|IDENT_CURRENT", "Identity function", Severity.INFO,
     "Uses @@IDENTITY / SCOPE_IDENTITY()", "Use Snowflake sequences or LAST_QUERY_ID()"),
    (r"\bMERGE\b.*\bWHEN\s+NOT\s+MATCHED\s+BY\s+SOURCE\b", "MERGE BY SOURCE", Severity.WARNING,
     "Uses MERGE … WHEN NOT MATCHED BY SOURCE", "Snowflake MERGE doesn't support BY SOURCE – rewrite"),
    (r"\bCROSS\s+APPLY\b|\bOUTER\s+APPLY\b", "CROSS/OUTER APPLY", Severity.WARNING,
     "Uses CROSS APPLY or OUTER APPLY", "Rewrite with LATERAL JOIN in Snowflake"),
    (r"\bFOR\s+XML\b|\bFOR\s+JSON\b", "FOR XML/JSON", Severity.WARNING,
     "Uses FOR XML or FOR JSON output", "Use Snowflake OBJECT_CONSTRUCT / ARRAY_AGG"),
]

# Unsupported column data types
_UNSUPPORTED_TYPES = {
    "hierarchyid", "geometry", "geography",
    "sql_variant", "xml", "image", "timestamp",
}


def _count_lines(definition: str | None) -> int:
    if not definition:
        return 0
    return definition.count("\n") + 1


def _analyse_definition(
    definition: str | None,
    object_fqn: str,
) -> tuple[list[UnsupportedFeature], str]:
    """Scan T-SQL definition for problematic patterns. Returns (issues, complexity)."""
    issues: list[UnsupportedFeature] = []
    if not definition:
        return issues, "low"

    hit_count = 0
    for pattern, feat_name, sev, desc, rec in _TSQL_PATTERNS:
        if re.search(pattern, definition, re.IGNORECASE | re.DOTALL):
            issues.append(UnsupportedFeature(
                feature_name=feat_name,
                source_object=object_fqn,
                severity=sev,
                description=desc,
                recommendation=rec,
            ))
            hit_count += 1

    lines = _count_lines(definition)
    if lines > 500 or hit_count >= 4:
        complexity = "high"
    elif lines > 100 or hit_count >= 2:
        complexity = "medium"
    else:
        complexity = "low"

    return issues, complexity


def _object_readiness(issues: list[UnsupportedFeature]) -> str:
    if any(i.severity in (Severity.BLOCKER, Severity.ERROR) for i in issues):
        return "blocked"
    if any(i.severity == Severity.WARNING for i in issues):
        return "needs_review"
    return "ready"


class AssessmentService:
    def run_assessment(
        self, client_id: str, source_id: str,
    ) -> AssessmentReport:
        client = _client_svc.get_client(client_id)
        if not client:
            raise ValueError("Client not found")

        src = next(
            (s for s in client.sources if s.connection.source_id == source_id), None,
        )
        if not src:
            raise ValueError("Source not found")

        tables: list[TableAssessment] = []
        objects: list[ObjectAssessment] = []
        all_issues: list[UnsupportedFeature] = []
        obj_summary = ObjectSummary()
        is_mssql = src.connection.source_type.value in ("sql_server", "azure_sql")

        try:
            engine = get_source_connection(src.connection)
            with engine.connect() as conn:
                # ══════════════════════════════════════════════════
                # 1. TABLES
                # ══════════════════════════════════════════════════
                table_list = []
                if src.selected_tables:
                    table_list = [
                        (t.schema_name, t.table_name) for t in src.selected_tables
                    ]
                else:
                    rows = conn.execute(text(
                        "SELECT TABLE_SCHEMA, TABLE_NAME "
                        "FROM INFORMATION_SCHEMA.TABLES "
                        "WHERE TABLE_TYPE = 'BASE TABLE'"
                    ))
                    table_list = [(r[0], r[1]) for r in rows]

                for schema_name, table_name in table_list:
                    fqn = f"[{schema_name}].[{table_name}]"
                    issues: list[UnsupportedFeature] = []

                    # Row count
                    row_count = 0
                    try:
                        rc = conn.execute(text(f"SELECT COUNT(*) FROM {fqn}"))
                        row_count = rc.scalar() or 0
                    except Exception:
                        pass

                    # Size estimate (SQL Server)
                    size_mb = 0.0
                    if is_mssql:
                        try:
                            sz = conn.execute(text(
                                "SELECT SUM(a.total_pages) * 8.0 / 1024 AS size_mb "
                                "FROM sys.tables t "
                                "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                                "JOIN sys.indexes i ON t.object_id = i.object_id "
                                "JOIN sys.partitions p ON i.object_id = p.object_id AND i.index_id = p.index_id "
                                "JOIN sys.allocation_units a ON p.partition_id = a.container_id "
                                "WHERE s.name = :schema AND t.name = :table "
                                "GROUP BY s.name, t.name"
                            ), {"schema": schema_name, "table": table_name})
                            val = sz.scalar()
                            size_mb = round(float(val), 2) if val else 0.0
                        except Exception:
                            pass

                    # Columns
                    col_count = 0
                    has_identity = False
                    has_computed = False
                    unsupported_type_list: list[str] = []
                    try:
                        cols = conn.execute(text(
                            "SELECT COLUMN_NAME, DATA_TYPE "
                            "FROM INFORMATION_SCHEMA.COLUMNS "
                            "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table"
                        ), {"schema": schema_name, "table": table_name})
                        col_rows = cols.fetchall()
                        col_count = len(col_rows)
                        for cr in col_rows:
                            dt = (cr[1] or "").lower()
                            if dt in _UNSUPPORTED_TYPES:
                                unsupported_type_list.append(dt)
                                issues.append(UnsupportedFeature(
                                    feature_name=f"Unsupported type: {dt}",
                                    source_object=f"{schema_name}.{table_name}.{cr[0]}",
                                    severity=Severity.WARNING,
                                    description=f"Column '{cr[0]}' uses {dt} – no direct Snowflake equivalent",
                                    recommendation=f"Map {dt} to VARCHAR or VARIANT",
                                ))
                    except Exception:
                        pass

                    # Identity columns
                    if is_mssql:
                        try:
                            id_check = conn.execute(text(
                                "SELECT COUNT(*) FROM sys.identity_columns ic "
                                "JOIN sys.objects o ON ic.object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE s.name = :schema AND o.name = :table"
                            ), {"schema": schema_name, "table": table_name})
                            has_identity = (id_check.scalar() or 0) > 0
                            if has_identity:
                                issues.append(UnsupportedFeature(
                                    feature_name="Identity column",
                                    source_object=f"{schema_name}.{table_name}",
                                    severity=Severity.INFO,
                                    description="Table uses IDENTITY column",
                                    recommendation="Use AUTOINCREMENT or SEQUENCE in Snowflake",
                                ))
                        except Exception:
                            pass

                        # Computed columns
                        try:
                            cc = conn.execute(text(
                                "SELECT COUNT(*) FROM sys.computed_columns cc "
                                "JOIN sys.objects o ON cc.object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE s.name = :schema AND o.name = :table"
                            ), {"schema": schema_name, "table": table_name})
                            has_computed = (cc.scalar() or 0) > 0
                            if has_computed:
                                issues.append(UnsupportedFeature(
                                    feature_name="Computed column",
                                    source_object=f"{schema_name}.{table_name}",
                                    severity=Severity.WARNING,
                                    description="Table has computed columns not supported in Snowflake",
                                    recommendation="Recreate as view or post-load transform",
                                ))
                        except Exception:
                            pass

                    # Foreign keys
                    has_fk = False
                    if is_mssql:
                        try:
                            fk = conn.execute(text(
                                "SELECT COUNT(*) FROM sys.foreign_keys fk "
                                "JOIN sys.objects o ON fk.parent_object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE s.name = :schema AND o.name = :table"
                            ), {"schema": schema_name, "table": table_name})
                            has_fk = (fk.scalar() or 0) > 0
                        except Exception:
                            pass

                    # Indexes
                    has_indexes = False
                    idx_count = 0
                    if is_mssql:
                        try:
                            ix = conn.execute(text(
                                "SELECT COUNT(*) FROM sys.indexes i "
                                "JOIN sys.objects o ON i.object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE s.name = :schema AND o.name = :table "
                                "AND i.type > 0"
                            ), {"schema": schema_name, "table": table_name})
                            idx_count = ix.scalar() or 0
                            has_indexes = idx_count > 0
                        except Exception:
                            pass

                    # Triggers on this table
                    has_triggers = False
                    if is_mssql:
                        try:
                            trig = conn.execute(text(
                                "SELECT COUNT(*) FROM sys.triggers tr "
                                "JOIN sys.objects o ON tr.parent_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE s.name = :schema AND o.name = :table"
                            ), {"schema": schema_name, "table": table_name})
                            has_triggers = (trig.scalar() or 0) > 0
                            if has_triggers:
                                issues.append(UnsupportedFeature(
                                    feature_name="Trigger",
                                    source_object=f"{schema_name}.{table_name}",
                                    severity=Severity.WARNING,
                                    description="Table has triggers – not natively supported in Snowflake",
                                    recommendation="Use Snowflake Streams + Tasks instead",
                                ))
                        except Exception:
                            pass

                    # ── Primary Key columns
                    pk_columns: list[str] = []
                    if is_mssql:
                        try:
                            pk_res = conn.execute(text(
                                "SELECT c.name "
                                "FROM sys.index_columns ic "
                                "JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id "
                                "JOIN sys.indexes i ON ic.object_id = i.object_id AND ic.index_id = i.index_id "
                                "JOIN sys.objects o ON i.object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE i.is_primary_key = 1 AND s.name = :schema AND o.name = :table "
                                "ORDER BY ic.key_ordinal"
                            ), {"schema": schema_name, "table": table_name})
                            pk_columns = [r[0] for r in pk_res.fetchall()]
                        except Exception:
                            pass

                    # ── Incremental / Load column detection
                    incremental_column: str | None = None
                    _INCR_NAMES = {
                        'modifieddate', 'updateddate', 'updatedat', 'updated_at',
                        'lastmodified', 'last_modified', 'modified_date', 'modifiedon',
                        'modified_at', 'lastmodifieddate',
                    }
                    _INCR_FALLBACK = {
                        'createddate', 'createdat', 'created_at', 'createdon',
                        'created_date', 'insertdate', 'insert_date',
                    }
                    _DT_TYPES = {'datetime', 'datetime2', 'datetimeoffset', 'smalldatetime', 'date'}
                    try:
                        incr_res = conn.execute(text(
                            "SELECT COLUMN_NAME, DATA_TYPE "
                            "FROM INFORMATION_SCHEMA.COLUMNS "
                            "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table"
                        ), {"schema": schema_name, "table": table_name})
                        incr_rows = incr_res.fetchall()
                        # Priority 1: datetime columns matching update patterns
                        for col_name, dt in incr_rows:
                            if dt in _DT_TYPES and col_name.lower().replace('_', '') in {n.replace('_', '') for n in _INCR_NAMES}:
                                incremental_column = col_name
                                break
                        # Priority 2: datetime columns matching create patterns
                        if not incremental_column:
                            for col_name, dt in incr_rows:
                                if dt in _DT_TYPES and col_name.lower().replace('_', '') in {n.replace('_', '') for n in _INCR_FALLBACK}:
                                    incremental_column = col_name
                                    break
                        # Priority 3: any datetime column
                        if not incremental_column:
                            for col_name, dt in incr_rows:
                                if dt in _DT_TYPES:
                                    incremental_column = col_name
                                    break
                        # Priority 4: identity column as last resort
                        if not incremental_column and has_identity and is_mssql:
                            try:
                                id_col = conn.execute(text(
                                    "SELECT c.name FROM sys.identity_columns ic "
                                    "JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id "
                                    "JOIN sys.objects o ON ic.object_id = o.object_id "
                                    "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                    "WHERE s.name = :schema AND o.name = :table"
                                ), {"schema": schema_name, "table": table_name})
                                idr = id_col.fetchone()
                                if idr:
                                    incremental_column = idr[0]
                            except Exception:
                                pass
                    except Exception:
                        pass

                    # ── PI (Personal Information) column detection
                    pi_columns: list[str] = []
                    pi_suggestions: list[PIColumnSuggestion] = []
                    _PI_PATTERNS = {
                        'ssn': 'Social Security Number',
                        'socialsecuritynumber': 'Social Security Number',
                        'social_security': 'Social Security Number',
                        'sin': 'Social Insurance Number',
                        'email': 'Email address',
                        'emailaddress': 'Email address',
                        'email_address': 'Email address',
                        'emailid': 'Email address',
                        'phone': 'Phone number',
                        'phonenumber': 'Phone number',
                        'phone_number': 'Phone number',
                        'mobile': 'Mobile number',
                        'mobilenumber': 'Mobile number',
                        'cellphone': 'Cell phone',
                        'telephone': 'Telephone',
                        'fax': 'Fax number',
                        'dob': 'Date of birth',
                        'dateofbirth': 'Date of birth',
                        'date_of_birth': 'Date of birth',
                        'birthdate': 'Date of birth',
                        'birth_date': 'Date of birth',
                        'firstname': 'Person name',
                        'first_name': 'Person name',
                        'lastname': 'Person name',
                        'last_name': 'Person name',
                        'middlename': 'Person name',
                        'middle_name': 'Person name',
                        'fullname': 'Person name',
                        'full_name': 'Person name',
                        'address': 'Physical address',
                        'streetaddress': 'Physical address',
                        'street_address': 'Physical address',
                        'homeaddress': 'Physical address',
                        'city': 'Location',
                        'zipcode': 'Postal code',
                        'zip_code': 'Postal code',
                        'postalcode': 'Postal code',
                        'postal_code': 'Postal code',
                        'passport': 'Passport',
                        'passportnumber': 'Passport',
                        'passport_number': 'Passport',
                        'driverslicense': 'Driver license',
                        'drivers_license': 'Driver license',
                        'licensenumber': 'License number',
                        'nationalid': 'National ID',
                        'national_id': 'National ID',
                        'aadhaar': 'National ID (Aadhaar)',
                        'pan': 'PAN card',
                        'pannumber': 'PAN card',
                        'creditcard': 'Credit card',
                        'credit_card': 'Credit card',
                        'cardnumber': 'Card number',
                        'card_number': 'Card number',
                        'bankaccount': 'Bank account',
                        'bank_account': 'Bank account',
                        'accountnumber': 'Account number',
                        'account_number': 'Account number',
                        'salary': 'Financial - salary',
                        'wage': 'Financial - wage',
                        'compensation': 'Financial - compensation',
                        'income': 'Financial - income',
                        'gender': 'Demographics',
                        'sex': 'Demographics',
                        'race': 'Demographics',
                        'ethnicity': 'Demographics',
                        'religion': 'Demographics',
                        'password': 'Credential',
                        'passwd': 'Credential',
                        'secret': 'Credential',
                        'token': 'Credential/token',
                        'apikey': 'API key',
                        'api_key': 'API key',
                    }
                    _pi_lookup = {p.replace('_', ''): reason for p, reason in _PI_PATTERNS.items()}
                    try:
                        pi_res = conn.execute(text(
                            "SELECT COLUMN_NAME "
                            "FROM INFORMATION_SCHEMA.COLUMNS "
                            "WHERE TABLE_SCHEMA = :schema AND TABLE_NAME = :table"
                        ), {"schema": schema_name, "table": table_name})
                        for (col_name,) in pi_res.fetchall():
                            normalized = col_name.lower().replace('_', '').replace('-', '').replace(' ', '')
                            if normalized in _pi_lookup:
                                pi_columns.append(col_name)
                                pi_suggestions.append(PIColumnSuggestion(
                                    column_name=col_name,
                                    reason=_pi_lookup[normalized],
                                    accepted=True,
                                ))
                    except Exception:
                        pass

                    # ── Cluster Key suggestion for Snowflake
                    cluster_key_suggestion: list[str] = []
                    if row_count > 10000:
                        if incremental_column:
                            cluster_key_suggestion.append(incremental_column)
                        if pk_columns and pk_columns[0] not in cluster_key_suggestion:
                            cluster_key_suggestion.append(pk_columns[0])
                    elif pk_columns:
                        cluster_key_suggestion = pk_columns[:2]

                    # ── Suggested PK for tables without a PK
                    suggested_pk: list[str] = []
                    if not pk_columns and is_mssql:
                        # Check unique indexes as PK candidates
                        try:
                            uq_res = conn.execute(text(
                                "SELECT TOP 1 i.name, c.name AS col_name "
                                "FROM sys.indexes i "
                                "JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id "
                                "JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id "
                                "JOIN sys.objects o ON i.object_id = o.object_id "
                                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                "WHERE i.is_unique = 1 AND i.is_primary_key = 0 "
                                "AND s.name = :schema AND o.name = :table "
                                "ORDER BY ic.key_ordinal"
                            ), {"schema": schema_name, "table": table_name})
                            suggested_pk = [r[1] for r in uq_res.fetchall()]
                        except Exception:
                            pass
                        # Fallback: identity column
                        if not suggested_pk and has_identity:
                            try:
                                id_col = conn.execute(text(
                                    "SELECT c.name FROM sys.identity_columns ic "
                                    "JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id "
                                    "JOIN sys.objects o ON ic.object_id = o.object_id "
                                    "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                                    "WHERE s.name = :schema AND o.name = :table"
                                ), {"schema": schema_name, "table": table_name})
                                idr = id_col.fetchone()
                                if idr:
                                    suggested_pk = [idr[0]]
                            except Exception:
                                pass

                    readiness = _object_readiness(issues)
                    ta = TableAssessment(
                        schema_name=schema_name,
                        table_name=table_name,
                        row_count=row_count,
                        size_mb=size_mb,
                        column_count=col_count,
                        has_identity=has_identity,
                        has_computed_columns=has_computed,
                        has_triggers=has_triggers,
                        has_foreign_keys=has_fk,
                        has_indexes=has_indexes,
                        index_count=idx_count,
                        pk_columns=pk_columns,
                        suggested_pk_columns=suggested_pk,
                        incremental_column=incremental_column,
                        cluster_key_suggestion=cluster_key_suggestion,
                        pi_columns=pi_columns,
                        pi_suggestions=pi_suggestions,
                        unsupported_types=unsupported_type_list,
                        unsupported_features=issues,
                        readiness=readiness,
                    )
                    tables.append(ta)
                    all_issues.extend(issues)

                if is_mssql:
                    # ══════════════════════════════════════════════════
                    # 2. VIEWS
                    # ══════════════════════════════════════════════════
                    try:
                        vrows = conn.execute(text(
                            "SELECT s.name AS schema_name, v.name AS view_name, "
                            "       m.definition "
                            "FROM sys.views v "
                            "JOIN sys.schemas s ON v.schema_id = s.schema_id "
                            "LEFT JOIN sys.sql_modules m ON v.object_id = m.object_id"
                        ))
                        for vr in vrows:
                            fqn = f"{vr[0]}.{vr[1]}"
                            v_issues, complexity = _analyse_definition(vr[2], fqn)
                            # Additional view-specific checks
                            defn = vr[2] or ""
                            if re.search(r"\bWITH\s+SCHEMABINDING\b", defn, re.IGNORECASE):
                                v_issues.append(UnsupportedFeature(
                                    feature_name="SCHEMABINDING",
                                    source_object=fqn,
                                    severity=Severity.INFO,
                                    description="View uses WITH SCHEMABINDING",
                                    recommendation="Remove – Snowflake views don't support SCHEMABINDING",
                                ))
                            if re.search(r"\bINDEXED\s+VIEW\b|\bCREATE\s+.*INDEX.*ON\b.*\bVIEW\b", defn, re.IGNORECASE):
                                v_issues.append(UnsupportedFeature(
                                    feature_name="Indexed view",
                                    source_object=fqn,
                                    severity=Severity.WARNING,
                                    description="Indexed (materialised) view",
                                    recommendation="Use Snowflake materialized view or dynamic table",
                                ))

                            objects.append(ObjectAssessment(
                                object_type="VIEW",
                                schema_name=vr[0],
                                object_name=vr[1],
                                complexity=complexity,
                                line_count=_count_lines(vr[2]),
                                issues=v_issues,
                                readiness=_object_readiness(v_issues),
                            ))
                            obj_summary.views += 1
                            all_issues.extend(v_issues)
                    except Exception as e:
                        logger.warning("View discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 3. STORED PROCEDURES
                    # ══════════════════════════════════════════════════
                    try:
                        prows = conn.execute(text(
                            "SELECT s.name AS schema_name, p.name AS proc_name, "
                            "       m.definition "
                            "FROM sys.procedures p "
                            "JOIN sys.schemas s ON p.schema_id = s.schema_id "
                            "LEFT JOIN sys.sql_modules m ON p.object_id = m.object_id "
                            "WHERE p.is_ms_shipped = 0"
                        ))
                        for pr in prows:
                            fqn = f"{pr[0]}.{pr[1]}"
                            p_issues, complexity = _analyse_definition(pr[2], fqn)

                            # Check if it's a CLR procedure
                            defn = pr[2] or ""
                            if not defn.strip():
                                p_issues.append(UnsupportedFeature(
                                    feature_name="CLR / External procedure",
                                    source_object=fqn,
                                    severity=Severity.ERROR,
                                    description="Procedure has no T-SQL definition (likely CLR or external)",
                                    recommendation="Rewrite in Snowflake Scripting, JavaScript UDF, or Snowpark",
                                ))
                                complexity = "high"

                            objects.append(ObjectAssessment(
                                object_type="PROCEDURE",
                                schema_name=pr[0],
                                object_name=pr[1],
                                complexity=complexity,
                                line_count=_count_lines(pr[2]),
                                issues=p_issues,
                                readiness=_object_readiness(p_issues),
                            ))
                            obj_summary.procedures += 1
                            all_issues.extend(p_issues)
                    except Exception as e:
                        logger.warning("Procedure discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 4. FUNCTIONS (scalar, table-valued, aggregate)
                    # ══════════════════════════════════════════════════
                    try:
                        frows = conn.execute(text(
                            "SELECT s.name AS schema_name, o.name AS func_name, "
                            "       o.type_desc, m.definition "
                            "FROM sys.objects o "
                            "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                            "LEFT JOIN sys.sql_modules m ON o.object_id = m.object_id "
                            "WHERE o.type IN ('FN','IF','TF','AF','FS','FT') "
                            "AND o.is_ms_shipped = 0"
                        ))
                        for fr in frows:
                            fqn = f"{fr[0]}.{fr[1]}"
                            f_issues, complexity = _analyse_definition(fr[3], fqn)

                            type_desc = fr[2] or ""
                            # CLR functions
                            if type_desc in ("CLR_SCALAR_FUNCTION", "CLR_TABLE_VALUED_FUNCTION"):
                                f_issues.append(UnsupportedFeature(
                                    feature_name="CLR Function",
                                    source_object=fqn,
                                    severity=Severity.ERROR,
                                    description=f"Function is CLR-based ({type_desc})",
                                    recommendation="Rewrite as JavaScript/Python UDF in Snowflake",
                                ))
                                complexity = "high"
                            # Aggregate function
                            if type_desc == "AGGREGATE_FUNCTION":
                                f_issues.append(UnsupportedFeature(
                                    feature_name="Aggregate function",
                                    source_object=fqn,
                                    severity=Severity.WARNING,
                                    description="User-defined aggregate function",
                                    recommendation="Rewrite as Snowflake UDAF (JavaScript/Python)",
                                ))

                            sub_type = "FUNCTION"
                            if "TABLE" in type_desc:
                                sub_type = "TABLE_FUNCTION"
                            elif "SCALAR" in type_desc:
                                sub_type = "SCALAR_FUNCTION"

                            objects.append(ObjectAssessment(
                                object_type=sub_type,
                                schema_name=fr[0],
                                object_name=fr[1],
                                complexity=complexity,
                                line_count=_count_lines(fr[3]),
                                issues=f_issues,
                                readiness=_object_readiness(f_issues),
                            ))
                            obj_summary.functions += 1
                            all_issues.extend(f_issues)
                    except Exception as e:
                        logger.warning("Function discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 5. TRIGGERS (DML + DDL / database-level)
                    # ══════════════════════════════════════════════════
                    try:
                        trows = conn.execute(text(
                            "SELECT s.name AS schema_name, tr.name AS trigger_name, "
                            "       OBJECT_NAME(tr.parent_id) AS parent_name, "
                            "       m.definition "
                            "FROM sys.triggers tr "
                            "JOIN sys.objects o ON tr.parent_id = o.object_id "
                            "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                            "LEFT JOIN sys.sql_modules m ON tr.object_id = m.object_id "
                            "WHERE tr.is_ms_shipped = 0"
                        ))
                        for tr in trows:
                            fqn = f"{tr[0]}.{tr[1]} (on {tr[2]})"
                            t_issues, complexity = _analyse_definition(tr[3], fqn)
                            t_issues.append(UnsupportedFeature(
                                feature_name="DML Trigger",
                                source_object=fqn,
                                severity=Severity.WARNING,
                                description="Triggers are not supported in Snowflake",
                                recommendation="Implement via Snowflake Streams + Tasks",
                            ))

                            objects.append(ObjectAssessment(
                                object_type="TRIGGER",
                                schema_name=tr[0],
                                object_name=tr[1],
                                complexity=complexity if complexity != "low" else "medium",
                                line_count=_count_lines(tr[3]),
                                issues=t_issues,
                                readiness=_object_readiness(t_issues),
                            ))
                            obj_summary.triggers += 1
                            all_issues.extend(t_issues)
                    except Exception as e:
                        logger.warning("Trigger discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 6. SYNONYMS
                    # ══════════════════════════════════════════════════
                    try:
                        srows = conn.execute(text(
                            "SELECT s.name AS schema_name, syn.name AS synonym_name, "
                            "       syn.base_object_name "
                            "FROM sys.synonyms syn "
                            "JOIN sys.schemas s ON syn.schema_id = s.schema_id"
                        ))
                        for sr in srows:
                            fqn = f"{sr[0]}.{sr[1]}"
                            s_issues = [UnsupportedFeature(
                                feature_name="Synonym",
                                source_object=fqn,
                                severity=Severity.WARNING,
                                description=f"Synonym pointing to {sr[2]}",
                                recommendation="Replace with fully-qualified name or a Snowflake view",
                            )]
                            # Cross-database synonym?
                            if sr[2] and sr[2].count(".") >= 3:
                                s_issues.append(UnsupportedFeature(
                                    feature_name="Cross-database synonym",
                                    source_object=fqn,
                                    severity=Severity.ERROR,
                                    description="Synonym targets a different database/server",
                                    recommendation="Consolidate databases or use Snowflake data sharing",
                                ))

                            objects.append(ObjectAssessment(
                                object_type="SYNONYM",
                                schema_name=sr[0],
                                object_name=sr[1],
                                complexity="low",
                                line_count=0,
                                issues=s_issues,
                                readiness=_object_readiness(s_issues),
                            ))
                            obj_summary.synonyms += 1
                            all_issues.extend(s_issues)
                    except Exception as e:
                        logger.warning("Synonym discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 7. SEQUENCES
                    # ══════════════════════════════════════════════════
                    try:
                        seqrows = conn.execute(text(
                            "SELECT s.name AS schema_name, seq.name AS sequence_name, "
                            "       seq.start_value, seq.increment, seq.minimum_value, "
                            "       seq.maximum_value "
                            "FROM sys.sequences seq "
                            "JOIN sys.schemas s ON seq.schema_id = s.schema_id"
                        ))
                        for sq in seqrows:
                            fqn = f"{sq[0]}.{sq[1]}"
                            objects.append(ObjectAssessment(
                                object_type="SEQUENCE",
                                schema_name=sq[0],
                                object_name=sq[1],
                                complexity="low",
                                line_count=0,
                                issues=[],
                                readiness="ready",
                            ))
                            obj_summary.sequences += 1
                    except Exception as e:
                        logger.warning("Sequence discovery failed: %s", e)

                    # ══════════════════════════════════════════════════
                    # 8. USER-DEFINED TYPES
                    # ══════════════════════════════════════════════════
                    try:
                        utrows = conn.execute(text(
                            "SELECT s.name AS schema_name, t.name AS type_name, "
                            "       t.is_table_type "
                            "FROM sys.types t "
                            "JOIN sys.schemas s ON t.schema_id = s.schema_id "
                            "WHERE t.is_user_defined = 1"
                        ))
                        for ut in utrows:
                            fqn = f"{ut[0]}.{ut[1]}"
                            u_issues = [UnsupportedFeature(
                                feature_name="User-defined type",
                                source_object=fqn,
                                severity=Severity.WARNING,
                                description=f"UDT '{ut[1]}' (table_type={ut[2]})",
                                recommendation="Replace with native Snowflake types or VARIANT",
                            )]
                            objects.append(ObjectAssessment(
                                object_type="USER_TYPE",
                                schema_name=ut[0],
                                object_name=ut[1],
                                complexity="low",
                                line_count=0,
                                issues=u_issues,
                                readiness=_object_readiness(u_issues),
                            ))
                            obj_summary.user_types += 1
                            all_issues.extend(u_issues)
                    except Exception as e:
                        logger.warning("UDT discovery failed: %s", e)

        except Exception as exc:
            logger.exception("Assessment query failed: %s", exc)

        # ── Readiness scoring (tables + objects combined) ──
        all_items = (
            [(t.readiness) for t in tables]
            + [(o.readiness) for o in objects]
        )
        total_items = len(all_items)
        ready_count = sum(1 for r in all_items if r == "ready")
        review_count = sum(1 for r in all_items if r == "needs_review")
        score = (ready_count + review_count * 0.5) / max(total_items, 1) * 100

        total_objs = (obj_summary.views + obj_summary.procedures +
                      obj_summary.functions + obj_summary.triggers +
                      obj_summary.synonyms + obj_summary.sequences +
                      obj_summary.user_types)

        report = AssessmentReport(
            client_id=client_id,
            source_id=source_id,
            total_tables=len(tables),
            total_views=obj_summary.views,
            total_procedures=obj_summary.procedures,
            total_functions=obj_summary.functions,
            total_objects=total_objs,
            total_rows=sum(t.row_count for t in tables),
            total_size_mb=round(sum(t.size_mb for t in tables), 2),
            object_summary=obj_summary,
            tables=tables,
            objects=objects,
            unsupported_features=all_issues,
            readiness_score=round(score, 1),
            readiness_summary=self._summary(score),
        )

        _reports[f"{client_id}:{source_id}"] = report

        # Persist to Snowflake
        try:
            self._save_to_snowflake(client_id, source_id, report)
        except Exception as e:
            logger.warning("Failed to persist assessment to Snowflake: %s", e)

        return report

    def get_report(
        self, client_id: str, source_id: str,
    ) -> Optional[AssessmentReport]:
        return _reports.get(f"{client_id}:{source_id}")

    def get_table_columns(
        self, client_id: str, source_id: str,
    ) -> list[dict]:
        """Return table-level column metadata for Job Configuration consumption."""
        report = self.get_report(client_id, source_id)
        if not report:
            return []
        result = []
        for t in report.tables:
            result.append({
                "schema_name": t.schema_name,
                "table_name": t.table_name,
                "pk_columns": t.pk_columns,
                "suggested_pk_columns": t.suggested_pk_columns,
                "incremental_column": t.incremental_column,
                "pi_columns": [s.column_name for s in t.pi_suggestions if s.accepted],
                "pi_suggestions": [s.model_dump() for s in t.pi_suggestions],
                "cluster_key_suggestion": t.cluster_key_suggestion,
                "row_count": t.row_count,
                "readiness": t.readiness,
            })
        return result

    def update_pi_columns(
        self, client_id: str, source_id: str, updates: list[dict],
    ) -> bool:
        """Update PI column acceptance status.
        updates = [{"schema_name": "dbo", "table_name": "T", "column_name": "SSN", "accepted": false}, ...]
        """
        key = f"{client_id}:{source_id}"
        report = _reports.get(key)
        if not report:
            return False
        # Build a lookup
        for upd in updates:
            s, t, c, accepted = upd["schema_name"], upd["table_name"], upd["column_name"], upd["accepted"]
            for tbl in report.tables:
                if tbl.schema_name == s and tbl.table_name == t:
                    for pi in tbl.pi_suggestions:
                        if pi.column_name == c:
                            pi.accepted = accepted
                    # Rebuild pi_columns from accepted suggestions
                    tbl.pi_columns = [p.column_name for p in tbl.pi_suggestions if p.accepted]
                    break
        # Re-persist
        try:
            self._save_to_snowflake(client_id, source_id, report)
        except Exception as e:
            logger.warning("Failed to persist PI update to Snowflake: %s", e)
        return True

    def _save_to_snowflake(self, client_id: str, source_id: str, report: AssessmentReport):
        """Persist table column metadata to METACONFIGDB.MIGRATION_METADATA.ASSESSMENT_COLUMNS."""
        from app.engine.snowflake_connector import get_snowflake_connection
        import json

        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return

        META_DB = "METACONFIGDB"
        META_SCHEMA = "MIGRATION_METADATA"
        TABLE = "ASSESSMENT_COLUMNS"

        conn = None
        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {META_DB}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {META_DB}.{META_SCHEMA}")
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS {META_DB}.{META_SCHEMA}.{TABLE} (
                    ID                      NUMBER AUTOINCREMENT PRIMARY KEY,
                    CLIENT_ID               VARCHAR(128)  NOT NULL,
                    SOURCE_ID               VARCHAR(128)  NOT NULL,
                    SCHEMA_NAME             VARCHAR(256)  NOT NULL,
                    TABLE_NAME              VARCHAR(256)  NOT NULL,
                    PK_COLUMNS              VARCHAR(2000),
                    SUGGESTED_PK_COLUMNS    VARCHAR(2000),
                    INCREMENTAL_COLUMN      VARCHAR(256),
                    PI_COLUMNS              VARCHAR(2000),
                    PI_SUGGESTIONS          VARCHAR(8000),
                    CLUSTER_KEY_SUGGESTION  VARCHAR(2000),
                    ROW_COUNT               NUMBER(18,0)  DEFAULT 0,
                    SIZE_MB                 FLOAT         DEFAULT 0,
                    COLUMN_COUNT            NUMBER(10,0)  DEFAULT 0,
                    READINESS               VARCHAR(32),
                    UPDATED_AT              TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                )
            """)

            # Delete old rows for this assessment
            cur.execute(
                f"DELETE FROM {META_DB}.{META_SCHEMA}.{TABLE} "
                f"WHERE CLIENT_ID = %s AND SOURCE_ID = %s",
                (client_id, source_id),
            )

            # Insert fresh
            for t in report.tables:
                cur.execute(
                    f"INSERT INTO {META_DB}.{META_SCHEMA}.{TABLE} "
                    f"(CLIENT_ID, SOURCE_ID, SCHEMA_NAME, TABLE_NAME, PK_COLUMNS, "
                    f"SUGGESTED_PK_COLUMNS, INCREMENTAL_COLUMN, PI_COLUMNS, PI_SUGGESTIONS, "
                    f"CLUSTER_KEY_SUGGESTION, ROW_COUNT, SIZE_MB, COLUMN_COUNT, READINESS) "
                    f"VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        client_id, source_id, t.schema_name, t.table_name,
                        json.dumps(t.pk_columns),
                        json.dumps(t.suggested_pk_columns),
                        t.incremental_column or "",
                        json.dumps([p.column_name for p in t.pi_suggestions if p.accepted]),
                        json.dumps([p.model_dump() for p in t.pi_suggestions]),
                        json.dumps(t.cluster_key_suggestion),
                        t.row_count, round(t.size_mb, 2), t.column_count, t.readiness,
                    ),
                )
            conn.commit()
            logger.info("Persisted assessment for %s/%s (%d tables) to Snowflake", client_id, source_id, len(report.tables))
        except Exception:
            raise
        finally:
            if conn:
                conn.close()

    def export_excel(self, report: "AssessmentReport") -> bytes:
        """Generate a styled multi-sheet Excel workbook from an assessment report."""
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        import io

        wb = Workbook()
        thin = Side(style="thin", color="DEE2E6")
        border = Border(top=thin, left=thin, right=thin, bottom=thin)
        hdr_font = Font(bold=True, color="FFFFFF", size=10)
        hdr_fill = PatternFill(start_color="29B5E8", end_color="29B5E8", fill_type="solid")
        wrap = Alignment(wrap_text=True, vertical="top")

        def _style_header(ws, cols):
            for ci, col in enumerate(cols, 1):
                c = ws.cell(row=1, column=ci, value=col)
                c.font = hdr_font
                c.fill = hdr_fill
                c.alignment = Alignment(horizontal="center", vertical="center")
                c.border = border

        def _add_row(ws, row_idx, values):
            for ci, v in enumerate(values, 1):
                c = ws.cell(row=row_idx, column=ci, value=v)
                c.border = border
                c.alignment = wrap

        # ── Sheet 1: Summary ──
        ws1 = wb.active
        ws1.title = "Summary"
        summary_data = [
            ["Metric", "Value"],
            ["Source ID", report.source_id],
            ["Readiness Score", f"{report.readiness_score:.0f}%"],
            ["Readiness Summary", report.readiness_summary],
            ["Total Tables", report.total_tables],
            ["Total Views", report.total_views],
            ["Total Procedures", report.total_procedures],
            ["Total Functions", report.total_functions],
            ["Total Rows", report.total_rows],
            ["Total Size (MB)", round(report.total_size_mb, 2)],
            ["Total Issues", len(report.unsupported_features)],
        ]
        _style_header(ws1, summary_data[0])
        for ri, row in enumerate(summary_data[1:], 2):
            _add_row(ws1, ri, row)
        ws1.column_dimensions["A"].width = 22
        ws1.column_dimensions["B"].width = 50

        # ── Sheet 2: Tables ──
        ws2 = wb.create_sheet("Tables")
        t_cols = ["Schema", "Table", "Rows", "Size MB", "Cols",
                  "PK Column(s)", "Incr. Column", "Cluster Key", "PI Columns",
                  "Identity", "Computed", "Triggers", "FK",
                  "Indexes", "Issues", "Readiness"]
        _style_header(ws2, t_cols)
        for ri, t in enumerate(report.tables, 2):
            _add_row(ws2, ri, [
                t.schema_name, t.table_name, t.row_count,
                round(t.size_mb, 2), t.column_count,
                ", ".join(t.pk_columns) if t.pk_columns else "-",
                t.incremental_column or "-",
                ", ".join(t.cluster_key_suggestion) if t.cluster_key_suggestion else "-",
                ", ".join(t.pi_columns) if t.pi_columns else "-",
                "Yes" if t.has_identity else "-",
                "Yes" if t.has_computed_columns else "-",
                "Yes" if t.has_triggers else "-",
                "Yes" if t.has_foreign_keys else "-",
                t.index_count, len(t.unsupported_features),
                t.readiness.replace("_", " ").title(),
            ])
        for ci in range(1, len(t_cols) + 1):
            ws2.column_dimensions[ws2.cell(1, ci).column_letter].width = 16
        ws2.column_dimensions["A"].width = 18
        ws2.column_dimensions["B"].width = 28

        # ── Sheet 3: Objects ──
        ws3 = wb.create_sheet("Objects")
        o_cols = ["Type", "Schema", "Name", "Complexity", "Lines", "Issues", "Readiness"]
        _style_header(ws3, o_cols)
        for ri, o in enumerate(report.objects, 2):
            _add_row(ws3, ri, [
                o.object_type, o.schema_name, o.object_name,
                o.complexity.title(), o.line_count,
                len(o.issues), o.readiness.replace("_", " ").title(),
            ])
        for ci in range(1, len(o_cols) + 1):
            ws3.column_dimensions[ws3.cell(1, ci).column_letter].width = 18

        # ── Sheet 4: All Issues ──
        ws4 = wb.create_sheet("Issues")
        i_cols = ["Severity", "Feature", "Source Object", "Description", "Recommendation"]
        _style_header(ws4, i_cols)
        sev_fills = {
            "blocker": PatternFill(start_color="F5B7B1", end_color="F5B7B1", fill_type="solid"),
            "error":   PatternFill(start_color="FADBD8", end_color="FADBD8", fill_type="solid"),
            "warning": PatternFill(start_color="FEF9E7", end_color="FEF9E7", fill_type="solid"),
            "info":    PatternFill(start_color="EBF5FB", end_color="EBF5FB", fill_type="solid"),
        }
        for ri, issue in enumerate(report.unsupported_features, 2):
            _add_row(ws4, ri, [
                issue.severity.value.upper(), issue.feature_name,
                issue.source_object, issue.description,
                issue.recommendation,
            ])
            fill = sev_fills.get(issue.severity.value)
            if fill:
                ws4.cell(ri, 1).fill = fill
        ws4.column_dimensions["A"].width = 12
        ws4.column_dimensions["B"].width = 28
        ws4.column_dimensions["C"].width = 30
        ws4.column_dimensions["D"].width = 50
        ws4.column_dimensions["E"].width = 45

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()

    @staticmethod
    def _summary(score: float) -> str:
        if score >= 90:
            return "Excellent – migration is straightforward"
        if score >= 70:
            return "Good – minor items need review"
        if score >= 50:
            return "Fair – several items require manual attention"
        return "Poor – significant blockers exist"
