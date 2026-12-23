"""Conversion Service – Full SQL → Snowflake DDL conversion engine.

Converts ALL SQL objects: Tables, Views, Stored Procedures, Functions,
Triggers, Sequences, and Indexes/Constraints.
"""

from __future__ import annotations

import logging
from typing import Optional, List

from app.models.conversion_model import (
    ConversionReport,
    TableConversion,
    ColumnConversion,
    ObjectConversion,
    ConversionOverride,
    ConversionWarning,
    DataTypeMapping,
    DeployRequest,
    DeployResult,
)
from app.services.client_service import ClientService
from app.engine.source_connector import get_source_connection
from app.engine.sql_converter import SQLConverter
from sqlalchemy import text

logger = logging.getLogger(__name__)
_client_svc = ClientService()
_reports: dict[str, ConversionReport] = {}
_converter = SQLConverter()

# ── Data-type mapping: source → Snowflake ────────────────

_TYPE_MAP: dict[str, str] = {
    # SQL Server / Azure SQL
    "bigint": "NUMBER(19,0)",
    "int": "NUMBER(10,0)",
    "smallint": "NUMBER(5,0)",
    "tinyint": "NUMBER(3,0)",
    "bit": "BOOLEAN",
    "decimal": "NUMBER",
    "numeric": "NUMBER",
    "money": "NUMBER(19,4)",
    "smallmoney": "NUMBER(10,4)",
    "float": "FLOAT",
    "real": "FLOAT",
    "date": "DATE",
    "datetime": "TIMESTAMP_NTZ",
    "datetime2": "TIMESTAMP_NTZ",
    "smalldatetime": "TIMESTAMP_NTZ",
    "datetimeoffset": "TIMESTAMP_TZ",
    "time": "TIME",
    "char": "CHAR",
    "varchar": "VARCHAR",
    "nchar": "VARCHAR",
    "nvarchar": "VARCHAR",
    "text": "VARCHAR(16777216)",
    "ntext": "VARCHAR(16777216)",
    "binary": "BINARY",
    "varbinary": "BINARY",
    "image": "BINARY",
    "uniqueidentifier": "VARCHAR(36)",
    "xml": "VARIANT",
    "sql_variant": "VARIANT",
    "geography": "GEOGRAPHY",
    "geometry": "VARCHAR",
    "hierarchyid": "VARCHAR",
    # MySQL
    "mediumint": "NUMBER(7,0)",
    "double": "FLOAT",
    "longtext": "VARCHAR(16777216)",
    "mediumtext": "VARCHAR(16777216)",
    "tinytext": "VARCHAR(255)",
    "blob": "BINARY",
    "longblob": "BINARY",
    "mediumblob": "BINARY",
    "tinyblob": "BINARY",
    "enum": "VARCHAR",
    "set": "VARCHAR",
    "json": "VARIANT",
    "year": "NUMBER(4,0)",
    "timestamp": "TIMESTAMP_NTZ",
}


class ConversionService:
    def run_conversion(
        self, client_id: str, source_id: str
    ) -> ConversionReport:
        client = _client_svc.get_client(client_id)
        if not client:
            raise ValueError("Client not found")

        src = next(
            (s for s in client.sources if s.connection.source_id == source_id), None
        )
        if not src:
            raise ValueError("Source not found")

        sf = client.snowflake_env
        target_db = sf.databases[0] if sf and sf.databases else "MIGRATION_DB"
        target_schema = "PUBLIC"
        if sf and sf.schemas:
            target_schema = sf.schemas[0].schema_name

        tables: list[TableConversion] = []
        objects: list[ObjectConversion] = []
        all_warnings: list[ConversionWarning] = []
        auto = 0
        review = 0
        skipped = 0

        is_mssql = src.connection.source_type.value in ("sql_server", "azure_sql")

        try:
            engine = get_source_connection(src.connection)
            with engine.connect() as conn:
                # ═══ 1. TABLES ═══════════════════════════════════
                # Use selected_tables if available, otherwise auto-discover all user tables
                table_list = []
                if src.selected_tables:
                    table_list = [(t.schema_name, t.table_name) for t in src.selected_tables]
                else:
                    # Auto-discover all user tables from the source database
                    discover_q = (
                        "SELECT TABLE_SCHEMA, TABLE_NAME "
                        "FROM INFORMATION_SCHEMA.TABLES "
                        "WHERE TABLE_TYPE = 'BASE TABLE' "
                        "AND TABLE_SCHEMA NOT IN ('sys', 'INFORMATION_SCHEMA', 'guest') "
                        "ORDER BY TABLE_SCHEMA, TABLE_NAME"
                    )
                    for row in conn.execute(text(discover_q)):
                        table_list.append((row[0], row[1]))

                for tsel_schema, tsel_table in table_list:
                    col_q = (
                        f"SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
                        f"NUMERIC_PRECISION, NUMERIC_SCALE, IS_NULLABLE "
                        f"FROM INFORMATION_SCHEMA.COLUMNS "
                        f"WHERE TABLE_SCHEMA='{tsel_schema}' "
                        f"AND TABLE_NAME='{tsel_table}' "
                        f"ORDER BY ORDINAL_POSITION"
                    )
                    columns: list[ColumnConversion] = []
                    for row in conn.execute(text(col_q)):
                        src_type = row[1].lower()
                        tgt_type = _TYPE_MAP.get(src_type, "VARCHAR")
                        if src_type in ("decimal", "numeric") and row[3] and row[4]:
                            tgt_type = f"NUMBER({row[3]},{row[4]})"
                        elif src_type in ("varchar", "nvarchar", "char", "nchar") and row[2]:
                            length = row[2] if row[2] > 0 else 16777216
                            tgt_type = f"{tgt_type}({length})"

                        columns.append(
                            ColumnConversion(
                                source_column=row[0],
                                source_data_type=row[1],
                                target_column=row[0].upper(),
                                target_data_type=tgt_type,
                            )
                        )

                    # Get clustering key from clustered index
                    cluster_cols = []
                    if is_mssql:
                        cluster_cols = self._get_cluster_key(conn, tsel_schema, tsel_table)

                    ddl = self._generate_ddl(
                        target_db, target_schema, tsel_table.upper(),
                        columns, cluster_cols
                    )
                    tables.append(
                        TableConversion(
                            source_schema=tsel_schema,
                            source_table=tsel_table,
                            target_database=target_db,
                            target_schema=target_schema,
                            target_table=tsel_table.upper(),
                            columns=columns,
                            snowflake_ddl=ddl,
                            has_clustering_key=len(cluster_cols) > 0,
                            clustering_columns=cluster_cols,
                        )
                    )
                    auto += 1

                # ═══ 2. VIEWS ════════════════════════════════════
                if is_mssql:
                    view_results = self._extract_views(conn, target_db, target_schema)
                    for obj, warns in view_results:
                        objects.append(obj)
                        all_warnings.extend(warns)
                        if obj.conversion_status == "needs_review":
                            review += 1
                        else:
                            auto += 1

                # ═══ 3. STORED PROCEDURES ════════════════════════
                if is_mssql:
                    proc_results = self._extract_procedures(conn, target_db, target_schema)
                    for obj, warns in proc_results:
                        objects.append(obj)
                        all_warnings.extend(warns)
                        if obj.conversion_status == "needs_review":
                            review += 1
                        else:
                            auto += 1

                # ═══ 4. FUNCTIONS ════════════════════════════════
                if is_mssql:
                    func_results = self._extract_functions(conn, target_db, target_schema)
                    for obj, warns in func_results:
                        objects.append(obj)
                        all_warnings.extend(warns)
                        if obj.conversion_status == "needs_review":
                            review += 1
                        else:
                            auto += 1

                # ═══ 5. TRIGGERS ═════════════════════════════════
                if is_mssql:
                    trigger_results = self._extract_triggers(conn)
                    for obj, warns in trigger_results:
                        objects.append(obj)
                        all_warnings.extend(warns)
                        review += 1  # Triggers always need review

                # ═══ 6. SEQUENCES ════════════════════════════════
                if is_mssql:
                    seq_results = self._extract_sequences(conn)
                    for obj, warns in seq_results:
                        objects.append(obj)
                        all_warnings.extend(warns)
                        auto += 1

        except Exception as exc:
            logger.exception("Conversion failed")
            all_warnings.append(ConversionWarning(
                severity="error",
                message=f"Conversion error: {str(exc)}",
            ))

        # Count by type
        views_count = sum(1 for o in objects if o.object_type == "VIEW")
        procs_count = sum(1 for o in objects if o.object_type == "PROCEDURE")
        funcs_count = sum(1 for o in objects if o.object_type == "FUNCTION")
        triggers_count = sum(1 for o in objects if o.object_type == "TRIGGER")
        seqs_count = sum(1 for o in objects if o.object_type == "SEQUENCE")

        report = ConversionReport(
            client_id=client_id,
            source_id=source_id,
            tables=tables,
            objects=objects,
            type_mappings=[
                DataTypeMapping(source_type=k, target_type=v)
                for k, v in _TYPE_MAP.items()
            ],
            warnings=all_warnings,
            auto_converted=auto,
            needs_review=review,
            skipped=skipped,
            tables_converted=len(tables),
            views_converted=views_count,
            procedures_converted=procs_count,
            functions_converted=funcs_count,
            triggers_converted=triggers_count,
            sequences_converted=seqs_count,
        )
        _reports[f"{client_id}:{source_id}"] = report
        return report

    def get_report(
        self, client_id: str, source_id: str
    ) -> Optional[ConversionReport]:
        return _reports.get(f"{client_id}:{source_id}")

    def apply_override(
        self, client_id: str, source_id: str, override: ConversionOverride
    ) -> dict:
        key = f"{client_id}:{source_id}"
        report = _reports.get(key)
        if not report:
            return {"status": "error", "message": "No conversion report found"}

        if override.object_type == "TABLE":
            for t in report.tables:
                if (
                    t.source_schema == override.source_schema
                    and t.source_table == override.source_name
                ):
                    t.snowflake_ddl = override.target_ddl
                    break
        else:
            for o in report.objects:
                if (
                    o.source_schema == override.source_schema
                    and o.source_name == override.source_name
                ):
                    o.target_ddl = override.target_ddl
                    o.conversion_status = "manual"
                    o.manual_override = override.target_ddl
                    break

        return {"status": "applied"}

    def deploy_ddl(
        self, client_id: str, source_id: str, request: DeployRequest
    ) -> DeployResult:
        """Deploy converted DDL to Snowflake in dependency order."""
        key = f"{client_id}:{source_id}"
        report = _reports.get(key)
        if not report:
            return DeployResult(total=0, failed=0, results=[{"error": "No conversion report found"}])

        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env:
            return DeployResult(total=0, failed=0, results=[{"error": "No Snowflake connection configured"}])

        from app.engine.snowflake_connector import get_snowflake_connection
        conn = get_snowflake_connection(client.snowflake_env)

        results = []
        succeeded = 0
        failed = 0

        # Deployment order: Sequences → Tables → Views → Functions → Procedures → Triggers
        deploy_order = ["SEQUENCE", "TABLE", "VIEW", "FUNCTION", "PROCEDURE", "TRIGGER"]

        # Collect all DDL statements in order
        ddl_items = []

        for obj_type in deploy_order:
            if request.object_types and obj_type not in [t.upper() for t in request.object_types]:
                continue

            if obj_type == "TABLE":
                for t in report.tables:
                    if request.objects and t.source_table not in request.objects:
                        continue
                    ddl_items.append((obj_type, f"{t.source_schema}.{t.source_table}", t.snowflake_ddl))
            else:
                for o in report.objects:
                    if o.object_type != obj_type:
                        continue
                    if request.objects and o.source_name not in request.objects:
                        continue
                    ddl = o.manual_override or o.target_ddl
                    if ddl:
                        ddl_items.append((obj_type, f"{o.source_schema}.{o.source_name}", ddl))

        try:
            cur = conn.cursor()
            # Set database context
            sf = client.snowflake_env
            if sf.databases:
                cur.execute(f"USE DATABASE {sf.databases[0]}")
            if sf.schemas:
                cur.execute(f"USE SCHEMA {sf.schemas[0].schema_name}")

            for obj_type, obj_name, ddl in ddl_items:
                try:
                    # Split multi-statement DDL by semicolons (for triggers with multiple statements)
                    statements = [s.strip() for s in ddl.split(";") if s.strip() and not s.strip().startswith("--")]
                    for stmt in statements:
                        if stmt:
                            cur.execute(stmt)
                    succeeded += 1
                    results.append({
                        "object_type": obj_type,
                        "name": obj_name,
                        "status": "success",
                    })
                except Exception as e:
                    failed += 1
                    results.append({
                        "object_type": obj_type,
                        "name": obj_name,
                        "status": "failed",
                        "error": str(e),
                    })

            conn.commit()
        except Exception as e:
            results.append({"error": f"Connection error: {str(e)}"})
        finally:
            conn.close()

        return DeployResult(
            total=len(ddl_items),
            succeeded=succeeded,
            failed=failed,
            results=results,
        )

    # ═══ Object Extraction Methods ════════════════════════════

    def _extract_views(self, conn, target_db: str, target_schema: str) -> list:
        """Extract and convert all views from source database."""
        results = []
        try:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, v.name AS view_name, m.definition "
                "FROM sys.views v "
                "JOIN sys.schemas s ON v.schema_id = s.schema_id "
                "JOIN sys.sql_modules m ON v.object_id = m.object_id "
                "WHERE s.name NOT IN ('sys', 'INFORMATION_SCHEMA') "
                "ORDER BY s.name, v.name"
            ))
            for row in rows:
                schema_name, view_name, definition = row[0], row[1], row[2] or ""
                conv_result = _converter.convert_view(schema_name, view_name, definition)

                warns = [
                    ConversionWarning(
                        severity=w.severity.value if hasattr(w.severity, 'value') else w.severity,
                        object_type="VIEW",
                        object_name=f"{schema_name}.{view_name}",
                        message=w.message,
                        suggestion=w.suggestion,
                    )
                    for w in conv_result.warnings
                ]

                obj = ObjectConversion(
                    object_type="VIEW",
                    source_schema=schema_name,
                    source_name=view_name,
                    source_ddl=definition,
                    target_ddl=conv_result.converted_sql,
                    conversion_status=conv_result.status,
                    warnings=[w.message for w in conv_result.warnings],
                    notes=f"Auto-converted with {len(conv_result.warnings)} transformations",
                )
                results.append((obj, warns))
        except Exception as e:
            logger.warning(f"Failed to extract views: {e}")
        return results

    def _extract_procedures(self, conn, target_db: str, target_schema: str) -> list:
        """Extract and convert all stored procedures."""
        results = []
        try:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, p.name AS proc_name, m.definition "
                "FROM sys.procedures p "
                "JOIN sys.schemas s ON p.schema_id = s.schema_id "
                "JOIN sys.sql_modules m ON p.object_id = m.object_id "
                "WHERE s.name NOT IN ('sys', 'INFORMATION_SCHEMA') "
                "AND p.is_ms_shipped = 0 "
                "ORDER BY s.name, p.name"
            ))
            for row in rows:
                schema_name, proc_name, definition = row[0], row[1], row[2] or ""
                conv_result = _converter.convert_procedure(schema_name, proc_name, definition)

                warns = [
                    ConversionWarning(
                        severity=w.severity.value if hasattr(w.severity, 'value') else w.severity,
                        object_type="PROCEDURE",
                        object_name=f"{schema_name}.{proc_name}",
                        message=w.message,
                        suggestion=w.suggestion,
                    )
                    for w in conv_result.warnings
                ]

                obj = ObjectConversion(
                    object_type="PROCEDURE",
                    source_schema=schema_name,
                    source_name=proc_name,
                    source_ddl=definition,
                    target_ddl=conv_result.converted_sql,
                    conversion_status=conv_result.status,
                    warnings=[w.message for w in conv_result.warnings],
                    notes=f"Converted to Snowflake Scripting",
                )
                results.append((obj, warns))
        except Exception as e:
            logger.warning(f"Failed to extract procedures: {e}")
        return results

    def _extract_functions(self, conn, target_db: str, target_schema: str) -> list:
        """Extract and convert all user-defined functions."""
        results = []
        try:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, o.name AS func_name, "
                "o.type_desc, m.definition "
                "FROM sys.objects o "
                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                "JOIN sys.sql_modules m ON o.object_id = m.object_id "
                "WHERE o.type IN ('FN', 'IF', 'TF') "
                "AND s.name NOT IN ('sys', 'INFORMATION_SCHEMA') "
                "ORDER BY s.name, o.name"
            ))
            for row in rows:
                schema_name, func_name = row[0], row[1]
                type_desc = row[2] or "SQL_SCALAR_FUNCTION"
                definition = row[3] or ""

                # Determine function type
                func_type = "SCALAR"
                if "TABLE" in type_desc.upper() or "IF" in type_desc or "TF" in type_desc:
                    func_type = "TABLE"

                conv_result = _converter.convert_function(
                    schema_name, func_name, definition, func_type
                )

                warns = [
                    ConversionWarning(
                        severity=w.severity.value if hasattr(w.severity, 'value') else w.severity,
                        object_type="FUNCTION",
                        object_name=f"{schema_name}.{func_name}",
                        message=w.message,
                        suggestion=w.suggestion,
                    )
                    for w in conv_result.warnings
                ]

                obj = ObjectConversion(
                    object_type="FUNCTION",
                    source_schema=schema_name,
                    source_name=func_name,
                    source_ddl=definition,
                    target_ddl=conv_result.converted_sql,
                    conversion_status=conv_result.status,
                    warnings=[w.message for w in conv_result.warnings],
                    notes=f"{func_type} function → Snowflake UDF",
                )
                results.append((obj, warns))
        except Exception as e:
            logger.warning(f"Failed to extract functions: {e}")
        return results

    def _extract_triggers(self, conn) -> list:
        """Extract and convert all DML triggers."""
        results = []
        try:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, t.name AS trigger_name, "
                "m.definition, OBJECT_NAME(t.parent_id) AS table_name "
                "FROM sys.triggers t "
                "JOIN sys.sql_modules m ON t.object_id = m.object_id "
                "JOIN sys.objects o ON t.parent_id = o.object_id "
                "JOIN sys.schemas s ON o.schema_id = s.schema_id "
                "WHERE t.parent_class = 1 "
                "ORDER BY s.name, t.name"
            ))
            for row in rows:
                schema_name, trigger_name = row[0], row[1]
                definition = row[2] or ""
                table_name = row[3] or ""

                conv_result = _converter.convert_trigger(
                    schema_name, trigger_name, definition, table_name
                )

                warns = [
                    ConversionWarning(
                        severity=w.severity.value if hasattr(w.severity, 'value') else w.severity,
                        object_type="TRIGGER",
                        object_name=f"{schema_name}.{trigger_name}",
                        message=w.message,
                        suggestion=w.suggestion,
                    )
                    for w in conv_result.warnings
                ]

                obj = ObjectConversion(
                    object_type="TRIGGER",
                    source_schema=schema_name,
                    source_name=trigger_name,
                    source_ddl=definition,
                    target_ddl=conv_result.converted_sql,
                    conversion_status="needs_review",
                    warnings=[w.message for w in conv_result.warnings],
                    notes=f"Converted to Stream+Task on {table_name}",
                )
                results.append((obj, warns))
        except Exception as e:
            logger.warning(f"Failed to extract triggers: {e}")
        return results

    def _extract_sequences(self, conn) -> list:
        """Extract and convert all sequences."""
        results = []
        try:
            rows = conn.execute(text(
                "SELECT s.name AS schema_name, seq.name AS seq_name, "
                "seq.start_value, seq.increment, seq.minimum_value, seq.maximum_value "
                "FROM sys.sequences seq "
                "JOIN sys.schemas s ON seq.schema_id = s.schema_id "
                "WHERE s.name NOT IN ('sys', 'INFORMATION_SCHEMA') "
                "ORDER BY s.name, seq.name"
            ))
            for row in rows:
                schema_name, seq_name = row[0], row[1]
                start_val = int(row[2]) if row[2] else 1
                increment = int(row[3]) if row[3] else 1

                conv_result = _converter.convert_sequence(
                    schema_name, seq_name, start_val, increment
                )

                source_ddl = (
                    f"CREATE SEQUENCE [{schema_name}].[{seq_name}] "
                    f"START WITH {start_val} INCREMENT BY {increment}"
                )

                obj = ObjectConversion(
                    object_type="SEQUENCE",
                    source_schema=schema_name,
                    source_name=seq_name,
                    source_ddl=source_ddl,
                    target_ddl=conv_result.converted_sql,
                    conversion_status="auto",
                    warnings=[],
                    notes=f"START={start_val}, INCREMENT={increment}",
                )
                results.append((obj, []))
        except Exception as e:
            logger.warning(f"Failed to extract sequences: {e}")
        return results

    def _get_cluster_key(self, conn, schema: str, table: str) -> List[str]:
        """Get clustered index columns to suggest as Snowflake clustering key."""
        try:
            rows = conn.execute(text(
                f"SELECT COL_NAME(ic.object_id, ic.column_id) "
                f"FROM sys.indexes i "
                f"JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id "
                f"JOIN sys.objects o ON i.object_id = o.object_id "
                f"JOIN sys.schemas s ON o.schema_id = s.schema_id "
                f"WHERE i.type_desc = 'CLUSTERED' "
                f"AND s.name = '{schema}' AND o.name = '{table}' "
                f"ORDER BY ic.key_ordinal"
            ))
            return [row[0].upper() for row in rows if row[0]]
        except Exception:
            return []

    @staticmethod
    def _generate_ddl(
        db: str, schema: str, table: str, columns: list[ColumnConversion],
        cluster_columns: list[str] = None,
    ) -> str:
        cols = ",\n  ".join(
            f"{c.target_column} {c.target_data_type}" for c in columns
        )
        ddl = f"CREATE TABLE IF NOT EXISTS {db}.{schema}.{table} (\n  {cols}\n)"
        if cluster_columns:
            ddl += f"\nCLUSTER BY ({', '.join(cluster_columns)})"
        ddl += ";"
        return ddl

    def export_excel(self, report: ConversionReport) -> bytes:
        """Generate a styled multi-sheet Excel workbook from a conversion report."""
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter
        import io

        wb = Workbook()
        thin = Side(style="thin", color="DEE2E6")
        border = Border(top=thin, left=thin, right=thin, bottom=thin)
        hdr_font = Font(bold=True, color="FFFFFF", size=10)
        hdr_fill = PatternFill(start_color="29B5E8", end_color="29B5E8", fill_type="solid")
        warn_fill = PatternFill(start_color="FFF3CD", end_color="FFF3CD", fill_type="solid")
        wrap = Alignment(wrap_text=True, vertical="top")

        def _style_header(ws, cols):
            for ci, col in enumerate(cols, 1):
                c = ws.cell(row=1, column=ci, value=col)
                c.font = hdr_font
                c.fill = hdr_fill
                c.alignment = Alignment(horizontal="center", vertical="center")
                c.border = border
            ws.freeze_panes = "A2"

        def _add_row(ws, row_idx, values):
            for ci, v in enumerate(values, 1):
                c = ws.cell(row=row_idx, column=ci, value=v)
                c.border = border
                c.alignment = wrap

        def _auto_width(ws):
            for col in ws.columns:
                max_len = 0
                col_letter = get_column_letter(col[0].column)
                for cell in col:
                    if cell.value:
                        max_len = max(max_len, min(len(str(cell.value)), 60))
                ws.column_dimensions[col_letter].width = max(max_len + 2, 12)

        # ── Sheet 1: Summary ──
        ws1 = wb.active
        ws1.title = "Summary"
        summary_cols = ["Metric", "Value"]
        _style_header(ws1, summary_cols)
        summary_rows = [
            ["Source ID", report.source_id],
            ["Total Objects Converted", (report.tables_converted or 0) + (report.views_converted or 0) +
             (report.procedures_converted or 0) + (report.functions_converted or 0) +
             (report.triggers_converted or 0) + (report.sequences_converted or 0)],
            ["Tables", report.tables_converted or 0],
            ["Views", report.views_converted or 0],
            ["Stored Procedures", report.procedures_converted or 0],
            ["Functions", report.functions_converted or 0],
            ["Triggers", report.triggers_converted or 0],
            ["Sequences", report.sequences_converted or 0],
            ["Auto-Converted", report.auto_converted or 0],
            ["Needs Review", report.needs_review or 0],
            ["Total Warnings", len(report.warnings) if report.warnings else 0],
        ]
        for ri, row in enumerate(summary_rows, 2):
            _add_row(ws1, ri, row)
        _auto_width(ws1)

        # ── Sheet 2: Tables ──
        ws2 = wb.create_sheet("Tables")
        table_cols = ["Schema", "Table", "Target Table", "Columns", "Clustering Key", "Snowflake DDL"]
        _style_header(ws2, table_cols)
        for ri, t in enumerate(report.tables, 2):
            _add_row(ws2, ri, [
                t.source_schema,
                t.source_table,
                t.target_table,
                len(t.columns),
                ", ".join(t.clustering_columns) if t.clustering_columns else "—",
                t.snowflake_ddl,
            ])
        _auto_width(ws2)

        # ── Sheet 3: Column Mappings ──
        ws3 = wb.create_sheet("Column Mappings")
        col_cols = ["Table", "Source Column", "Source Type", "Target Column", "Target Type"]
        _style_header(ws3, col_cols)
        ri = 2
        for t in report.tables:
            for c in t.columns:
                _add_row(ws3, ri, [
                    t.source_table, c.source_column, c.source_data_type,
                    c.target_column, c.target_data_type,
                ])
                ri += 1
        _auto_width(ws3)

        # ── Sheet 4: Views ──
        views = [o for o in (report.objects or []) if o.object_type == "VIEW"]
        ws4 = wb.create_sheet("Views")
        obj_cols = ["Schema", "Name", "Status", "Source DDL", "Target DDL", "Warnings"]
        _style_header(ws4, obj_cols)
        for ri, o in enumerate(views, 2):
            _add_row(ws4, ri, [
                o.source_schema, o.source_name, o.conversion_status,
                o.source_ddl, o.target_ddl,
                "; ".join(o.warnings) if o.warnings else "",
            ])
        _auto_width(ws4)

        # ── Sheet 5: Stored Procedures ──
        procs = [o for o in (report.objects or []) if o.object_type == "PROCEDURE"]
        ws5 = wb.create_sheet("Procedures")
        _style_header(ws5, obj_cols)
        for ri, o in enumerate(procs, 2):
            _add_row(ws5, ri, [
                o.source_schema, o.source_name, o.conversion_status,
                o.source_ddl, o.target_ddl,
                "; ".join(o.warnings) if o.warnings else "",
            ])
        _auto_width(ws5)

        # ── Sheet 6: Functions ──
        funcs = [o for o in (report.objects or []) if o.object_type == "FUNCTION"]
        ws6 = wb.create_sheet("Functions")
        _style_header(ws6, obj_cols)
        for ri, o in enumerate(funcs, 2):
            _add_row(ws6, ri, [
                o.source_schema, o.source_name, o.conversion_status,
                o.source_ddl, o.target_ddl,
                "; ".join(o.warnings) if o.warnings else "",
            ])
        _auto_width(ws6)

        # ── Sheet 7: Triggers ──
        triggers = [o for o in (report.objects or []) if o.object_type == "TRIGGER"]
        ws7 = wb.create_sheet("Triggers")
        _style_header(ws7, obj_cols)
        for ri, o in enumerate(triggers, 2):
            _add_row(ws7, ri, [
                o.source_schema, o.source_name, o.conversion_status,
                o.source_ddl, o.target_ddl,
                "; ".join(o.warnings) if o.warnings else "",
            ])
        _auto_width(ws7)

        # ── Sheet 8: Sequences ──
        seqs = [o for o in (report.objects or []) if o.object_type == "SEQUENCE"]
        ws8 = wb.create_sheet("Sequences")
        _style_header(ws8, obj_cols)
        for ri, o in enumerate(seqs, 2):
            _add_row(ws8, ri, [
                o.source_schema, o.source_name, o.conversion_status,
                o.source_ddl, o.target_ddl,
                "; ".join(o.warnings) if o.warnings else "",
            ])
        _auto_width(ws8)

        # ── Sheet 9: Warnings ──
        ws9 = wb.create_sheet("Warnings")
        warn_cols = ["Severity", "Object Type", "Object Name", "Message", "Suggestion"]
        _style_header(ws9, warn_cols)
        for ri, w in enumerate(report.warnings or [], 2):
            _add_row(ws9, ri, [
                w.severity if hasattr(w, 'severity') else "",
                w.object_type if hasattr(w, 'object_type') else "",
                w.object_name if hasattr(w, 'object_name') else "",
                w.message if hasattr(w, 'message') else str(w),
                w.suggestion if hasattr(w, 'suggestion') else "",
            ])
            # Highlight warning rows
            for ci in range(1, 6):
                ws9.cell(row=ri, column=ci).fill = warn_fill
        _auto_width(ws9)

        # ── Sheet 10: Data Type Mappings ──
        ws10 = wb.create_sheet("Type Mappings")
        type_cols = ["Source Type", "→", "Snowflake Type"]
        _style_header(ws10, type_cols)
        for ri, m in enumerate(report.type_mappings or [], 2):
            _add_row(ws10, ri, [m.source_type, "→", m.target_type])
        _auto_width(ws10)

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()
