"""SQL Converter Engine – Snowflake SQL → Fabric Warehouse (T-SQL) syntax
transformation.

Companion to ``sql_converter.py`` (which converts the other direction,
T-SQL → Snowflake, for the sql_server/azure_sql → snowflake path). This
module handles the Snowflake → Fabric path's "ConvertSqltoFabric" tab:
converting Snowflake views, stored procedures and user-defined functions
into Fabric Warehouse-compatible T-SQL.

Regex-based, best-effort — mirrors the review-status philosophy of
sql_converter.py (auto / needs_review / manual) rather than attempting a
full SQL parser. Functions are always flagged "manual" because Fabric
Warehouse does not currently support user-defined functions (scalar or
table-valued); the generated SQL is still shown as a reference starting
point (e.g. to hand-convert into a view, inline CTE, or a Fabric notebook
PySpark UDF).
"""

from __future__ import annotations

import re
from typing import List, Tuple

from app.engine.sql_converter import ConversionResult, ConversionSeverity, ConversionWarning

# ── Function / expression rewrites (Snowflake → T-SQL) ─────────────
_FUNCTION_REWRITES: List[Tuple[str, str, str]] = [
    (r"\bIFF\s*\(", "IIF(", "IFF → IIF"),
    (r"\bLISTAGG\s*\(", "STRING_AGG(", "LISTAGG → STRING_AGG (verify separator argument order)"),
    (r"\bCURRENT_TIMESTAMP\s*\(\s*\)", "GETDATE()", "CURRENT_TIMESTAMP() → GETDATE()"),
    (r"\bCURRENT_DATE\s*\(\s*\)", "CAST(GETDATE() AS DATE)", "CURRENT_DATE() → CAST(GETDATE() AS DATE)"),
    (r"\bUUID_STRING\s*\(\s*\)", "CONVERT(VARCHAR(36), NEWID())", "UUID_STRING() → NEWID()"),
    (r"\bPOSITION\s*\(", "CHARINDEX(", "POSITION → CHARINDEX (note: argument order differs)"),
    (r"\bLENGTH\s*\(", "LEN(", "LENGTH → LEN"),
    (r"\bOCTET_LENGTH\s*\(", "DATALENGTH(", "OCTET_LENGTH → DATALENGTH"),
    (r"\bTO_CHAR\s*\(", "FORMAT(", "TO_CHAR → FORMAT"),
    (r"\bTO_VARCHAR\s*\(", "CONVERT(VARCHAR, ", "TO_VARCHAR → CONVERT(VARCHAR, ...)"),
    (r"\bNVL\s*\(", "ISNULL(", "NVL → ISNULL"),
    (r"\bBOOLOR_AGG\s*\(", "MAX(", "BOOLOR_AGG → MAX (boolean OR aggregate approximation)"),
    (r"\bBOOLAND_AGG\s*\(", "MIN(", "BOOLAND_AGG → MIN (boolean AND aggregate approximation)"),
]

# Patterns that have no direct Fabric Warehouse T-SQL equivalent — flagged
# for manual review rather than rewritten.
_UNSUPPORTED_PATTERNS: List[Tuple[str, str]] = [
    (r"\bOBJECT_CONSTRUCT\s*\(", "OBJECT_CONSTRUCT has no T-SQL equivalent — consider FOR JSON / JSON_QUERY, or redesign in a notebook."),
    (r"\bARRAY_AGG\s*\(", "ARRAY_AGG has no direct T-SQL equivalent — consider STRING_AGG or FOR JSON PATH."),
    (r"\bFLATTEN\s*\(", "FLATTEN (lateral array expansion) has no T-SQL equivalent — needs manual redesign (e.g. OPENJSON/CROSS APPLY)."),
    (r"\bDIV0\s*\(", "DIV0 has no T-SQL equivalent — use NULLIF(denominator, 0) with a manual CASE/division rewrite."),
    (r"\bQUALIFY\b", "QUALIFY is not supported in T-SQL — wrap the query in an outer SELECT that filters on a window-function column instead."),
    (r"\bTABLESAMPLE\b|\bSAMPLE\s*\(", "SAMPLE/TABLESAMPLE syntax differs in T-SQL (TABLESAMPLE with different clause structure) — verify manually."),
    (r"\bAT\s*\(\s*(?:TIMESTAMP|OFFSET|STATEMENT)\s*=>", "Time Travel (AT/BEFORE) has no Fabric Warehouse equivalent — remove or redesign."),
    (r"\$\$", "Snowflake $$ string/body delimiters were removed — verify the resulting body is syntactically valid T-SQL."),
]

_TRY_CONVERT_PATTERNS: List[Tuple[str, str]] = [
    (r"\bTRY_TO_NUMBER\s*\(", "TRY_CAST("),
    (r"\bTRY_TO_DECIMAL\s*\(", "TRY_CAST("),
    (r"\bTRY_TO_DOUBLE\s*\(", "TRY_CAST("),
    (r"\bTRY_TO_DATE\s*\(", "TRY_CAST("),
    (r"\bTRY_TO_TIMESTAMP\s*\(", "TRY_CAST("),
]

_LANGUAGES_NOT_CONVERTIBLE = {"JAVASCRIPT", "PYTHON", "JAVA", "SCALA"}


class FabricSqlConverter:
    """Converts Snowflake SQL (views/procedures/functions) to Fabric
    Warehouse T-SQL using regex-based rules."""

    # ── Shared expression-level conversion ──────────────────
    def convert_expression(self, sql: str) -> ConversionResult:
        warnings: List[ConversionWarning] = []
        converted = sql

        for pattern, repl, note in _FUNCTION_REWRITES:
            if re.search(pattern, converted, re.IGNORECASE):
                converted = re.sub(pattern, repl, converted, flags=re.IGNORECASE)
                warnings.append(ConversionWarning(severity=ConversionSeverity.INFO, message=note))

        for pattern, repl in _TRY_CONVERT_PATTERNS:
            if re.search(pattern, converted, re.IGNORECASE):
                converted = re.sub(pattern, repl, converted, flags=re.IGNORECASE)
                warnings.append(ConversionWarning(
                    severity=ConversionSeverity.WARNING,
                    message="TRY_TO_* → TRY_CAST(expr AS type) — add the target type manually (Snowflake infers it; T-SQL requires it explicitly).",
                ))

        for pattern, message in _UNSUPPORTED_PATTERNS:
            if re.search(pattern, converted, re.IGNORECASE):
                warnings.append(ConversionWarning(severity=ConversionSeverity.WARNING, message=message))

        # Double-quoted identifiers → bracket-quoted (Snowflake "col" → T-SQL [col])
        if re.search(r'"[A-Za-z_][A-Za-z0-9_]*"', converted):
            converted = re.sub(r'"([A-Za-z_][A-Za-z0-9_]*)"', r"[\1]", converted)
            warnings.append(ConversionWarning(severity=ConversionSeverity.INFO, message='Double-quoted identifiers → bracket-quoted ("x" → [x])'))

        # LIMIT n → flag for manual TOP n relocation (position differs)
        if re.search(r"\bLIMIT\s+\d+\b", converted, re.IGNORECASE):
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.WARNING,
                message="LIMIT n has no direct T-SQL equivalent — move to TOP n immediately after SELECT.",
            ))

        converted = re.sub(r"\n{3,}", "\n\n", converted).strip()
        status = "needs_review" if any(w.severity != ConversionSeverity.INFO for w in warnings) else "auto"
        return ConversionResult(converted_sql=converted, warnings=warnings, status=status)

    # ── Views ────────────────────────────────────────────────
    def convert_view(self, schema: str, name: str, definition: str) -> ConversionResult:
        body = definition
        body = re.sub(
            r"CREATE\s+(OR\s+REPLACE\s+)?(SECURE\s+)?VIEW\s+[\w.\"]+\s*(\([^)]*\)\s*)?(COMMENT\s*=\s*'[^']*'\s*)?AS\s+",
            "", body, count=1, flags=re.IGNORECASE | re.DOTALL,
        )
        result = self.convert_expression(body)
        final_sql = f"CREATE OR ALTER VIEW [{schema}].[{name}] AS\n{result.converted_sql}"
        return ConversionResult(converted_sql=final_sql, warnings=result.warnings, status=result.status)

    # ── Stored Procedures ────────────────────────────────────
    def convert_procedure(self, schema: str, name: str, definition: str, language: str = "SQL") -> ConversionResult:
        warnings: List[ConversionWarning] = []

        if language.upper() in _LANGUAGES_NOT_CONVERTIBLE:
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.ERROR,
                message=f"Snowflake {language.upper()} stored procedures cannot be auto-converted; rewrite as a T-SQL procedure or a Fabric notebook.",
            ))
            commented = "\n".join(f"-- {ln}" for ln in definition.splitlines())
            final_sql = (
                f"-- MANUAL CONVERSION REQUIRED ({language.upper()} procedure)\n"
                f"-- Original Snowflake definition, commented out for reference:\n{commented}"
            )
            return ConversionResult(converted_sql=final_sql, warnings=warnings, status="manual")

        body = definition
        # Extract the $$-delimited (or AS ... ;) body
        dollar_match = re.search(r"\$\$(.*)\$\$", body, re.DOTALL)
        if dollar_match:
            body = dollar_match.group(1)

        # LET var TYPE := expr;  →  DECLARE @var TYPE = expr;
        declared_vars = re.findall(r"\bLET\s+(\w+)\s+[\w(),.]*\s*:=", body, re.IGNORECASE)
        body = re.sub(r"\bLET\s+(\w+)\s+([\w(),.]*)\s*:=", r"DECLARE @\1 \2 =", body, flags=re.IGNORECASE)
        body = body.replace(":=", "=")

        # Prefix bare references to declared variables with @
        for var in set(declared_vars):
            body = re.sub(rf"(?<!@)\b{re.escape(var)}\b", f"@{var}", body)

        if re.search(r"\bRETURN\s+\S", body, re.IGNORECASE):
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.WARNING,
                message="T-SQL procedures cannot RETURN a value directly — use an OUTPUT parameter or a SELECT statement instead.",
            ))

        # BEGIN ... EXCEPTION WHEN OTHER THEN ... END → BEGIN TRY/CATCH scaffold
        if re.search(r"\bEXCEPTION\s+WHEN\b", body, re.IGNORECASE):
            body = re.sub(r"\bEXCEPTION\s+WHEN\s+OTHER\s+THEN\b", "END TRY\nBEGIN CATCH", body, flags=re.IGNORECASE)
            body = "BEGIN TRY\n" + body
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.WARNING,
                message="Snowflake EXCEPTION block converted to a BEGIN TRY/CATCH scaffold — verify error-handling logic manually.",
            ))

        result = self.convert_expression(body)
        proc_body = result.converted_sql
        warnings.extend(result.warnings)

        final_sql = f"CREATE OR ALTER PROCEDURE [{schema}].[{name}]\nAS\nBEGIN\n{proc_body.strip()}\nEND;"
        status = "needs_review" if any(w.severity != ConversionSeverity.INFO for w in warnings) else "auto"
        return ConversionResult(converted_sql=final_sql, warnings=warnings, status=status)

    # ── Functions (always manual — Fabric Warehouse has no UDFs) ────
    def convert_function(self, schema: str, name: str, definition: str, func_type: str = "SCALAR", language: str = "SQL") -> ConversionResult:
        warnings = [ConversionWarning(
            severity=ConversionSeverity.ERROR,
            message="Fabric Warehouse does not currently support user-defined functions (scalar or table-valued). "
                    "Reimplement this logic as a view, inline CTE/expression, or a Fabric notebook (PySpark) transformation.",
        )]

        if language.upper() in _LANGUAGES_NOT_CONVERTIBLE:
            commented = "\n".join(f"-- {ln}" for ln in definition.splitlines())
            final_sql = (
                f"-- MANUAL CONVERSION REQUIRED ({language.upper()} function — no Fabric Warehouse UDF support)\n"
                f"-- Original Snowflake definition, commented out for reference:\n{commented}"
            )
            return ConversionResult(converted_sql=final_sql, warnings=warnings, status="manual")

        body = definition
        dollar_match = re.search(r"\$\$(.*)\$\$", body, re.DOTALL)
        if dollar_match:
            body = dollar_match.group(1)
        result = self.convert_expression(body)
        warnings.extend(result.warnings)

        final_sql = (
            f"-- MANUAL CONVERSION REQUIRED — Fabric Warehouse has no user-defined function support.\n"
            f"-- Best-effort reference translation of the Snowflake {func_type.upper()} function body:\n"
            f"-- (adapt into a view / CTE / notebook as appropriate)\n{result.converted_sql.strip()}"
        )
        return ConversionResult(converted_sql=final_sql, warnings=warnings, status="manual")

    # ── T-SQL sources (Azure SQL / SQL Server / Synapse) ─────
    # The source is already T-SQL, so the job is to make the CREATE
    # statement re-runnable and flag features Fabric Warehouse lacks.
    def _tsql_checks(self, body: str) -> List[ConversionWarning]:
        out: List[ConversionWarning] = []
        for pattern, message in _TSQL_UNSUPPORTED_PATTERNS:
            if re.search(pattern, body or "", re.IGNORECASE):
                out.append(ConversionWarning(severity=ConversionSeverity.WARNING, message=message))
        return out

    @staticmethod
    def _status(warnings: List[ConversionWarning]) -> str:
        return "needs_review" if any(w.severity != ConversionSeverity.INFO for w in warnings) else "auto"

    def convert_tsql_view(self, schema: str, name: str, definition: str) -> ConversionResult:
        definition = definition or ""
        # First CREATE header, wherever it is (sys.sql_modules keeps any
        # comment block written above it, which we keep too).
        m = re.search(
            r"\bCREATE\s+(OR\s+ALTER\s+)?VIEW\s+[^\s(]+(\s*\([^)]*\))?\s*(WITH\s+[\w,\s]+?\s+)?AS\s+",
            definition, flags=re.IGNORECASE | re.DOTALL,
        )
        lead, body = (definition[:m.start()].strip(), definition[m.end():]) if m else ("", definition)
        warnings = self._tsql_checks(body)
        if not m:
            warnings.append(ConversionWarning(severity=ConversionSeverity.WARNING,
                                              message="Could not find the CREATE VIEW header — check the statement."))
        if re.search(r"\bWITH\s+SCHEMABINDING\b", definition, re.IGNORECASE):
            warnings.append(ConversionWarning(severity=ConversionSeverity.INFO, message="WITH SCHEMABINDING removed."))
        final_sql = (lead + "\n" if lead else "") + f"CREATE OR ALTER VIEW [{schema}].[{name}] AS\n{body.strip()}"
        return ConversionResult(converted_sql=final_sql, warnings=warnings, status=self._status(warnings))

    def convert_tsql_procedure(self, schema: str, name: str, definition: str) -> ConversionResult:
        converted, n = re.subn(
            r"\bCREATE\s+(OR\s+ALTER\s+)?PROC(EDURE)?\s+[^\s(]+",
            f"CREATE OR ALTER PROCEDURE [{schema}].[{name}]",
            definition or "", count=1, flags=re.IGNORECASE,
        )
        warnings = self._tsql_checks(converted)
        if not n:
            warnings.append(ConversionWarning(severity=ConversionSeverity.WARNING,
                                              message="Could not find the CREATE PROCEDURE header — check the statement."))
        return ConversionResult(converted_sql=converted.strip(), warnings=warnings, status=self._status(warnings))

    def convert_tsql_function(self, schema: str, name: str, definition: str) -> ConversionResult:
        warnings = [ConversionWarning(
            severity=ConversionSeverity.ERROR,
            message="Fabric Warehouse does not currently support user-defined functions. "
                    "Reimplement this logic as a view, inline expression, or a Fabric notebook.",
        )]
        commented = "\n".join(f"-- {ln}" for ln in (definition or "").splitlines())
        final_sql = ("-- MANUAL CONVERSION REQUIRED — Fabric Warehouse has no user-defined function support.\n"
                     f"-- Original definition, for reference:\n{commented}")
        return ConversionResult(converted_sql=final_sql, warnings=warnings, status="manual")


# T-SQL features Fabric Warehouse does not support (flagged, not rewritten).
_TSQL_UNSUPPORTED_PATTERNS: List[Tuple[str, str]] = [
    (r"\bIDENTITY\s*\(", "IDENTITY columns are not supported in Fabric Warehouse — generate keys another way."),
    (r"\bCURSOR\s+(LOCAL|GLOBAL|FOR|FORWARD_ONLY|FAST_FORWARD|STATIC|KEYSET|DYNAMIC)\b",
     "Cursors are not supported in Fabric Warehouse — rewrite as set-based SQL or a WHILE loop."),
    (r"\bCREATE\s+TRIGGER\b", "Triggers are not supported in Fabric Warehouse."),
    (r"\bFOR\s+XML\b", "FOR XML is not supported in Fabric Warehouse — consider FOR JSON or STRING_AGG."),
    (r"\bOPENQUERY\b|\bOPENDATASOURCE\b|\bOPENXML\b", "OPENQUERY / OPENDATASOURCE / OPENXML are not supported in Fabric Warehouse."),
    (r"\bNEWSEQUENTIALID\s*\(", "NEWSEQUENTIALID() is not supported — use NEWID()."),
    (r"(@\w+\s+|\bAS\s+)(n?text|image)\b", "text / ntext / image types are not supported — use varchar(max) / varbinary(max)."),
    (r"\bNOLOCK\b", "Table hints such as NOLOCK are not supported by Fabric Warehouse — remove them."),
    (r"\[?\w+\]?\.\[?\w+\]?\.\[?\w+\]?\.\[?\w+\]?(?=\s|$|\))", "Four-part (linked server) names are not supported in Fabric Warehouse."),
]
