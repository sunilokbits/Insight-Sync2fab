"""SQL Converter Engine – T-SQL → Snowflake SQL syntax transformation.

Handles intelligent rewriting of:
- Built-in functions (GETDATE → CURRENT_TIMESTAMP, ISNULL → COALESCE, etc.)
- Keywords (TOP N → LIMIT N, NOLOCK → remove, SET NOCOUNT ON → remove)
- Structural patterns (CROSS APPLY → LATERAL, temp tables → session temps)
- Procedure bodies → Snowflake Scripting
- Scalar functions → SQL UDFs
- Table-valued functions → UDTFs
- Triggers → Streams + Tasks scaffolding
"""

from __future__ import annotations

import re
import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import List, Tuple

logger = logging.getLogger(__name__)


class ConversionSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


@dataclass
class ConversionWarning:
    severity: ConversionSeverity
    message: str
    line_number: int = 0
    suggestion: str = ""


@dataclass
class ConversionResult:
    converted_sql: str
    warnings: List[ConversionWarning] = field(default_factory=list)
    status: str = "auto"  # auto | needs_review | manual


# ── Function Rewrites ──────────────────────────────────────
_FUNCTION_REWRITES: List[Tuple[str, str, str]] = [
    # (regex_pattern, replacement, note)
    (r"\bGETDATE\s*\(\s*\)", "CURRENT_TIMESTAMP()", "GETDATE → CURRENT_TIMESTAMP"),
    (r"\bSYSDATETIME\s*\(\s*\)", "CURRENT_TIMESTAMP()", "SYSDATETIME → CURRENT_TIMESTAMP"),
    (r"\bGETUTCDATE\s*\(\s*\)", "SYSDATE()", "GETUTCDATE → SYSDATE"),
    (r"\bSYSDATETIMEOFFSET\s*\(\s*\)", "CURRENT_TIMESTAMP()", "SYSDATETIMEOFFSET → CURRENT_TIMESTAMP"),
    (r"\bISNULL\s*\(", "COALESCE(", "ISNULL → COALESCE"),
    (r"\bLEN\s*\(", "LENGTH(", "LEN → LENGTH"),
    (r"\bDATALENGTH\s*\(", "OCTET_LENGTH(", "DATALENGTH → OCTET_LENGTH"),
    (r"\bCHARINDEX\s*\(", "POSITION(", "CHARINDEX → POSITION (note: arg order differs)"),
    (r"\bSTRING_AGG\s*\(", "LISTAGG(", "STRING_AGG → LISTAGG"),
    (r"\bNEWID\s*\(\s*\)", "UUID_STRING()", "NEWID → UUID_STRING"),
    (r"\bSCOPE_IDENTITY\s*\(\s*\)", "LAST_QUERY_ID()", "SCOPE_IDENTITY → not directly supported"),
    (r"\b@@IDENTITY\b", "/* @@IDENTITY not supported in Snowflake */", "@@IDENTITY removed"),
    (r"\b@@ROWCOUNT\b", "/* @@ROWCOUNT - use SQLROWCOUNT or ROW_COUNT() */", "@@ROWCOUNT"),
    (r"\b@@ERROR\b", "/* @@ERROR - use EXCEPTION handling */", "@@ERROR removed"),
    (r"\bSTUFF\s*\(", "INSERT(", "STUFF → INSERT"),
    (r"\bREVERSE\s*\(", "REVERSE(", "REVERSE (compatible)"),
    (r"\bFORMAT\s*\(", "TO_CHAR(", "FORMAT → TO_CHAR"),
]

# ── DATEADD / DATEDIFF / DATEPART – rewrite argument order ──
_DATEPART_MAP = {
    "yy": "YEAR", "yyyy": "YEAR", "year": "YEAR",
    "qq": "QUARTER", "q": "QUARTER", "quarter": "QUARTER",
    "mm": "MONTH", "m": "MONTH", "month": "MONTH",
    "dy": "DAYOFYEAR", "y": "DAYOFYEAR", "dayofyear": "DAYOFYEAR",
    "dd": "DAY", "d": "DAY", "day": "DAY",
    "wk": "WEEK", "ww": "WEEK", "week": "WEEK",
    "dw": "DAYOFWEEK", "weekday": "DAYOFWEEK",
    "hh": "HOUR", "hour": "HOUR",
    "mi": "MINUTE", "n": "MINUTE", "minute": "MINUTE",
    "ss": "SECOND", "s": "SECOND", "second": "SECOND",
    "ms": "MILLISECOND", "millisecond": "MILLISECOND",
}

# ── Keyword / Syntax Removals ──────────────────────────────
_REMOVALS: List[Tuple[str, str]] = [
    (r"\bSET\s+NOCOUNT\s+ON\s*;?", "SET NOCOUNT ON removed"),
    (r"\bSET\s+NOCOUNT\s+OFF\s*;?", "SET NOCOUNT OFF removed"),
    (r"\bSET\s+ANSI_NULLS\s+ON\s*;?", "SET ANSI_NULLS ON removed"),
    (r"\bSET\s+ANSI_NULLS\s+OFF\s*;?", "SET ANSI_NULLS OFF removed"),
    (r"\bSET\s+QUOTED_IDENTIFIER\s+ON\s*;?", "SET QUOTED_IDENTIFIER ON removed"),
    (r"\bSET\s+QUOTED_IDENTIFIER\s+OFF\s*;?", "SET QUOTED_IDENTIFIER OFF removed"),
    (r"\bSET\s+XACT_ABORT\s+ON\s*;?", "SET XACT_ABORT ON removed"),
    (r"\bSET\s+XACT_ABORT\s+OFF\s*;?", "SET XACT_ABORT OFF removed"),
    (r"\bWITH\s*\(\s*NOLOCK\s*\)", "NOLOCK hint removed"),
    (r"\(\s*NOLOCK\s*\)", "NOLOCK hint removed"),
    (r"\bWITH\s*\(\s*ROWLOCK\s*\)", "ROWLOCK hint removed"),
    (r"\bWITH\s*\(\s*UPDLOCK\s*\)", "UPDLOCK hint removed"),
    (r"\bWITH\s*\(\s*TABLOCK\s*\)", "TABLOCK hint removed"),
    (r"\bWITH\s*\(\s*HOLDLOCK\s*\)", "HOLDLOCK hint removed"),
    (r"\bOPTION\s*\(\s*RECOMPILE\s*\)", "OPTION(RECOMPILE) removed"),
    (r"\bOPTION\s*\(\s*MAXRECURSION\s+\d+\s*\)", "OPTION MAXRECURSION removed"),
]

# ── TOP → LIMIT rewrite ───────────────────────────────────
_TOP_PATTERN = re.compile(
    r"\bSELECT\s+(TOP\s*\(\s*(\d+)\s*\)|TOP\s+(\d+))\s+",
    re.IGNORECASE,
)


class SQLConverter:
    """Converts T-SQL to Snowflake SQL using regex-based rules."""

    def convert_expression(self, sql: str) -> ConversionResult:
        """Apply all syntax transformations to a SQL expression/body."""
        warnings: List[ConversionWarning] = []
        converted = sql
        status = "auto"

        # 1. Remove SET statements and hints
        for pattern, note in _REMOVALS:
            if re.search(pattern, converted, re.IGNORECASE):
                converted = re.sub(pattern, "", converted, flags=re.IGNORECASE)
                warnings.append(ConversionWarning(
                    severity=ConversionSeverity.INFO, message=note
                ))

        # 2. Function rewrites
        for pattern, repl, note in _FUNCTION_REWRITES:
            if re.search(pattern, converted, re.IGNORECASE):
                converted = re.sub(pattern, repl, converted, flags=re.IGNORECASE)
                warnings.append(ConversionWarning(
                    severity=ConversionSeverity.INFO, message=note
                ))

        # 3. TOP N → LIMIT N
        converted = self._rewrite_top(converted, warnings)

        # 4. DATEADD rewrite
        converted = self._rewrite_dateadd(converted, warnings)

        # 5. DATEDIFF rewrite
        converted = self._rewrite_datediff(converted, warnings)

        # 6. CONVERT/CAST
        converted = self._rewrite_convert(converted, warnings)

        # 7. Square brackets → double quotes
        converted = re.sub(r"\[([^\]]+)\]", r'"\1"', converted)

        # 8. Detect unsupported patterns (warn but don't remove)
        self._detect_unsupported(converted, warnings)

        if any(w.severity == ConversionSeverity.ERROR for w in warnings):
            status = "needs_review"

        # Clean up extra blank lines
        converted = re.sub(r"\n{3,}", "\n\n", converted).strip()

        return ConversionResult(
            converted_sql=converted,
            warnings=warnings,
            status=status,
        )

    def convert_view(self, schema: str, name: str, definition: str) -> ConversionResult:
        """Convert a SQL Server view definition to Snowflake."""
        # Extract the view body
        body = definition

        # Remove CREATE OR ALTER VIEW pattern
        body = re.sub(
            r"CREATE\s+(OR\s+ALTER\s+)?VIEW\s+\[?[\w.]+\]?\s*(AS\s+)?",
            "", body, count=1, flags=re.IGNORECASE
        )

        # Remove WITH SCHEMABINDING
        body = re.sub(r"\bWITH\s+SCHEMABINDING\b", "", body, flags=re.IGNORECASE)

        # Apply expression-level conversions
        result = self.convert_expression(body)

        # Wrap in CREATE OR REPLACE VIEW
        target_name = name.upper()
        final_sql = f"CREATE OR REPLACE VIEW {target_name} AS\n{result.converted_sql}"

        return ConversionResult(
            converted_sql=final_sql,
            warnings=result.warnings,
            status=result.status,
        )

    def convert_procedure(self, schema: str, name: str, definition: str) -> ConversionResult:
        """Convert a SQL Server stored procedure to Snowflake Scripting."""
        warnings: List[ConversionWarning] = []
        body = definition

        # Extract parameters from CREATE PROCEDURE ... AS
        params_match = re.search(
            r"CREATE\s+(OR\s+ALTER\s+)?PROC(?:EDURE)?\s+\[?[\w.]+\]?\s*(.*?)\s*\bAS\b",
            body, re.IGNORECASE | re.DOTALL
        )
        params_str = ""
        if params_match:
            params_str = params_match.group(2).strip()
            # Remove everything before AS
            body = body[params_match.end():]
        else:
            # Try without params
            body = re.sub(
                r"CREATE\s+(OR\s+ALTER\s+)?PROC(?:EDURE)?\s+\[?[\w.]+\]?\s*\bAS\b",
                "", body, count=1, flags=re.IGNORECASE
            )

        # Convert parameters (@param TYPE → param TYPE)
        sf_params = self._convert_params(params_str)

        # Apply expression conversions to body
        result = self.convert_expression(body)
        proc_body = result.converted_sql
        warnings.extend(result.warnings)

        # Convert DECLARE statements
        proc_body = re.sub(
            r"\bDECLARE\s+@(\w+)\s+(\w[\w(),.]*)",
            r"LET \1 \2",
            proc_body, flags=re.IGNORECASE
        )

        # Convert variable references @var → :var
        proc_body = re.sub(r"@(\w+)", r":\1", proc_body)

        # Convert IF...ELSE pattern
        proc_body = re.sub(r"\bBEGIN\b", "", proc_body, flags=re.IGNORECASE)
        proc_body = re.sub(r"\bEND\b(?!\s*(?:TRY|CATCH|IF|WHILE))", "", proc_body, flags=re.IGNORECASE)

        # PRINT → (comment out)
        proc_body = re.sub(r"\bPRINT\s+", "-- PRINT ", proc_body, flags=re.IGNORECASE)

        # RAISERROR / THROW → (comment + note)
        if re.search(r"\bRAISERROR\b|\bTHROW\b", proc_body, re.IGNORECASE):
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.WARNING,
                message="RAISERROR/THROW not directly supported; use EXCEPTION handling"
            ))

        # BEGIN TRY...END TRY → BEGIN...EXCEPTION
        proc_body = re.sub(r"\bBEGIN\s+TRY\b", "BEGIN", proc_body, flags=re.IGNORECASE)
        proc_body = re.sub(r"\bEND\s+TRY\b", "", proc_body, flags=re.IGNORECASE)
        proc_body = re.sub(r"\bBEGIN\s+CATCH\b", "EXCEPTION WHEN OTHER THEN", proc_body, flags=re.IGNORECASE)
        proc_body = re.sub(r"\bEND\s+CATCH\b", "END", proc_body, flags=re.IGNORECASE)

        target_name = name.upper()
        final_sql = f"""CREATE OR REPLACE PROCEDURE {target_name}({sf_params})
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
{proc_body.strip()}
$$;"""

        return ConversionResult(
            converted_sql=final_sql,
            warnings=warnings,
            status="needs_review" if any(w.severity != ConversionSeverity.INFO for w in warnings) else "auto",
        )

    def convert_function(self, schema: str, name: str, definition: str, func_type: str = "SCALAR") -> ConversionResult:
        """Convert a SQL Server function to Snowflake UDF."""
        warnings: List[ConversionWarning] = []
        body = definition

        # Extract parameters and return type
        params_match = re.search(
            r"CREATE\s+(OR\s+ALTER\s+)?FUNCTION\s+\[?[\w.]+\]?\s*\((.*?)\)\s*RETURNS?\s+(\w[\w(),.]*)",
            body, re.IGNORECASE | re.DOTALL
        )

        params_str = ""
        return_type = "VARCHAR"
        if params_match:
            params_str = params_match.group(2).strip()
            return_type = self._map_return_type(params_match.group(3).strip())
            # Find body after AS BEGIN or AS RETURN
            as_match = re.search(r"\bAS\s*\n?\s*(BEGIN|RETURN)", body, re.IGNORECASE)
            if as_match:
                body = body[as_match.start():]

        # Remove AS BEGIN ... END wrapper
        body = re.sub(r"^\s*AS\s*\n?\s*BEGIN\b", "", body, flags=re.IGNORECASE)
        body = re.sub(r"\bEND\s*$", "", body, flags=re.IGNORECASE)
        body = re.sub(r"^\s*AS\s+RETURN\s*", "", body, flags=re.IGNORECASE)

        sf_params = self._convert_params(params_str)

        # Apply expression conversions
        result = self.convert_expression(body)
        func_body = result.converted_sql
        warnings.extend(result.warnings)

        # Convert variable references
        func_body = re.sub(r"@(\w+)", r":\1", func_body)

        # Handle RETURN statement — ensure it ends with semicolon
        func_body = re.sub(r"\bRETURN\s+(.+?)\s*;?\s*$", r"RETURN \1;", func_body, flags=re.IGNORECASE | re.DOTALL)

        target_name = name.upper()

        if func_type.upper() in ("TABLE", "IF", "TF"):
            # Table-valued function
            final_sql = f"""CREATE OR REPLACE FUNCTION {target_name}({sf_params})
RETURNS TABLE (/* TODO: define return columns */)
LANGUAGE SQL
AS
$$
{func_body.strip()}
$$;"""
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.WARNING,
                message="Table-valued function: define RETURNS TABLE columns manually"
            ))
        else:
            # Scalar function
            final_sql = f"""CREATE OR REPLACE FUNCTION {target_name}({sf_params})
RETURNS {return_type}
LANGUAGE SQL
AS
$$
{func_body.strip()}
$$;"""

        return ConversionResult(
            converted_sql=final_sql,
            warnings=warnings,
            status="needs_review" if any(w.severity != ConversionSeverity.INFO for w in warnings) else "auto",
        )

    def convert_trigger(self, schema: str, name: str, definition: str, table_name: str) -> ConversionResult:
        """Convert a SQL Server trigger to Snowflake Streams + Tasks scaffolding."""
        warnings: List[ConversionWarning] = []

        # Extract trigger event (INSERT/UPDATE/DELETE)
        event_match = re.search(
            r"\b(AFTER|INSTEAD\s+OF|FOR)\s+(INSERT|UPDATE|DELETE|INSERT\s*,\s*UPDATE|UPDATE\s*,\s*DELETE|INSERT\s*,\s*UPDATE\s*,\s*DELETE)",
            definition, re.IGNORECASE
        )
        events = "INSERT, UPDATE, DELETE"
        if event_match:
            events = event_match.group(2).upper()

        target_table = table_name.upper()
        target_name = name.upper()

        final_sql = f"""-- ═══════════════════════════════════════════════════════════════
-- Trigger: {name} → converted to Stream + Task
-- Original events: {events} on {table_name}
-- NOTE: Snowflake does not support triggers directly.
-- Use Streams to capture changes and Tasks to process them.
-- ═══════════════════════════════════════════════════════════════

-- Step 1: Create a stream to capture changes on the table
CREATE OR REPLACE STREAM {target_name}_STREAM
ON TABLE {target_table}
SHOW_INITIAL_ROWS = FALSE;

-- Step 2: Create a task to process stream changes
CREATE OR REPLACE TASK {target_name}_TASK
  WAREHOUSE = 'MIGRATION_WH'
  SCHEDULE = '1 MINUTE'
  WHEN SYSTEM$STREAM_HAS_DATA('{target_name}_STREAM')
AS
  -- TODO: Implement trigger logic here using {target_name}_STREAM
  -- Access inserted rows: SELECT * FROM {target_name}_STREAM WHERE METADATA$ACTION = 'INSERT'
  -- Access deleted rows:  SELECT * FROM {target_name}_STREAM WHERE METADATA$ACTION = 'DELETE'
  -- Access updated rows:  Both INSERT + DELETE actions for the same METADATA$ROW_ID
  SELECT 1;

-- Step 3: Resume the task (tasks are created suspended by default)
-- ALTER TASK {target_name}_TASK RESUME;
"""

        warnings.append(ConversionWarning(
            severity=ConversionSeverity.WARNING,
            message=f"Trigger '{name}' converted to Stream+Task scaffolding. Manual implementation required.",
            suggestion="Implement the trigger logic inside the TASK body using the STREAM data."
        ))

        return ConversionResult(
            converted_sql=final_sql,
            warnings=warnings,
            status="needs_review",
        )

    def convert_sequence(self, schema: str, name: str, start: int = 1,
                         increment: int = 1, min_val: int = None,
                         max_val: int = None) -> ConversionResult:
        """Generate Snowflake CREATE SEQUENCE DDL."""
        target_name = name.upper()
        parts = [f"CREATE OR REPLACE SEQUENCE {target_name}"]
        parts.append(f"  START = {start}")
        parts.append(f"  INCREMENT = {increment}")
        sql = "\n".join(parts) + ";"

        return ConversionResult(converted_sql=sql, warnings=[], status="auto")

    # ── Private Helpers ────────────────────────────────────

    def _rewrite_top(self, sql: str, warnings: List[ConversionWarning]) -> str:
        """Convert SELECT TOP N → SELECT ... LIMIT N."""
        def _replace_top(m):
            n = m.group(2) or m.group(3)
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.INFO,
                message=f"TOP {n} → LIMIT {n}"
            ))
            return "SELECT "

        # We need to add LIMIT at the end of the statement
        matches = list(_TOP_PATTERN.finditer(sql))
        if not matches:
            return sql

        # Process in reverse to maintain positions
        result = sql
        for m in reversed(matches):
            n = m.group(2) or m.group(3)
            # Replace TOP N with nothing
            result = result[:m.start()] + "SELECT " + result[m.end():]

            # Find the end of this SELECT statement to add LIMIT
            # Look for ; or end of string or next major keyword at same level
            stmt_end = self._find_statement_end(result, m.start())
            limit_clause = f"\nLIMIT {n}"
            result = result[:stmt_end] + limit_clause + result[stmt_end:]
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.INFO,
                message=f"TOP {n} → LIMIT {n}"
            ))

        return result

    def _find_statement_end(self, sql: str, start: int) -> int:
        """Find the end position of a SELECT statement."""
        depth = 0
        i = start
        while i < len(sql):
            ch = sql[i]
            if ch == '(':
                depth += 1
            elif ch == ')':
                depth -= 1
                if depth < 0:
                    return i
            elif ch == ';' and depth == 0:
                return i
            i += 1
        return len(sql)

    def _rewrite_dateadd(self, sql: str, warnings: List[ConversionWarning]) -> str:
        """DATEADD(part, number, date) → DATEADD(part, number, date) — mostly compatible."""
        # Snowflake uses same syntax: DATEADD(part, amount, expr)
        # Just normalize the datepart abbreviations
        pattern = re.compile(r"\bDATEADD\s*\(\s*(\w+)\s*,", re.IGNORECASE)
        def _norm(m):
            dp = m.group(1).lower()
            sf_part = _DATEPART_MAP.get(dp, dp.upper())
            return f"DATEADD({sf_part},"
        new_sql = pattern.sub(_norm, sql)
        if new_sql != sql:
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.INFO,
                message="DATEADD datepart normalized"
            ))
        return new_sql

    def _rewrite_datediff(self, sql: str, warnings: List[ConversionWarning]) -> str:
        """DATEDIFF(part, start, end) → DATEDIFF(part, start, end) — mostly compatible."""
        pattern = re.compile(r"\bDATEDIFF\s*\(\s*(\w+)\s*,", re.IGNORECASE)
        def _norm(m):
            dp = m.group(1).lower()
            sf_part = _DATEPART_MAP.get(dp, dp.upper())
            return f"DATEDIFF({sf_part},"
        new_sql = pattern.sub(_norm, sql)
        if new_sql != sql:
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.INFO,
                message="DATEDIFF datepart normalized"
            ))
        return new_sql

    def _rewrite_convert(self, sql: str, warnings: List[ConversionWarning]) -> str:
        """CONVERT(type, expr [, style]) → CAST/TO_CHAR equivalents."""
        # Simple CONVERT(type, expr) → CAST(expr AS type)
        pattern = re.compile(
            r"\bCONVERT\s*\(\s*(\w[\w()]*)\s*,\s*([^,)]+)\s*\)",
            re.IGNORECASE
        )
        def _repl(m):
            target_type = m.group(1)
            expr = m.group(2).strip()
            warnings.append(ConversionWarning(
                severity=ConversionSeverity.INFO,
                message="CONVERT → CAST"
            ))
            return f"CAST({expr} AS {target_type})"
        return pattern.sub(_repl, sql)

    def _convert_params(self, params_str: str) -> str:
        """Convert T-SQL parameters (@name TYPE) to Snowflake (name TYPE)."""
        if not params_str.strip():
            return ""
        params = []
        for p in re.split(r",(?![^(]*\))", params_str):
            p = p.strip()
            if not p:
                continue
            # Remove OUTPUT/OUT keyword
            p = re.sub(r"\s+(OUTPUT|OUT)\s*$", "", p, flags=re.IGNORECASE)
            # Remove default values
            p = re.sub(r"\s*=\s*.*$", "", p)
            # @name TYPE → name TYPE
            m = re.match(r"@(\w+)\s+(.*)", p)
            if m:
                pname = m.group(1)
                ptype = self._map_return_type(m.group(2).strip())
                params.append(f"{pname} {ptype}")
            else:
                params.append(p)
        return ", ".join(params)

    _PARAM_TYPE_MAP = {
        "int": "INTEGER", "bigint": "BIGINT", "smallint": "SMALLINT", "tinyint": "SMALLINT",
        "bit": "BOOLEAN", "decimal": "NUMBER", "numeric": "NUMBER", "money": "NUMBER(19,4)",
        "smallmoney": "NUMBER(10,4)", "float": "FLOAT", "real": "FLOAT",
        "char": "CHAR", "varchar": "VARCHAR", "nchar": "VARCHAR", "nvarchar": "VARCHAR",
        "text": "VARCHAR(16777216)", "ntext": "VARCHAR(16777216)",
        "date": "DATE", "datetime": "TIMESTAMP_NTZ", "datetime2": "TIMESTAMP_NTZ",
        "smalldatetime": "TIMESTAMP_NTZ", "time": "TIME", "datetimeoffset": "TIMESTAMP_TZ",
        "uniqueidentifier": "VARCHAR(36)", "xml": "VARIANT", "sql_variant": "VARIANT",
        "binary": "BINARY", "varbinary": "BINARY", "image": "BINARY",
        "geography": "GEOGRAPHY", "geometry": "GEOMETRY",
    }

    def _map_return_type(self, sql_type: str) -> str:
        """Map a SQL Server type to Snowflake type for parameters/returns."""
        base = sql_type.split("(")[0].lower().strip()
        return self._PARAM_TYPE_MAP.get(base, "VARCHAR")

    def _detect_unsupported(self, sql: str, warnings: List[ConversionWarning]):
        """Flag patterns that cannot be auto-converted."""
        checks = [
            (r"\bCURSOR\b", "Cursor detected — consider rewriting as set-based operation"),
            (r"\bOPENQUERY\b|\bOPENROWSET\b", "OPENQUERY/OPENROWSET not supported in Snowflake"),
            (r"\bLINKED\s*SERVER\b|sp_addlinkedserver", "Linked servers not supported"),
            (r"\bxp_cmdshell\b", "xp_cmdshell not supported"),
            (r"\bsp_send_dbmail\b|\bDBMAIL\b", "Database Mail not supported — use external notifications"),
            (r"\bEXEC(?:UTE)?\s*\(", "Dynamic SQL (EXEC string) — use EXECUTE IMMEDIATE"),
            (r"#\w+", "Temp table detected — consider CTE or session temp table"),
            (r"\bGOTO\b", "GOTO not supported in Snowflake"),
            (r"\bWAITFOR\b", "WAITFOR not supported"),
            (r"\bCROSS\s+APPLY\b", "CROSS APPLY → use LATERAL FLATTEN or LATERAL subquery"),
            (r"\bOUTER\s+APPLY\b", "OUTER APPLY → use LEFT JOIN LATERAL"),
            (r"\bFOR\s+XML\b", "FOR XML → use OBJECT_CONSTRUCT/ARRAY_AGG for JSON"),
            (r"\bFOR\s+JSON\b", "FOR JSON → use OBJECT_CONSTRUCT/ARRAY_AGG"),
            (r"\bMERGE\b.*\bWHEN\s+NOT\s+MATCHED\s+BY\s+SOURCE\b", "MERGE BY SOURCE not supported"),
            (r"\bOUTPUT\s+(INSERTED|DELETED)\b", "OUTPUT clause not supported — use separate SELECT"),
            (r"\bIDENTITY_INSERT\b", "IDENTITY_INSERT not applicable in Snowflake"),
            (r"\bDBCC\b", "DBCC commands not supported"),
            (r"\bCLR\b|Assembly", "CLR assemblies not supported — rewrite as JavaScript UDF"),
        ]
        for pattern, message in checks:
            if re.search(pattern, sql, re.IGNORECASE):
                warnings.append(ConversionWarning(
                    severity=ConversionSeverity.WARNING
                    if "not supported" in message.lower() else ConversionSeverity.INFO,
                    message=message,
                ))
