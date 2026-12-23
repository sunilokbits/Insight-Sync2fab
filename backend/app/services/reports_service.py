"""Reports Service – queries METACONFIGDB for migration metadata and schedule
history, computes KPIs / charts, and generates Excel + PDF exports."""

from __future__ import annotations

import io
import logging
from collections import defaultdict
from datetime import datetime, timezone
from typing import List, Optional

from app.models.reports_model import (
    MigrationMetaRow,
    ReportData,
    ReportFilter,
    ReportSummary,
    ScheduleHistoryRow,
)
from app.services.client_service import ClientService
from app.services.control_store import (
    ControlStore,
    METADATA_JOB_RUN as _MDT_JOB_RUN,
    METADATA_JOB_RUN_TABLE as _MDT_JOB_RUN_TABLE,
    JOB_SCHEDULES as _JOB_SCHEDULES,
    SCHEDULE_HISTORY as _SCHEDULE_HISTORY,
)
from app.engine.snowflake_connector import get_snowflake_connection

from app.services.migration_path_service import MigrationPathService

logger = logging.getLogger(__name__)
_client_svc = ClientService()

META_DB = "METACONFIGDB"
META_SCHEMA = "MIGRATION_METADATA"
META_TABLE = "MIGRATION_METADATA"
SCHED_TABLE = "SCHEDULE_HISTORY"


def _parse_iso(val) -> Optional[datetime]:
    """Best-effort ISO-8601 string -> datetime, tolerating '' / None / a
    trailing 'Z'. Never raises — LH_Control stores these as plain text."""
    if not val or not isinstance(val, str):
        return None
    try:
        return datetime.fromisoformat(val.replace("Z", "+00:00"))
    except Exception:  # noqa: BLE001
        return None


class ReportsService:

    def __init__(self, client_service: Optional[ClientService] = None):
        self._clients = client_service or _client_svc
        self._control = ControlStore(self._clients)
        self._paths = MigrationPathService(self._clients)

    # ── Fetch migration metadata from LH_Control (Fabric destination) ──
    def _fetch_fabric_migration_rows(self, client_id: str, flt: ReportFilter) -> List[MigrationMetaRow]:
        rows: List[MigrationMetaRow] = []
        raw = self._control.read_rows(client_id, _MDT_JOB_RUN_TABLE)
        status_map = {"SUCCESS": "COMPLETED", "FAILED": "FAILED", "RUNNING": "RUNNING"}
        for r in raw:
            fqn = r.get("source_fqn") or ""
            parts = fqn.split(".")
            source_schema = parts[-2] if len(parts) >= 2 else ""
            source_table = parts[-1] if parts else ""
            status = status_map.get((r.get("status") or "").upper(), r.get("status") or "")
            started_at = _parse_iso(r.get("started_at"))
            completed_at = _parse_iso(r.get("completed_at"))

            if flt.status and status != flt.status:
                continue
            if flt.source_schema and source_schema != flt.source_schema:
                continue
            if flt.source_table and flt.source_table.lower() not in source_table.lower():
                continue
            ref_dt = started_at or completed_at
            if flt.from_date and ref_dt and ref_dt.strftime("%Y-%m-%d") < flt.from_date:
                continue
            if flt.to_date and ref_dt and ref_dt.strftime("%Y-%m-%d") > flt.to_date:
                continue

            rows.append(MigrationMetaRow(
                run_id=r.get("run_id") or "", job_id="",
                source_schema=source_schema, source_table=source_table,
                target_db="", target_table=r.get("target_table") or "",
                layer=r.get("layer") or "bronze", status=status,
                row_count=r.get("rows_written") or r.get("rows_read") or 0,
                started_at=started_at, completed_at=completed_at,
                message=r.get("error_message") or "", created_at=started_at,
            ))
        rows.sort(key=lambda x: x.created_at or datetime.min, reverse=True)
        return rows[:5000]

    # ── Fetch schedule history from LH_Control (Fabric destination) ────
    def _fetch_fabric_schedule_rows(self, client_id: str, flt: ReportFilter) -> List[ScheduleHistoryRow]:
        rows: List[ScheduleHistoryRow] = []
        schedules = {
            s.get("schedule_id"): s
            for s in self._control.read_rows(client_id, _JOB_SCHEDULES, json_cols={"tables", "history"})
        }
        raw = self._control.read_rows(client_id, _SCHEDULE_HISTORY)
        for r in raw:
            triggered_at = _parse_iso(r.get("triggered_at"))
            completed_at = _parse_iso(r.get("completed_at"))
            elapsed = (completed_at - triggered_at).total_seconds() if triggered_at and completed_at else 0.0

            if flt.from_date and triggered_at and triggered_at.strftime("%Y-%m-%d") < flt.from_date:
                continue
            if flt.to_date and triggered_at and triggered_at.strftime("%Y-%m-%d") > flt.to_date:
                continue

            sched = schedules.get(r.get("schedule_id")) or {}
            total_rows = r.get("total_rows") or 0
            rows.append(ScheduleHistoryRow(
                history_id=r.get("history_id") or "", schedule_id=r.get("schedule_id") or "",
                schedule_name=sched.get("name") or "", run_id=r.get("run_id") or "",
                outcome=r.get("outcome") or "",
                triggered_at=triggered_at, started_at=triggered_at, completed_at=completed_at,
                elapsed_seconds=elapsed,
                total_rows=total_rows, migrated_rows=total_rows,
                jobs_total=r.get("jobs_total") or 0, jobs_succeeded=r.get("jobs_succeeded") or 0,
                jobs_failed=r.get("jobs_failed") or 0, error_summary=r.get("error_summary") or "",
            ))
        rows.sort(key=lambda x: x.triggered_at or datetime.min, reverse=True)
        return rows[:2000]

    # ── Report title, derived from the client's actual source/destination ──
    def _report_title(self, client_id: str, ascii_only: bool = False) -> str:
        try:
            indicator = self._paths.path_context(client_id)["indicator"]
            src = indicator.get("source_label") or "Source"
            dst = indicator.get("dest_label") or "Destination"
            arrow = "->" if ascii_only else "\u2192"
            return f"{src} {arrow} {dst} Migration Report"
        except Exception:  # noqa: BLE001
            return "Migration Report"

    # ── Fetch migration metadata from Snowflake ─────────────
    def _fetch_migration_rows(self, sf_config, flt: ReportFilter) -> List[MigrationMetaRow]:
        rows: List[MigrationMetaRow] = []
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()

            where_parts: list[str] = []
            params: list = []
            if flt.from_date:
                where_parts.append("CREATED_AT >= %s")
                params.append(flt.from_date)
            if flt.to_date:
                where_parts.append("CREATED_AT <= %s")
                params.append(flt.to_date + " 23:59:59")
            if flt.status:
                where_parts.append("STATUS = %s")
                params.append(flt.status)
            if flt.source_schema:
                where_parts.append("SOURCE_SCHEMA = %s")
                params.append(flt.source_schema)
            if flt.source_table:
                where_parts.append("SOURCE_TABLE ILIKE %s")
                params.append(f"%{flt.source_table}%")

            where = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""
            sql = f"""
                SELECT ID, RUN_ID, JOB_ID, SOURCE_SCHEMA, SOURCE_TABLE,
                       TARGET_DB, TARGET_TABLE, LAYER, STATUS,
                       ROW_COUNT, STARTED_AT, COMPLETED_AT, MESSAGE, CREATED_AT
                FROM {META_DB}.{META_SCHEMA}.{META_TABLE}
                {where}
                ORDER BY CREATED_AT DESC
                LIMIT 5000
            """
            cur.execute(sql, params)
            for r in cur.fetchall():
                rows.append(MigrationMetaRow(
                    id=r[0], run_id=r[1] or "", job_id=r[2] or "",
                    source_schema=r[3] or "", source_table=r[4] or "",
                    target_db=r[5] or "", target_table=r[6] or "",
                    layer=r[7] or "", status=r[8] or "",
                    row_count=r[9] or 0,
                    started_at=r[10], completed_at=r[11],
                    message=r[12] or "", created_at=r[13],
                ))
            cur.close()
        except Exception:
            logger.warning("Could not fetch migration metadata", exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
        return rows

    # ── Fetch schedule history ──────────────────────────────
    def _fetch_schedule_rows(self, sf_config, flt: ReportFilter) -> List[ScheduleHistoryRow]:
        rows: List[ScheduleHistoryRow] = []
        conn = None
        try:
            conn = get_snowflake_connection(sf_config)
            cur = conn.cursor()

            where_parts: list[str] = []
            params: list = []
            if flt.from_date:
                where_parts.append("TRIGGERED_AT >= %s")
                params.append(flt.from_date)
            if flt.to_date:
                where_parts.append("TRIGGERED_AT <= %s")
                params.append(flt.to_date + " 23:59:59")
            where = (" WHERE " + " AND ".join(where_parts)) if where_parts else ""

            sql = f"""
                SELECT HISTORY_ID, SCHEDULE_ID, SCHEDULE_NAME, RUN_ID, OUTCOME,
                       TRIGGERED_AT, STARTED_AT, COMPLETED_AT, ELAPSED_SECONDS,
                       TOTAL_ROWS, MIGRATED_ROWS, JOBS_TOTAL, JOBS_SUCCEEDED,
                       JOBS_FAILED, ERROR_SUMMARY
                FROM {META_DB}.{META_SCHEMA}.{SCHED_TABLE}
                {where}
                ORDER BY TRIGGERED_AT DESC
                LIMIT 2000
            """
            cur.execute(sql, params)
            for r in cur.fetchall():
                rows.append(ScheduleHistoryRow(
                    history_id=r[0] or "", schedule_id=r[1] or "",
                    schedule_name=r[2] or "", run_id=r[3] or "",
                    outcome=r[4] or "",
                    triggered_at=r[5], started_at=r[6], completed_at=r[7],
                    elapsed_seconds=r[8] or 0.0,
                    total_rows=r[9] or 0, migrated_rows=r[10] or 0,
                    jobs_total=r[11] or 0, jobs_succeeded=r[12] or 0,
                    jobs_failed=r[13] or 0, error_summary=r[14] or "",
                ))
            cur.close()
        except Exception:
            logger.warning("Could not fetch schedule history", exc_info=True)
        finally:
            if conn:
                try:
                    conn.close()
                except Exception:
                    pass
        return rows

    # ── Build full report ───────────────────────────────────
    def get_report(self, client_id: str, flt: ReportFilter) -> ReportData:
        client = _client_svc.get_client(client_id)
        if not client:
            return ReportData()

        is_fabric = getattr(client, "destination_type", "snowflake") == "fabric"
        if is_fabric:
            mig_rows = self._fetch_fabric_migration_rows(client_id, flt)
            sched_rows = self._fetch_fabric_schedule_rows(client_id, flt)
        else:
            if not client.snowflake_env:
                return ReportData()
            sf = client.snowflake_env
            mig_rows = self._fetch_migration_rows(sf, flt)
            sched_rows = self._fetch_schedule_rows(sf, flt)

        # KPIs
        total = len(mig_rows)
        completed = sum(1 for r in mig_rows if r.status == "COMPLETED")
        failed = sum(1 for r in mig_rows if r.status == "FAILED")
        running = sum(1 for r in mig_rows if r.status == "RUNNING")
        tot_rows = sum(r.row_count for r in mig_rows)
        elapsed_vals = [
            (r.completed_at.timestamp() - r.started_at.timestamp())
            for r in mig_rows if r.started_at and r.completed_at
        ]
        avg_el = (sum(elapsed_vals) / len(elapsed_vals)) if elapsed_vals else 0.0
        unique_tables = len({r.source_table for r in mig_rows if r.source_table})
        unique_runs = len({r.run_id for r in mig_rows if r.run_id})
        success_rate = round((completed / total * 100), 1) if total else 0.0

        summary = ReportSummary(
            total_jobs=total, completed=completed, failed=failed, running=running,
            total_rows_migrated=tot_rows, avg_elapsed_seconds=round(avg_el, 2),
            unique_tables=unique_tables, unique_runs=unique_runs,
            success_rate=success_rate,
        )

        # Distributions
        status_dist: dict[str, int] = defaultdict(int)
        layer_dist: dict[str, int] = defaultdict(int)
        for r in mig_rows:
            status_dist[r.status] += 1
            if r.layer:
                layer_dist[r.layer] += 1

        # Daily trend
        day_map: dict[str, dict] = defaultdict(lambda: {"date": "", "completed": 0, "failed": 0, "rows": 0})
        for r in mig_rows:
            dt = r.created_at or r.started_at
            if not dt:
                continue
            day = dt.strftime("%Y-%m-%d") if isinstance(dt, datetime) else str(dt)[:10]
            day_map[day]["date"] = day
            if r.status == "COMPLETED":
                day_map[day]["completed"] += 1
            elif r.status == "FAILED":
                day_map[day]["failed"] += 1
            day_map[day]["rows"] += r.row_count
        daily_trend = sorted(day_map.values(), key=lambda x: x["date"])

        # Per-table summary
        tbl_map: dict[str, dict] = {}
        for r in mig_rows:
            key = f"{r.source_schema}.{r.source_table}"
            if key not in tbl_map:
                tbl_map[key] = {"table": key, "runs": 0, "rows": 0, "last_status": r.status, "last_at": r.created_at}
            tbl_map[key]["runs"] += 1
            tbl_map[key]["rows"] += r.row_count
            if r.created_at and (not tbl_map[key]["last_at"] or r.created_at > tbl_map[key]["last_at"]):
                tbl_map[key]["last_status"] = r.status
                tbl_map[key]["last_at"] = r.created_at
        table_summary = [
            {"table": v["table"], "runs": v["runs"], "rows": v["rows"], "last_status": v["last_status"]}
            for v in sorted(tbl_map.values(), key=lambda x: x["runs"], reverse=True)
        ]

        return ReportData(
            summary=summary,
            migration_rows=mig_rows,
            schedule_rows=sched_rows,
            status_distribution=dict(status_dist),
            layer_distribution=dict(layer_dist),
            daily_trend=daily_trend,
            table_summary=table_summary,
        )

    # ── Excel export ────────────────────────────────────────
    def export_excel(self, client_id: str, flt: ReportFilter) -> bytes:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
        from openpyxl.utils import get_column_letter

        report = self.get_report(client_id, flt)
        wb = Workbook()

        # ── Summary sheet
        ws = wb.active
        ws.title = "Summary"
        header_font = Font(bold=True, color="FFFFFF", size=11)
        header_fill = PatternFill(start_color="29B5E8", end_color="29B5E8", fill_type="solid")
        dark_fill = PatternFill(start_color="1A202C", end_color="1A202C", fill_type="solid")
        thin_border = Border(
            left=Side(style="thin"), right=Side(style="thin"),
            top=Side(style="thin"), bottom=Side(style="thin"),
        )

        # Title
        ws.merge_cells("A1:D1")
        ws["A1"] = self._report_title(client_id)
        ws["A1"].font = Font(bold=True, size=14, color="FFFFFF")
        ws["A1"].fill = dark_fill
        ws["A1"].alignment = Alignment(horizontal="center")
        ws.merge_cells("A2:D2")
        period = f"Period: {flt.from_date or 'All'} — {flt.to_date or 'All'}"
        ws["A2"] = period
        ws["A2"].font = Font(italic=True, size=10, color="FFFFFF")
        ws["A2"].fill = dark_fill
        ws["A2"].alignment = Alignment(horizontal="center")

        kpi_items = [
            ("Total Jobs", report.summary.total_jobs),
            ("Completed", report.summary.completed),
            ("Failed", report.summary.failed),
            ("Running", report.summary.running),
            ("Total Rows Migrated", report.summary.total_rows_migrated),
            ("Avg Elapsed (s)", report.summary.avg_elapsed_seconds),
            ("Unique Tables", report.summary.unique_tables),
            ("Unique Runs", report.summary.unique_runs),
            ("Success Rate (%)", report.summary.success_rate),
        ]
        for i, (label, val) in enumerate(kpi_items, start=4):
            ws[f"A{i}"] = label
            ws[f"A{i}"].font = Font(bold=True)
            ws[f"B{i}"] = val
            ws[f"A{i}"].border = thin_border
            ws[f"B{i}"].border = thin_border

        ws.column_dimensions["A"].width = 25
        ws.column_dimensions["B"].width = 20

        # ── Migration Detail sheet
        ws2 = wb.create_sheet("Migration Detail")
        headers = ["Run ID", "Job ID", "Source Schema", "Source Table", "Target DB",
                    "Target Table", "Layer", "Status", "Row Count", "Started At",
                    "Completed At", "Message"]
        for col_idx, h in enumerate(headers, 1):
            cell = ws2.cell(row=1, column=col_idx, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.alignment = Alignment(horizontal="center")
            cell.border = thin_border
        for row_idx, r in enumerate(report.migration_rows, 2):
            vals = [r.run_id, r.job_id, r.source_schema, r.source_table,
                    r.target_db, r.target_table, r.layer, r.status, r.row_count,
                    str(r.started_at or ""), str(r.completed_at or ""), r.message]
            for col_idx, v in enumerate(vals, 1):
                cell = ws2.cell(row=row_idx, column=col_idx, value=v)
                cell.border = thin_border
                # Color failed rows
                if r.status == "FAILED":
                    cell.fill = PatternFill(start_color="FEE2E2", end_color="FEE2E2", fill_type="solid")
                elif r.status == "COMPLETED":
                    cell.fill = PatternFill(start_color="D1FAE5", end_color="D1FAE5", fill_type="solid")
        for col_idx in range(1, len(headers) + 1):
            ws2.column_dimensions[get_column_letter(col_idx)].width = 18

        # ── Table Summary sheet
        ws3 = wb.create_sheet("Table Summary")
        t_headers = ["Table", "Total Runs", "Total Rows", "Last Status"]
        for col_idx, h in enumerate(t_headers, 1):
            cell = ws3.cell(row=1, column=col_idx, value=h)
            cell.font = header_font
            cell.fill = header_fill
            cell.border = thin_border
        for row_idx, t in enumerate(report.table_summary, 2):
            for col_idx, v in enumerate([t["table"], t["runs"], t["rows"], t["last_status"]], 1):
                cell = ws3.cell(row=row_idx, column=col_idx, value=v)
                cell.border = thin_border
        for col_idx in range(1, 5):
            ws3.column_dimensions[get_column_letter(col_idx)].width = 22

        # ── Schedule History sheet
        if report.schedule_rows:
            ws4 = wb.create_sheet("Schedule History")
            s_headers = ["Schedule Name", "Outcome", "Triggered At", "Elapsed (s)",
                         "Total Rows", "Migrated Rows", "Jobs OK", "Jobs Fail", "Error"]
            for col_idx, h in enumerate(s_headers, 1):
                cell = ws4.cell(row=1, column=col_idx, value=h)
                cell.font = header_font
                cell.fill = header_fill
                cell.border = thin_border
            for row_idx, s in enumerate(report.schedule_rows, 2):
                vals = [s.schedule_name, s.outcome, str(s.triggered_at or ""),
                        s.elapsed_seconds, s.total_rows, s.migrated_rows,
                        s.jobs_succeeded, s.jobs_failed, s.error_summary]
                for col_idx, v in enumerate(vals, 1):
                    cell = ws4.cell(row=row_idx, column=col_idx, value=v)
                    cell.border = thin_border
            for col_idx in range(1, len(s_headers) + 1):
                ws4.column_dimensions[get_column_letter(col_idx)].width = 20

        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()

    # ── PDF export ──────────────────────────────────────────
    def export_pdf(self, client_id: str, flt: ReportFilter) -> bytes:
        from fpdf import FPDF

        report = self.get_report(client_id, flt)
        s = report.summary

        pdf = FPDF(orientation="L", unit="mm", format="A4")
        pdf.set_auto_page_break(auto=True, margin=15)
        pdf.add_page()

        # Title
        pdf.set_fill_color(26, 32, 44)
        pdf.set_text_color(255, 255, 255)
        pdf.set_font("Helvetica", "B", 16)
        pdf.cell(0, 12, self._report_title(client_id, ascii_only=True), ln=True, fill=True, align="C")
        period = f"Period: {flt.from_date or 'All'} - {flt.to_date or 'All'}"
        pdf.set_font("Helvetica", "I", 10)
        pdf.cell(0, 8, period, ln=True, fill=True, align="C")
        pdf.ln(5)

        # KPIs
        pdf.set_text_color(0, 0, 0)
        pdf.set_font("Helvetica", "B", 11)
        pdf.cell(0, 8, "Summary KPIs", ln=True)
        pdf.set_font("Helvetica", "", 9)
        kpis = [
            f"Total Jobs: {s.total_jobs}",
            f"Completed: {s.completed}",
            f"Failed: {s.failed}",
            f"Running: {s.running}",
            f"Rows Migrated: {s.total_rows_migrated:,}",
            f"Avg Elapsed: {s.avg_elapsed_seconds:.1f}s",
            f"Unique Tables: {s.unique_tables}",
            f"Unique Runs: {s.unique_runs}",
            f"Success Rate: {s.success_rate:.1f}%",
        ]
        cols = 3
        col_w = 90
        for i, kpi in enumerate(kpis):
            x = 10 + (i % cols) * col_w
            pdf.set_x(x)
            pdf.cell(col_w, 6, kpi, ln=(i % cols == cols - 1))
        pdf.ln(6)

        # Migration Detail table
        pdf.set_font("Helvetica", "B", 11)
        pdf.cell(0, 8, "Migration Detail", ln=True)

        headers = ["Source Table", "Layer", "Status", "Rows", "Started", "Completed", "Message"]
        col_widths = [50, 22, 22, 22, 40, 40, 80]

        pdf.set_font("Helvetica", "B", 7)
        pdf.set_fill_color(41, 181, 232)
        pdf.set_text_color(255, 255, 255)
        for i, h in enumerate(headers):
            pdf.cell(col_widths[i], 6, h, border=1, fill=True, align="C")
        pdf.ln()

        pdf.set_font("Helvetica", "", 7)
        pdf.set_text_color(0, 0, 0)
        for r in report.migration_rows[:200]:
            # Row color
            if r.status == "FAILED":
                pdf.set_fill_color(254, 226, 226)
                fill = True
            elif r.status == "COMPLETED":
                pdf.set_fill_color(209, 250, 229)
                fill = True
            else:
                fill = False

            vals = [
                f"{r.source_schema}.{r.source_table}"[:28],
                r.layer[:10],
                r.status[:10],
                str(r.row_count),
                str(r.started_at or "")[:16],
                str(r.completed_at or "")[:16],
                (r.message or "")[:45],
            ]
            for i, v in enumerate(vals):
                pdf.cell(col_widths[i], 5, v, border=1, fill=fill)
            pdf.ln()

        # Table summary
        if report.table_summary:
            pdf.add_page()
            pdf.set_font("Helvetica", "B", 11)
            pdf.set_text_color(0, 0, 0)
            pdf.cell(0, 8, "Per-Table Summary", ln=True)

            t_headers = ["Table", "Total Runs", "Total Rows", "Last Status"]
            t_widths = [80, 40, 50, 40]
            pdf.set_font("Helvetica", "B", 8)
            pdf.set_fill_color(41, 181, 232)
            pdf.set_text_color(255, 255, 255)
            for i, h in enumerate(t_headers):
                pdf.cell(t_widths[i], 6, h, border=1, fill=True, align="C")
            pdf.ln()

            pdf.set_font("Helvetica", "", 8)
            pdf.set_text_color(0, 0, 0)
            for t in report.table_summary[:100]:
                pdf.cell(t_widths[0], 5, str(t["table"])[:45], border=1)
                pdf.cell(t_widths[1], 5, str(t["runs"]), border=1, align="C")
                pdf.cell(t_widths[2], 5, str(t["rows"]), border=1, align="C")
                status = t["last_status"]
                if status == "COMPLETED":
                    pdf.set_fill_color(209, 250, 229)
                elif status == "FAILED":
                    pdf.set_fill_color(254, 226, 226)
                else:
                    pdf.set_fill_color(255, 255, 255)
                pdf.cell(t_widths[3], 5, status, border=1, fill=True, align="C")
                pdf.ln()

        buf = io.BytesIO()
        pdf.output(buf)
        return buf.getvalue()
