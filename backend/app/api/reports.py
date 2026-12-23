"""Reports Cart API – fetch migration report data and download Excel / PDF."""

from __future__ import annotations

from fastapi import APIRouter, Query
from fastapi.responses import StreamingResponse
import io

from app.models.reports_model import ReportData, ReportFilter
from app.services.reports_service import ReportsService

router = APIRouter()
_svc = ReportsService()


@router.get("/{client_id}/data", response_model=ReportData)
def get_report_data(
    client_id: str,
    from_date: str = Query(None),
    to_date: str = Query(None),
    status: str = Query(None),
    source_schema: str = Query(None),
    source_table: str = Query(None),
):
    flt = ReportFilter(
        from_date=from_date, to_date=to_date,
        status=status, source_schema=source_schema,
        source_table=source_table,
    )
    return _svc.get_report(client_id, flt)


@router.get("/{client_id}/download/excel")
def download_excel(
    client_id: str,
    from_date: str = Query(None),
    to_date: str = Query(None),
    status: str = Query(None),
    source_schema: str = Query(None),
    source_table: str = Query(None),
):
    flt = ReportFilter(
        from_date=from_date, to_date=to_date,
        status=status, source_schema=source_schema,
        source_table=source_table,
    )
    data = _svc.export_excel(client_id, flt)
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": "attachment; filename=migration_report.xlsx"},
    )


@router.get("/{client_id}/download/pdf")
def download_pdf(
    client_id: str,
    from_date: str = Query(None),
    to_date: str = Query(None),
    status: str = Query(None),
    source_schema: str = Query(None),
    source_table: str = Query(None),
):
    flt = ReportFilter(
        from_date=from_date, to_date=to_date,
        status=status, source_schema=source_schema,
        source_table=source_table,
    )
    data = _svc.export_pdf(client_id, flt)
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/pdf",
        headers={"Content-Disposition": "attachment; filename=migration_report.pdf"},
    )
