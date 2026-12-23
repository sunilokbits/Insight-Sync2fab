"""Conversion Cart API – DDL conversion, type mapping, overrides, deployment."""

from __future__ import annotations

import io
from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse
from app.models.conversion_model import (
    ConversionReport, ConversionOverride, DeployRequest, DeployResult,
)
from app.services.conversion_service import ConversionService

router = APIRouter()
_svc = ConversionService()


@router.post("/{client_id}/{source_id}/run", response_model=ConversionReport)
def run_conversion(client_id: str, source_id: str):
    return _svc.run_conversion(client_id, source_id)


@router.get("/{client_id}/{source_id}", response_model=ConversionReport)
def get_conversion(client_id: str, source_id: str):
    report = _svc.get_report(client_id, source_id)
    if not report:
        raise HTTPException(404, "Conversion report not found")
    return report


@router.post("/{client_id}/{source_id}/override")
def apply_override(
    client_id: str, source_id: str, override: ConversionOverride
):
    return _svc.apply_override(client_id, source_id, override)


@router.post("/{client_id}/{source_id}/deploy", response_model=DeployResult)
def deploy_ddl(client_id: str, source_id: str, request: DeployRequest = None):
    """Deploy converted DDL to Snowflake in dependency order."""
    if request is None:
        request = DeployRequest()
    return _svc.deploy_ddl(client_id, source_id, request)


@router.get("/{client_id}/{source_id}/download/excel")
def download_conversion_excel(client_id: str, source_id: str):
    """Download conversion analysis as a styled Excel workbook."""
    report = _svc.get_report(client_id, source_id)
    if not report:
        raise HTTPException(404, "Run conversion first before downloading")
    data = _svc.export_excel(report)
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename=conversion_analysis_{source_id}.xlsx"},
    )
