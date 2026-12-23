"""Assessment Cart API – schema analysis, readiness scoring, PK/PI suggestions.

Path-aware: for a Snowflake or Azure Synapse SOURCE (a Fabric-destination
path) it delegates to the matching Fabric-aware assessment service
(SnowflakeAssessmentService / SynapseAssessmentService); otherwise it uses
the original SQL Server → Snowflake AssessmentService. All three return
the same AssessmentReport, so the Excel exporter and UI are shared.
"""

from __future__ import annotations

import io
from typing import List, Optional

from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from app.models.assessment_model import AssessmentReport
from app.models.source_model import SourceType
from app.services.assessment_service import AssessmentService
from app.services.snowflake_assessment_service import SnowflakeAssessmentService
from app.services.synapse_assessment_service import SynapseAssessmentService
from app.services.client_service import ClientService

router = APIRouter()
_svc = AssessmentService()
_sf_svc = SnowflakeAssessmentService()
_syn_svc = SynapseAssessmentService()
_clients = ClientService()

_FABRIC_ASSESSMENT_SERVICES = {
    SourceType.SNOWFLAKE: _sf_svc,
    SourceType.AZURE_SYNAPSE: _syn_svc,
    SourceType.SQL_SERVER: _syn_svc,
    SourceType.AZURE_SQL: _syn_svc,
}


def _resolve_service(client_id: str, source_id: str):
    """Return the Fabric-aware assessment service for this source, or the
    original SQL→Snowflake AssessmentService if not a Fabric-destination source."""
    cfg = _clients.get_client(client_id)
    if not cfg:
        return _svc
    src = next((s for s in cfg.sources if s.connection.source_id == source_id), None)
    if src:
        source_type = src.connection.source_type
    else:
        try:
            source_type = SourceType(cfg.source_type) if cfg.source_type else None
        except ValueError:
            source_type = None
    return _FABRIC_ASSESSMENT_SERVICES.get(source_type, _svc)


@router.post("/{client_id}/{source_id}/run", response_model=AssessmentReport)
def run_assessment(client_id: str, source_id: str, database: Optional[str] = None):
    svc = _resolve_service(client_id, source_id)
    try:
        if svc is not _svc:
            return svc.run_assessment(client_id, source_id, database)
        return svc.run_assessment(client_id, source_id)
    except ValueError as exc:
        raise HTTPException(400, str(exc))
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(400, f"Assessment failed: {exc}")


@router.get("/{client_id}/{source_id}", response_model=AssessmentReport)
def get_assessment(client_id: str, source_id: str):
    svc = _resolve_service(client_id, source_id)
    report = svc.get_report(client_id, source_id)
    if not report:
        raise HTTPException(404, "Assessment report not found")
    return report


@router.get("/{client_id}/{source_id}/columns")
def get_table_columns(client_id: str, source_id: str):
    """Return table-level column metadata (PK, PI, incremental) for Job Configuration."""
    svc = _resolve_service(client_id, source_id)
    data = svc.get_table_columns(client_id, source_id)
    if not data:
        raise HTTPException(404, "Run assessment first")
    return data


class PIUpdateItem(BaseModel):
    schema_name: str
    table_name: str
    column_name: str
    accepted: bool


@router.put("/{client_id}/{source_id}/pi-columns")
def update_pi_columns(client_id: str, source_id: str, updates: List[PIUpdateItem]):
    """Accept or reject PI column suggestions."""
    svc = _resolve_service(client_id, source_id)
    ok = svc.update_pi_columns(client_id, source_id, [u.model_dump() for u in updates])
    if not ok:
        raise HTTPException(404, "Assessment report not found – run assessment first")
    return {"success": True, "message": f"Updated {len(updates)} PI column(s)"}


@router.get("/{client_id}/{source_id}/download/excel")
def download_assessment_excel(client_id: str, source_id: str):
    svc = _resolve_service(client_id, source_id)
    report = svc.get_report(client_id, source_id)
    if not report:
        raise HTTPException(404, "Run assessment first before downloading")
    # Reuse the SQL→Snowflake Excel exporter (same AssessmentReport model)
    data = _svc.export_excel(report)
    return StreamingResponse(
        io.BytesIO(data),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename=assessment_{source_id}.xlsx"},
    )
