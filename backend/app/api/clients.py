"""Clients API – CRUD for client migration projects."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from app.models.client_config import ClientConfig, ClientListItem, ClientListResponse
from app.services.client_service import ClientService
from app.api import _secrets

router = APIRouter()
_svc = ClientService()


@router.get("/", response_model=ClientListResponse)
def list_clients():
    return _svc.list_clients()


@router.post("/", response_model=ClientConfig, status_code=201)
def create_client(config: ClientConfig):
    return _secrets.redact_client(_svc.create_client(config))


@router.get("/{client_id}", response_model=ClientConfig)
def get_client(client_id: str):
    client = _svc.get_client(client_id)
    if not client:
        raise HTTPException(404, f"Client {client_id} not found")
    return _secrets.redact_client(client)


@router.put("/{client_id}", response_model=ClientConfig)
def update_client(client_id: str, config: ClientConfig):
    # Secrets left blank mean "unchanged" — responses never include them.
    _secrets.keep_client_secrets(config, _svc.get_client(client_id))
    updated = _svc.update_client(client_id, config)
    if not updated:
        raise HTTPException(404, f"Client {client_id} not found")
    return _secrets.redact_client(updated)


@router.delete("/{client_id}", status_code=204)
def delete_client(client_id: str):
    if not _svc.delete_client(client_id):
        raise HTTPException(404, f"Client {client_id} not found")
