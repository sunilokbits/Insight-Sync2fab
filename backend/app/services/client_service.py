"""Client Service – manages client migration project lifecycle.

Uses a file-based metadata store (JSON) for portability.
Replace with a database-backed store for production.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from app.models.client_config import ClientConfig, ClientListItem, ClientListResponse

_STORE_DIR = Path(os.getenv("MIGRATION_STORE_DIR", "./migrations"))


class ClientService:
    def __init__(self, store_dir: Path = _STORE_DIR):
        self._dir = store_dir
        self._dir.mkdir(parents=True, exist_ok=True)

    def _path(self, client_id: str) -> Path:
        return self._dir / f"{client_id}.json"

    # ── CRUD ─────────────────────────────────────────────

    def list_clients(self) -> ClientListResponse:
        items: list[ClientListItem] = []
        for fp in self._dir.glob("*.json"):
            try:
                data = json.loads(fp.read_text(encoding="utf-8"))
                cfg = ClientConfig(**data)
                items.append(
                    ClientListItem(
                        client_id=cfg.client_id,
                        client_name=cfg.client_name,
                        current_step=cfg.current_step,
                        is_active=cfg.is_active,
                        source_count=len(cfg.sources),
                        created_at=cfg.created_at,
                    )
                )
            except Exception:
                continue
        return ClientListResponse(clients=items, total=len(items))

    def create_client(self, config: ClientConfig) -> ClientConfig:
        config.created_at = datetime.now(timezone.utc)
        config.updated_at = config.created_at
        self._path(config.client_id).write_text(
            config.model_dump_json(indent=2), encoding="utf-8"
        )
        return config

    def get_client(self, client_id: str) -> Optional[ClientConfig]:
        fp = self._path(client_id)
        if not fp.exists():
            return None
        return ClientConfig(**json.loads(fp.read_text(encoding="utf-8")))

    def update_client(
        self, client_id: str, config: ClientConfig
    ) -> Optional[ClientConfig]:
        if not self._path(client_id).exists():
            return None
        config.updated_at = datetime.now(timezone.utc)
        self._path(client_id).write_text(
            config.model_dump_json(indent=2), encoding="utf-8"
        )
        return config

    def delete_client(self, client_id: str) -> bool:
        fp = self._path(client_id)
        if not fp.exists():
            return False
        fp.unlink()
        return True
