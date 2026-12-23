"""Microsoft Fabric Spark job orchestration – Notebook Items API + Job
Scheduler API.

This is the "data-plane on real distributed compute" counterpart to
``fabric_migration_service.run_job()`` (which streams rows through a
single-threaded pandas process). Instead of moving data itself, this
module:

  1. Creates/updates a parameterised PySpark Notebook item in the Fabric
     workspace (via the Items API `definition` field).
  2. Triggers a run of that notebook via the Job Scheduler API, passing
     the run's table list, load type, and Snowflake credentials as job
     parameters.
  3. Polls the resulting job instance for status (NotStarted / InProgress
     / Completed / Failed / Cancelled).

Every operation degrades gracefully — never raises; callers get a
structured ``{"success": False, "message": ...}`` result instead, mirroring
the rest of ``fabric_connector.py``.
"""

from __future__ import annotations

import base64
import json
import logging
import re
import time
from typing import Optional

from app.engine.fabric_connector import (
    FabricError,
    acquire_token,
    _client,
    _resolve_workspace,
    FABRIC_SCOPE,
)
from app.engine.fabric_spark_notebook import build_notebook_py_source
from app.models.destination_model import FabricConnection

logger = logging.getLogger(__name__)

NOTEBOOK_DISPLAY_NAME = "MigrationStudio_MedallionSparkJob"


def _b64(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _wait_for_lro(client, resp, timeout: float = 90.0) -> tuple[bool, Optional[str]]:
    """Fabric's Items API create/updateDefinition calls are asynchronous:
    a 202 response means the write was ACCEPTED, not that it has actually
    landed yet — the real definition update happens in the background and
    must be polled via the operation URL in the ``Location`` header until
    it reaches a terminal state.

    Without this wait, ``ensure_notebook`` would return success immediately
    on 202 and the caller would go on to trigger a notebook RUN right
    after — racing Fabric's own async write. If the run starts before the
    new definition has actually landed, it silently executes against the
    PREVIOUS notebook content (e.g. missing/older Silver-build logic),
    which is exactly the kind of intermittent "Bronze succeeded but Silver
    never ran" behavior this was causing.

    Returns ``(True, None)`` once the operation reaches ``Succeeded`` (or
    immediately, if the response wasn't actually a 202 in the first
    place). Returns ``(False, error_message)`` on ``Failed``/``Cancelled``
    or if it never completes within ``timeout`` seconds — callers should
    treat that as a hard failure rather than silently proceeding.
    """
    if resp.status_code != 202:
        return True, None
    op_url = resp.headers.get("Location") or resp.headers.get("location")
    if not op_url:
        # No operation URL to poll — nothing more we can verify; assume it
        # will land soon (best effort, matches the old behavior).
        return True, None
    retry_after = float(resp.headers.get("Retry-After", "2") or 2)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(min(retry_after, 5))
        try:
            r = client.get(op_url)
        except Exception as exc:  # noqa: BLE001
            return False, str(exc)
        if r.status_code >= 400:
            return False, f"HTTP {r.status_code}: {r.text[:300]}"
        body = r.json() if r.content else {}
        status = (body.get("status") or "").lower()
        if status == "succeeded":
            return True, None
        if status in ("failed", "cancelled", "deduped"):
            err = body.get("error") or {}
            return False, err.get("message") or str(err) or f"operation {status}"
    return False, f"timed out after {timeout}s"


def _get_item_definition(client, workspace_id: str, item_id: str, timeout: float = 60.0) -> Optional[dict]:
    """Best-effort fetch of an item's CURRENT definition (also an async
    LRO, like create/updateDefinition). Returns ``None`` on any failure —
    callers should treat that as "nothing to preserve" rather than a hard
    error, since this is only used to carry forward an existing item's
    notebook-level metadata (e.g. an attached Spark environment) across an
    update, not as a critical-path read."""
    try:
        resp = client.post(f"/workspaces/{workspace_id}/items/{item_id}/getDefinition")
    except Exception:  # noqa: BLE001
        return None
    if resp.status_code == 200:
        return resp.json() if resp.content else None
    if resp.status_code != 202:
        return None
    op_url = resp.headers.get("Location") or resp.headers.get("location")
    if not op_url:
        return None
    retry_after = float(resp.headers.get("Retry-After", "2") or 2)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(min(retry_after, 5))
        try:
            r = client.get(op_url)
        except Exception:  # noqa: BLE001
            return None
        if r.status_code >= 400:
            return None
        body = r.json() if r.content else {}
        status = (body.get("status") or "").lower()
        if status == "succeeded":
            try:
                res = client.get(op_url + "/result")
                return res.json() if res.content else None
            except Exception:  # noqa: BLE001
                return None
        if status in ("failed", "cancelled", "deduped"):
            return None
    return None


_TOP_META_RE = re.compile(r"# METADATA \*+\r?\n\r?\n((?:# META[^\r\n]*\r?\n?)+)")


def parse_notebook_metadata(py_source: str) -> Optional[dict]:
    """Extract the notebook-level metadata dict (kernel_info +
    dependencies.environment, if a Spark environment is attached) from
    the FIRST ``# METADATA`` block in a Fabric ".py" percent-script
    notebook source — used to preserve an existing item's attached Spark
    environment (and its custom libraries, e.g. the Snowflake connector)
    across ``ensure_notebook`` updates. Returns ``None`` if the block
    can't be found/parsed (caller should fall back to a bare default)."""
    m = _TOP_META_RE.search(py_source)
    if not m:
        return None
    lines = []
    for line in m.group(1).splitlines():
        if line.startswith("# META "):
            lines.append(line[len("# META "):])
        elif line.rstrip() == "# META":
            lines.append("")
    try:
        return json.loads("\n".join(lines))
    except Exception:  # noqa: BLE001
        return None


def _find_notebook(client, workspace_id: str, name: str) -> Optional[dict]:
    resp = client.get(f"/workspaces/{workspace_id}/items", params={"type": "Notebook"})
    resp.raise_for_status()
    for it in resp.json().get("value", []):
        if it.get("displayName") == name:
            return it
    return None


def find_notebook(conn: FabricConnection, workspace_id: str,
                   name: str = NOTEBOOK_DISPLAY_NAME) -> dict:
    """Read-only lookup of the medallion notebook by display name. Unlike
    ``ensure_notebook``, this never attempts to create/update the item's
    definition — it only needs list/read permission, which tenants
    typically grant to service principals even when item-definition
    write APIs are restricted. Returns
    {"success", "found": bool, "item_id": Optional[str]}."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    try:
        with _client(token) as client:
            existing = _find_notebook(client, workspace_id, name)
            if existing:
                return {"success": True, "found": True, "item_id": existing["id"]}
            return {"success": True, "found": False, "item_id": None}
    except Exception as exc:  # noqa: BLE001
        logger.warning("find_notebook failed: %s", exc)
        return {"success": False, "message": f"Fabric API error looking up notebook: {exc}"}


def ensure_notebook(conn: FabricConnection, workspace_id: str,
                     name: str = NOTEBOOK_DISPLAY_NAME) -> dict:
    """Create the medallion Spark notebook if missing, else update its
    definition in place (idempotent — safe to call before every run so the
    notebook always reflects the latest pipeline code). Never raises.

    Always sends the definition in Fabric's native ".py" percent-script
    format (see the module note on ``build_notebook_py_source`` for why
    ".ipynb" doesn't work here). When updating an EXISTING item, first
    fetches its current definition to preserve any already-attached Spark
    environment (kernel_info/dependencies) so this update can't silently
    detach the Snowflake connector library a user attached via the Fabric
    UI.
    """
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}

    platform = {
        "$schema": "https://developer.microsoft.com/json-schemas/fabric/gitIntegration/platformProperties/2.0.0/schema.json",
        "metadata": {"type": "Notebook", "displayName": name},
        "config": {"version": "2.0", "logicalId": "00000000-0000-0000-0000-000000000000"},
    }

    def _make_definition(py_source: str) -> dict:
        return {
            "parts": [
                {
                    "path": "notebook-content.py",
                    "payload": _b64(py_source),
                    "payloadType": "InlineBase64",
                },
                {
                    "path": ".platform",
                    "payload": _b64(json.dumps(platform)),
                    "payloadType": "InlineBase64",
                },
            ]
        }

    try:
        with _client(token) as client:
            existing = _find_notebook(client, workspace_id, name)
            if existing:
                item_id = existing["id"]
                top_metadata = None
                existing_def = _get_item_definition(client, workspace_id, item_id)
                if existing_def:
                    for part in existing_def.get("definition", {}).get("parts", []):
                        if part.get("path") == "notebook-content.py":
                            existing_py = base64.b64decode(part["payload"]).decode("utf-8")
                            top_metadata = parse_notebook_metadata(existing_py)
                            break
                definition = _make_definition(build_notebook_py_source(top_metadata))
                resp = client.post(
                    f"/workspaces/{workspace_id}/items/{item_id}/updateDefinition",
                    json={"definition": definition},
                )
                if resp.status_code not in (200, 202):
                    return {"success": False, "message": f"updateDefinition failed: HTTP {resp.status_code} {resp.text[:300]}"}
                ok, err = _wait_for_lro(client, resp)
                if not ok:
                    return {"success": False, "message": f"Notebook definition update did not finish landing on Fabric's side: {err}"}
                return {"success": True, "item_id": item_id, "created": False}

            definition = _make_definition(build_notebook_py_source())
            resp = client.post(
                f"/workspaces/{workspace_id}/items",
                json={"displayName": name, "type": "Notebook", "definition": definition},
            )
            if resp.status_code not in (200, 201, 202):
                return {"success": False, "message": f"Create notebook failed: HTTP {resp.status_code} {resp.text[:300]}"}
            ok, err = _wait_for_lro(client, resp)
            if not ok:
                return {"success": False, "message": f"Notebook creation did not finish landing on Fabric's side: {err}"}
            body = resp.json() if resp.content else {}
            item_id = body.get("id")
            if not item_id:
                # Long-running create (202) — the item id is on the operation result;
                # look it up by name as a fallback.
                found = _find_notebook(client, workspace_id, name)
                item_id = found["id"] if found else None
            if not item_id:
                return {"success": False, "message": "Notebook created but its item id could not be resolved."}
            return {"success": True, "item_id": item_id, "created": True}
    except Exception as exc:  # noqa: BLE001
        logger.warning("ensure_notebook failed: %s", exc)
        return {"success": False, "message": f"Fabric API error creating/updating notebook: {exc}"}


def run_notebook(conn: FabricConnection, workspace_id: str, item_id: str,
                  parameters: dict) -> dict:
    """Trigger a RunNotebook job instance with the given parameters (all
    passed as Fabric job-parameter type 'string' — the notebook parses
    JSON/bool itself). Returns {"success", "job_instance_id"}."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}

    body = {
        "executionData": {
            "parameters": {k: {"value": str(v), "type": "string"} for k, v in parameters.items()},
        }
    }
    try:
        with _client(token) as client:
            resp = client.post(
                f"/workspaces/{workspace_id}/items/{item_id}/jobs/instances",
                params={"jobType": "RunNotebook"},
                json=body,
            )
            if resp.status_code not in (200, 202):
                return {"success": False, "message": f"RunNotebook failed: HTTP {resp.status_code} {resp.text[:300]}"}
            job_instance_id = None
            location = resp.headers.get("Location", "")
            if location:
                job_instance_id = location.rstrip("/").split("/")[-1]
            if not job_instance_id and resp.content:
                job_instance_id = resp.json().get("id")
            if not job_instance_id:
                return {"success": False, "message": "Job triggered but no job instance id was returned."}
            return {"success": True, "job_instance_id": job_instance_id}
    except Exception as exc:  # noqa: BLE001
        logger.warning("run_notebook failed: %s", exc)
        return {"success": False, "message": f"Fabric API error triggering notebook run: {exc}"}


def get_job_instance(conn: FabricConnection, workspace_id: str, item_id: str,
                      job_instance_id: str) -> dict:
    """Poll a job instance for status. Returns
    {"success", "status": NotStarted|InProgress|Completed|Failed|Cancelled|Deduped, ...}."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    try:
        with _client(token) as client:
            resp = client.get(f"/workspaces/{workspace_id}/items/{item_id}/jobs/instances/{job_instance_id}")
            if resp.status_code != 200:
                return {"success": False, "message": f"HTTP {resp.status_code} {resp.text[:300]}"}
            data = resp.json()
            return {"success": True, "status": data.get("status"), "raw": data}
    except Exception as exc:  # noqa: BLE001
        logger.warning("get_job_instance failed: %s", exc)
        return {"success": False, "message": f"Fabric API error polling job instance: {exc}"}


def check_workspace_ready(conn: FabricConnection) -> dict:
    """Best-effort pre-flight check: workspace reachable + item listing
    permission. Cannot definitively confirm Spark capacity/library
    availability from the control-plane API, so callers should treat a
    'success' result as necessary-but-not-sufficient and surface any
    run_notebook / job-instance failure messages verbatim to the user."""
    try:
        token = acquire_token(conn, FABRIC_SCOPE)
    except FabricError as exc:
        return {"success": False, "message": str(exc)}
    try:
        with _client(token) as client:
            ws = _resolve_workspace(client, conn.workspace)
            if not ws:
                return {"success": False, "message": f"Workspace '{conn.workspace}' not found or not accessible."}
            workspace_id = ws["id"]
            resp = client.get(f"/workspaces/{workspace_id}/items")
            if resp.status_code != 200:
                return {"success": False, "message": f"Cannot list workspace items (HTTP {resp.status_code}) — check permissions."}
            return {"success": True, "workspace_id": workspace_id,
                    "message": "Workspace reachable. Note: Spark-enabled capacity and the "
                               "Snowflake Spark connector library must be verified in the Fabric portal — "
                               "this check cannot confirm those from the REST API alone."}
    except Exception as exc:  # noqa: BLE001
        return {"success": False, "message": f"Fabric API error: {exc}"}
