"""Role-based access control for pages and API calls.

Roles (see ``app.models.user_model.UserRole``):

* **admin**     – everything, including user management, client
                  create/delete and governance changes.
* **developer** – runs the migration: may read everything and change
                  anything except users, clients (create/delete) and
                  cost & governance (role grants, optimisation).
* **viewer**    – read-only: GET requests only (plus the AI assistant).

GET/HEAD API routes in this app are side-effect free, so the HTTP method is
what separates "look" from "change". Page access comes from
``ROLE_PERMISSIONS`` and is always derived from the role at request time —
never from a list stored in the session cookie, so changing the map here
takes effect without users having to sign in again.
"""

from __future__ import annotations

import re
from typing import Optional

from app.models.user_model import ROLE_PERMISSIONS, UserRole

_READ_METHODS = {"GET", "HEAD", "OPTIONS"}

# POST endpoints every signed-in role may call: they change nothing shared
# (the AI assistant, "optimize" and the FinOps "estimate", which only compute).
_ANY_ROLE_WRITE_PREFIXES = ("/api/chatbot/",)
_ANY_ROLE_WRITE_PATHS = re.compile(r"^/api/(cost-governance|fabric-governance)/[^/]+/(optimize|estimate)/?$")

# Write endpoints reserved for admins (beyond /api/users, which is admin-only
# for reads too).
_ADMIN_WRITE_PREFIXES = ("/api/cost-governance/", "/api/fabric-governance/")
_CLIENT_ROOT = re.compile(r"^/api/clients/?$")          # POST = create client
_CLIENT_ITEM = re.compile(r"^/api/clients/[^/]+/?$")    # DELETE = delete client


def role_of(session: Optional[dict]) -> UserRole:
    """The session's role; anything missing or unknown is treated as viewer."""
    try:
        return UserRole((session or {}).get("role") or "viewer")
    except ValueError:
        return UserRole.VIEWER


def page_permissions(role: UserRole) -> list[str]:
    return list(ROLE_PERMISSIONS.get(role, ROLE_PERMISSIONS[UserRole.VIEWER]))


def can_view_page(session: Optional[dict], path: str) -> bool:
    return path in page_permissions(role_of(session))


def check_api(session: dict, method: str, path: str) -> Optional[str]:
    """Return None if the call is allowed, else a message for the 403."""
    role = role_of(session)
    method = method.upper()
    if role == UserRole.ADMIN:
        return None
    if path.startswith("/api/users"):
        return "Administrator access required."
    if (method in _READ_METHODS or path.startswith(_ANY_ROLE_WRITE_PREFIXES)
            or (method == "POST" and _ANY_ROLE_WRITE_PATHS.match(path))):
        return None
    if role == UserRole.VIEWER:
        return "Your role (viewer) has read-only access. Ask an administrator for developer access."
    # developer
    if path.startswith(_ADMIN_WRITE_PREFIXES):
        return "Only administrators can change cost & governance settings."
    if (method == "POST" and _CLIENT_ROOT.match(path)) or (
            method == "DELETE" and _CLIENT_ITEM.match(path)):
        return "Only administrators can create or delete clients."
    return None
