"""Per-role API permissions (app/services/access_control.py + main middleware)."""

import pytest
from fastapi.testclient import TestClient

import app.main as m
from app.services import access_control as ac


def _client(role):
    c = TestClient(m.app)
    c.cookies.set("mig_session", m._session_signer.dumps(
        {"email": f"{role}@localhost.test", "display_name": role, "role": role, "permissions": []}))
    return c


@pytest.mark.parametrize("role,method,path,allowed", [
    # admin: everything
    ("admin", "POST", "/api/users/default", True),
    ("admin", "POST", "/api/clients/", True),
    ("admin", "POST", "/api/fabric-governance/default/roles", True),
    # developer: runs migrations, but no users / clients / governance changes
    ("developer", "GET", "/api/users/default", False),
    ("developer", "PUT", "/api/settings/default", True),
    ("developer", "POST", "/api/fabric/default/data-movement/run", True),
    ("developer", "PUT", "/api/clients/default", True),
    ("developer", "POST", "/api/clients/", False),
    ("developer", "DELETE", "/api/clients/default", False),
    ("developer", "POST", "/api/fabric-governance/default/roles", False),
    ("developer", "POST", "/api/cost-governance/default/roles", False),
    ("developer", "POST", "/api/fabric-governance/default/optimize", True),
    # viewer: read-only, plus assistant and insights
    ("viewer", "GET", "/api/dashboard/default/summary", True),
    ("viewer", "GET", "/api/fabric/default/job/runs", True),
    ("viewer", "PUT", "/api/settings/default", False),
    ("viewer", "POST", "/api/settings/default/connection-config/source/test", False),
    ("viewer", "POST", "/api/fabric/default/data-movement/run", False),
    ("viewer", "DELETE", "/api/fabric-scheduler/default/schedule/x", False),
    ("viewer", "POST", "/api/chatbot/message", True),
    ("viewer", "POST", "/api/cost-governance/default/optimize", True),
    ("viewer", "GET", "/api/users/default", False),
    # unknown / forged role values fall back to viewer
    ("superuser", "PUT", "/api/settings/default", False),
    ("superuser", "GET", "/api/dashboard/default/summary", True),
])
def test_policy(role, method, path, allowed):
    assert (ac.check_api({"role": role}, method, path) is None) is allowed


def test_middleware_returns_403_with_reason():
    r = _client("viewer").put("/api/settings/default", json={})
    assert r.status_code == 403
    assert "read-only" in r.json()["detail"]


def test_middleware_blocks_developer_user_admin():
    assert _client("developer").get("/api/users/default").status_code == 403


def test_pages_follow_role_not_cookie():
    # The cookie claims admin pages, but the role is viewer: page is refused.
    c = TestClient(m.app)
    c.cookies.set("mig_session", m._session_signer.dumps(
        {"email": "v@localhost.test", "display_name": "v", "role": "viewer",
         "permissions": ["/settings", "/users"]}))
    r = c.get("/settings", follow_redirects=False)
    assert r.status_code == 302 and r.headers["location"] == "/dashboard"


def test_data_movement_page_reachable_for_developer():
    r = _client("developer").get("/data-movement", follow_redirects=False)
    # 200, or a redirect only because the active path hides the page
    assert r.status_code in (200, 302)
    assert "/data-movement" in ac.page_permissions(ac.role_of({"role": "developer"}))
