"""Embedding the app in the Fabric App: frame allow-list, cookie, CSRF guard."""

from fastapi.testclient import TestClient
from starlette.requests import Request
from starlette.responses import Response

import app.main as m

client = TestClient(m.app)


def _request(proto: str) -> Request:
    return Request({"type": "http", "method": "GET", "path": "/", "scheme": "http", "server": ("testserver", 80),
                    "headers": [(b"host", b"testserver"), (b"x-forwarded-proto", proto.encode())]})


def test_pages_may_only_be_framed_by_the_app_and_fabric():
    csp = client.get("/login").headers["content-security-policy"]
    assert csp.startswith("frame-ancestors 'self' ")
    assert "https://wide-dawn-6bf9e7cae1-westus.webapp.fabricapps.net" in csp
    assert "https://app.fabric.microsoft.com" in csp
    assert "*" not in csp.replace("*.fabric.microsoft.com", "").replace("*.powerbi.com", "")


def test_https_session_cookie_works_in_a_cross_site_frame():
    resp = Response()
    m._set_session_cookie(resp, _request("https"), {"email": "a@b.test", "role": "viewer"})
    cookie = resp.headers["set-cookie"].lower()
    assert "samesite=none" in cookie and "secure" in cookie and "partitioned" in cookie and "httponly" in cookie


def test_plain_http_keeps_samesite_lax():
    resp = Response()
    m._set_session_cookie(resp, _request("http"), {"email": "a@b.test", "role": "viewer"})
    cookie = resp.headers["set-cookie"].lower()
    assert "samesite=lax" in cookie and "partitioned" not in cookie


def test_writes_from_another_site_are_blocked():
    r = client.post("/logout", headers={"Origin": "https://evil.example"}, follow_redirects=False)
    assert r.status_code == 403
    r = client.post("/logout", headers={"Origin": "null"}, follow_redirects=False)
    assert r.status_code == 403


def test_writes_from_the_app_itself_or_without_origin_are_allowed():
    assert client.post("/logout", headers={"Origin": "http://testserver"}, follow_redirects=False).status_code == 302
    assert client.post("/logout", follow_redirects=False).status_code == 302
    # Reads are never blocked by Origin.
    assert client.get("/login", headers={"Origin": "https://evil.example"}).status_code == 200


def test_logout_clears_both_cookie_variants_over_https():
    r = client.post("/logout", headers={"x-forwarded-proto": "https"}, follow_redirects=False)
    cookies = [v.lower() for k, v in r.headers.raw if k.decode().lower() == "set-cookie" for v in [v.decode()]]
    assert any("partitioned" in c and "max-age=0" in c for c in cookies)
    assert any("samesite=lax" in c and "max-age=0" in c for c in cookies)
