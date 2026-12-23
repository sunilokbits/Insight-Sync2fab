"""The built-in admin comes only from configuration - no hard-coded login."""

from app.services import user_service as us


def _no_snowflake(monkeypatch):
    monkeypatch.setattr(us.UserService, "_get_connection", lambda self: None)


def test_no_admin_configured_means_no_login(monkeypatch):
    _no_snowflake(monkeypatch)
    monkeypatch.delenv("ADMIN_EMAIL", raising=False)
    monkeypatch.delenv("ADMIN_PASSWORD_HASH", raising=False)
    svc = us.UserService()
    assert svc.authenticate("someone@example.com", "anything-at-all") is None
    assert svc.list_users() == []


def test_configured_admin_can_sign_in(monkeypatch):
    _no_snowflake(monkeypatch)
    monkeypatch.setenv("ADMIN_EMAIL", "Admin@Example.com")
    monkeypatch.setenv("ADMIN_DISPLAY_NAME", "Ops Admin")
    monkeypatch.setenv("ADMIN_PASSWORD_HASH", us.hash_admin_password("correct horse battery", iterations=1000))
    svc = us.UserService()
    s = svc.authenticate("admin@example.com", "correct horse battery")
    assert s and s.role == us.UserRole.ADMIN and s.display_name == "Ops Admin"
    assert svc.authenticate("admin@example.com", "wrong password") is None
    assert svc.authenticate("other@example.com", "correct horse battery") is None
    assert svc.delete_user("ADMIN@example.com") is False  # can't delete the configured admin


def test_hash_format_and_legacy_sha256():
    h = us.hash_admin_password("pw-12345678", iterations=1000)
    assert h.startswith("pbkdf2_sha256$1000$") and h != us.hash_admin_password("pw-12345678", iterations=1000)
    assert us._password_matches("pw-12345678", h)
    assert us._password_matches("pw-12345678", us._hash_password("pw-12345678"))  # existing Snowflake users
    assert not us._password_matches("pw-12345678", "pbkdf2_sha256$broken")


def test_no_credentials_left_in_source():
    import inspect
    src = inspect.getsource(us)
    assert "@insight.com" not in src and "Admin@" not in src and "Welcome@" not in src
