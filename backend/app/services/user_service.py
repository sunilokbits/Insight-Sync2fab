"""User service – Snowflake-backed user management for SSO login."""

from __future__ import annotations

import hashlib
import hmac
import logging
import os
import secrets
from datetime import datetime, timezone
from typing import List, Optional

from app.models.user_model import (
    UserCreate, UserUpdate, UserRecord, UserRole, UserSession, ROLE_PERMISSIONS,
)

logger = logging.getLogger(__name__)

# ── SQL Templates ────────────────────────────────────────────────
_DB = "METACONFIGDB"
_SCHEMA = "MIGRATION_METADATA"
_TABLE = f"{_DB}.{_SCHEMA}.USERS"

_CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {_TABLE} (
    EMAIL VARCHAR(256) NOT NULL PRIMARY KEY,
    DISPLAY_NAME VARCHAR(256) NOT NULL,
    ROLE VARCHAR(20) NOT NULL DEFAULT 'viewer',
    IS_ACTIVE BOOLEAN DEFAULT TRUE,
    PASSWORD_HASH VARCHAR(256),
    CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    LAST_LOGIN TIMESTAMP_NTZ
)
"""

_SEED_ADMIN_SQL = f"""
MERGE INTO {_TABLE} AS t
USING (SELECT %s AS EMAIL) AS s
ON t.EMAIL = s.EMAIL
WHEN NOT MATCHED THEN INSERT (EMAIL, DISPLAY_NAME, ROLE, IS_ACTIVE, PASSWORD_HASH)
VALUES (%s, %s, 'admin', TRUE, %s)
"""

_PBKDF2_PREFIX = "pbkdf2_sha256"
_PBKDF2_ITERATIONS = 600_000


def _hash_password(password: str) -> str:
    return hashlib.sha256(password.encode()).hexdigest()


def hash_admin_password(password: str, iterations: int = _PBKDF2_ITERATIONS) -> str:
    """Salted PBKDF2 hash for ADMIN_PASSWORD_HASH: pbkdf2_sha256$<iters>$<salt>$<hex>."""
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), iterations).hex()
    return f"{_PBKDF2_PREFIX}${iterations}${salt}${digest}"


def _password_matches(password: str, stored: str) -> bool:
    """Constant-time check against a PBKDF2 hash or a legacy unsalted SHA-256 hash."""
    stored = (stored or "").strip()
    if not stored or password is None:
        return False
    if stored.startswith(_PBKDF2_PREFIX + "$"):
        try:
            _, iters, salt, digest = stored.split("$", 3)
            calc = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), int(iters)).hex()
        except (ValueError, TypeError):
            return False
        return hmac.compare_digest(calc, digest)
    return hmac.compare_digest(_hash_password(password), stored)


def bootstrap_admin() -> Optional[dict]:
    """The admin defined by environment / App Service settings, if configured.

    ADMIN_EMAIL + ADMIN_PASSWORD_HASH (from hash_admin_password) are both
    required; ADMIN_DISPLAY_NAME is optional. Nothing is hard-coded, so a
    deployment without these settings simply has no built-in admin.
    """
    email = os.getenv("ADMIN_EMAIL", "").strip().lower()
    pw_hash = os.getenv("ADMIN_PASSWORD_HASH", "").strip()
    if not email or not pw_hash:
        return None
    return {"email": email, "name": os.getenv("ADMIN_DISPLAY_NAME", "").strip() or "Administrator",
            "pw_hash": pw_hash}


def _admin_session(admin: dict) -> UserSession:
    return UserSession(email=admin["email"], display_name=admin["name"], role=UserRole.ADMIN,
                       permissions=ROLE_PERMISSIONS[UserRole.ADMIN])


def _check_bootstrap_admin(email: str, password: str) -> Optional[UserSession]:
    admin = bootstrap_admin()
    if admin and (email or "").strip().lower() == admin["email"] and _password_matches(password, admin["pw_hash"]):
        return _admin_session(admin)
    return None


class UserService:
    """Manages users in Snowflake METACONFIGDB.MIGRATION_METADATA.USERS table."""

    def __init__(self):
        pass

    def _get_connection(self):
        """Get Snowflake connection – tries env vars first, then file-based config."""
        import os
        import snowflake.connector

        # 1) Try environment variables (works reliably on Azure App Service)
        sf_account = os.getenv("SNOWFLAKE_ACCOUNT")
        sf_user = os.getenv("SNOWFLAKE_USER")
        sf_password = os.getenv("SNOWFLAKE_PASSWORD")
        if sf_account and sf_user and sf_password:
            try:
                return snowflake.connector.connect(
                    account=sf_account,
                    user=sf_user,
                    password=sf_password,
                    role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
                    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "MIGRATION_WH"),
                    database=_DB,
                    schema=_SCHEMA,
                )
            except Exception as e:
                logger.error(f"Env-var Snowflake connection failed: {e}")

        # 2) Fallback to file-based client config
        try:
            from app.services.settings_service import SettingsService
            svc = SettingsService()
            client = svc.get_settings("default")
            if client and client.account:
                from app.engine.snowflake_connector import get_snowflake_connection
                return get_snowflake_connection(client)
        except Exception as e:
            logger.error(f"File-based Snowflake connection failed: {e}")

        return None

    def ensure_table(self) -> bool:
        """Create USERS table and seed admin if not exists."""
        conn = self._get_connection()
        if not conn:
            return False
        try:
            cur = conn.cursor()
            cur.execute(f"CREATE DATABASE IF NOT EXISTS {_DB}")
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {_SCHEMA}")
            cur.execute(_CREATE_TABLE_SQL)
            # Seed the configured admin (if any) so it also appears in the table.
            admin = bootstrap_admin()
            if admin:
                cur.execute(_SEED_ADMIN_SQL, (admin["email"], admin["email"], admin["name"], admin["pw_hash"]))
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"ensure_table failed: {e}")
            return False
        finally:
            conn.close()

    def authenticate(self, email: str, password: str) -> Optional[UserSession]:
        """Authenticate user by email + password. Returns session or None.

        The configured admin (ADMIN_EMAIL / ADMIN_PASSWORD_HASH) is checked
        first, so it works even when the Snowflake user store is unavailable.
        """
        admin_session = _check_bootstrap_admin(email, password)
        if admin_session:
            return admin_session
        conn = self._get_connection()
        if not conn:
            return None
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            cur.execute(
                f"SELECT EMAIL, DISPLAY_NAME, ROLE, IS_ACTIVE, PASSWORD_HASH "
                f"FROM {_TABLE} WHERE EMAIL = %s",
                (email,),
            )
            row = cur.fetchone()
            if not row:
                return None
            db_email, display_name, role_str, is_active, pw_hash = row
            if not is_active:
                return None
            if not _password_matches(password, pw_hash):
                return None
            role = UserRole(role_str)
            # Update last_login
            cur.execute(
                f"UPDATE {_TABLE} SET LAST_LOGIN = CURRENT_TIMESTAMP() WHERE EMAIL = %s",
                (email,),
            )
            conn.commit()
            return UserSession(
                email=db_email,
                display_name=display_name,
                role=role,
                permissions=ROLE_PERMISSIONS[role],
            )
        except Exception as e:
            logger.error(f"authenticate error: {e}")
            return None
        finally:
            conn.close()

    def list_users(self) -> List[UserRecord]:
        """List all users."""
        conn = self._get_connection()
        if not conn:
            logger.warning("list_users: No Snowflake connection, returning the configured admin only")
            admin = bootstrap_admin()
            return [UserRecord(
                email=admin["email"],
                display_name=admin["name"],
                role=UserRole.ADMIN,
                is_active=True,
                created_at=datetime.now(timezone.utc).isoformat(),
            )] if admin else []
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            cur.execute(
                f"SELECT EMAIL, DISPLAY_NAME, ROLE, IS_ACTIVE, CREATED_AT, LAST_LOGIN "
                f"FROM {_TABLE} ORDER BY CREATED_AT"
            )
            rows = cur.fetchall()
            logger.info(f"list_users: fetched {len(rows)} rows from Snowflake")
            users = []
            for row in rows:
                users.append(UserRecord(
                    email=row[0],
                    display_name=row[1],
                    role=UserRole(row[2]),
                    is_active=row[3],
                    created_at=str(row[4]) if row[4] else None,
                    last_login=str(row[5]) if row[5] else None,
                ))
            return users
        except Exception as e:
            logger.error(f"list_users error: {e}")
            return []
        finally:
            conn.close()

    def create_user(self, data: UserCreate, password: str) -> bool:
        """Create a new user (the API enforces a minimum password length)."""
        if not password:
            return False
        conn = self._get_connection()
        if not conn:
            return False
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            pw_hash = _hash_password(password)
            cur.execute(
                f"INSERT INTO {_TABLE} (EMAIL, DISPLAY_NAME, ROLE, IS_ACTIVE, PASSWORD_HASH) "
                "VALUES (%s, %s, %s, %s, %s)",
                (data.email, data.display_name, data.role.value, data.is_active, pw_hash),
            )
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"create_user error: {e}")
            return False
        finally:
            conn.close()

    def update_user(self, email: str, data: UserUpdate) -> bool:
        """Update user fields."""
        conn = self._get_connection()
        if not conn:
            return False
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            sets = []
            params = []
            if data.display_name is not None:
                sets.append("DISPLAY_NAME = %s")
                params.append(data.display_name)
            if data.role is not None:
                sets.append("ROLE = %s")
                params.append(data.role.value)
            if data.is_active is not None:
                sets.append("IS_ACTIVE = %s")
                params.append(data.is_active)
            if not sets:
                return True
            params.append(email)
            cur.execute(
                f"UPDATE {_TABLE} SET {', '.join(sets)} WHERE EMAIL = %s",
                tuple(params),
            )
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"update_user error: {e}")
            return False
        finally:
            conn.close()

    def delete_user(self, email: str) -> bool:
        """Delete a user (can't delete the configured admin)."""
        admin = bootstrap_admin()
        if admin and (email or "").strip().lower() == admin["email"]:
            return False
        conn = self._get_connection()
        if not conn:
            return False
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            cur.execute(f"DELETE FROM {_TABLE} WHERE EMAIL = %s", (email,))
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"delete_user error: {e}")
            return False
        finally:
            conn.close()

    def reset_password(self, email: str, new_password: str) -> bool:
        """Reset user password."""
        conn = self._get_connection()
        if not conn:
            return False
        try:
            cur = conn.cursor()
            cur.execute(f"USE DATABASE {_DB}")
            cur.execute(f"USE SCHEMA {_SCHEMA}")
            pw_hash = _hash_password(new_password)
            cur.execute(
                f"UPDATE {_TABLE} SET PASSWORD_HASH = %s WHERE EMAIL = %s",
                (pw_hash, email),
            )
            conn.commit()
            return True
        except Exception as e:
            logger.error(f"reset_password error: {e}")
            return False
        finally:
            conn.close()
