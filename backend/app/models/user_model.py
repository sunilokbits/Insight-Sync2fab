"""User model – roles and permissions for SSO-based access control."""

from __future__ import annotations
from enum import Enum
from typing import Optional, List
from pydantic import BaseModel, EmailStr
from datetime import datetime


class UserRole(str, Enum):
    ADMIN = "admin"
    DEVELOPER = "developer"
    VIEWER = "viewer"


# ── Cart permission mapping per role ─────────────────────
ROLE_PERMISSIONS: dict[UserRole, List[str]] = {
    UserRole.ADMIN: [
        "/dashboard", "/settings", "/assessment", "/job-configuration",
        "/scheduler", "/conversion", "/data-movement", "/data-migration", "/validation",
        "/monitoring", "/cost-governance", "/reports", "/data-modeling", "/users",
    ],
    UserRole.DEVELOPER: [
        "/dashboard", "/settings", "/assessment", "/job-configuration",
        "/scheduler", "/conversion", "/data-movement", "/data-migration", "/validation",
        "/monitoring", "/reports", "/data-modeling",
    ],
    UserRole.VIEWER: [
        "/dashboard", "/monitoring", "/reports", "/cost-governance",
    ],
}


class UserCreate(BaseModel):
    email: str
    display_name: str
    role: UserRole = UserRole.VIEWER
    is_active: bool = True


class UserUpdate(BaseModel):
    display_name: Optional[str] = None
    role: Optional[UserRole] = None
    is_active: Optional[bool] = None


class UserRecord(BaseModel):
    email: str
    display_name: str
    role: UserRole
    is_active: bool = True
    created_at: Optional[str] = None
    last_login: Optional[str] = None


class UserSession(BaseModel):
    email: str
    display_name: str
    role: UserRole
    permissions: List[str]
