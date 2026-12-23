"""Users API – CRUD for user management (admin only)."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from typing import Optional

from app.models.user_model import UserCreate, UserUpdate, UserRole
from app.services.user_service import UserService

router = APIRouter()
_svc = UserService()


class CreateUserRequest(BaseModel):
    email: str
    display_name: str
    role: str = "viewer"
    password: str  # required — no shared default password


class UpdateUserRequest(BaseModel):
    display_name: Optional[str] = None
    role: Optional[str] = None
    is_active: Optional[bool] = None


class ResetPasswordRequest(BaseModel):
    new_password: str


@router.get("/list")
def list_users():
    """List all registered users."""
    users = _svc.list_users()
    return {"users": [u.model_dump() for u in users]}


@router.post("/create")
def create_user(req: CreateUserRequest):
    """Create a new user (admin only)."""
    try:
        role = UserRole(req.role)
    except ValueError:
        raise HTTPException(400, f"Invalid role: {req.role}. Must be admin, developer, or viewer.")
    if len(req.password or "") < 8:
        raise HTTPException(400, "Password must be at least 8 characters.")
    data = UserCreate(email=req.email, display_name=req.display_name, role=role)
    ok = _svc.create_user(data, password=req.password)
    if not ok:
        raise HTTPException(500, "Failed to create user — check Snowflake connection.")
    return {"status": "created", "email": req.email}


@router.put("/{email}")
def update_user(email: str, req: UpdateUserRequest):
    """Update user properties."""
    role = UserRole(req.role) if req.role else None
    data = UserUpdate(display_name=req.display_name, role=role, is_active=req.is_active)
    ok = _svc.update_user(email, data)
    if not ok:
        raise HTTPException(500, "Failed to update user.")
    return {"status": "updated", "email": email}


@router.delete("/{email}")
def delete_user(email: str):
    """Delete a user (cannot delete the configured admin)."""
    from app.services.user_service import bootstrap_admin
    admin = bootstrap_admin()
    if admin and email.strip().lower() == admin["email"]:
        raise HTTPException(403, "Cannot delete the main administrator.")
    ok = _svc.delete_user(email)
    if not ok:
        raise HTTPException(500, "Failed to delete user.")
    return {"status": "deleted", "email": email}


@router.post("/{email}/reset-password")
def reset_password(email: str, req: ResetPasswordRequest):
    """Reset a user's password."""
    if len(req.new_password) < 8:
        raise HTTPException(400, "Password must be at least 8 characters.")
    ok = _svc.reset_password(email, req.new_password)
    if not ok:
        raise HTTPException(500, "Failed to reset password.")
    return {"status": "password_reset", "email": email}


@router.post("/init")
def init_users_table():
    """Initialize USERS table in Snowflake CONFIGDB."""
    ok = _svc.ensure_table()
    if not ok:
        raise HTTPException(500, "Failed to initialize users table — check Snowflake settings.")
    return {"status": "initialized"}
