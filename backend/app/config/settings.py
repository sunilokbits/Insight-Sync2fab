"""Application configuration loaded from environment and config files."""

from __future__ import annotations

import os
from functools import lru_cache
from typing import Optional

from pydantic_settings import BaseSettings
from pydantic import Field


class Settings(BaseSettings):
    """Central application settings – all values driven by env / .env file."""

    # App
    app_env: str = Field("development", alias="APP_ENV")
    app_secret_key: str = Field("change-me", alias="APP_SECRET_KEY")
    app_host: str = Field("0.0.0.0", alias="APP_HOST")
    app_port: int = Field(8013, alias="APP_PORT")

    # Snowflake defaults (overridden per-client via config)
    snowflake_account: str = Field("", alias="SNOWFLAKE_ACCOUNT")
    snowflake_user: str = Field("", alias="SNOWFLAKE_USER")
    snowflake_password: str = Field("", alias="SNOWFLAKE_PASSWORD")
    snowflake_role: str = Field("SYSADMIN", alias="SNOWFLAKE_ROLE")
    snowflake_warehouse: str = Field("MIGRATION_WH", alias="SNOWFLAKE_WAREHOUSE")
    snowflake_database: str = Field("MIGRATION_DB", alias="SNOWFLAKE_DATABASE")

    # Redis
    redis_url: str = Field("redis://localhost:6379/0", alias="REDIS_URL")

    # Metadata DB
    metadata_db_url: str = Field(
        "sqlite:///./migration_metadata.db", alias="METADATA_DB_URL"
    )

    # Alerts
    smtp_host: Optional[str] = Field(None, alias="SMTP_HOST")
    smtp_port: int = Field(587, alias="SMTP_PORT")
    smtp_user: Optional[str] = Field(None, alias="SMTP_USER")
    smtp_password: Optional[str] = Field(None, alias="SMTP_PASSWORD")
    teams_webhook_url: Optional[str] = Field(None, alias="TEAMS_WEBHOOK_URL")

    class Config:
        env_file = ".env"
        env_file_encoding = "utf-8"
        populate_by_name = True


@lru_cache()
def get_settings() -> Settings:
    return Settings()
