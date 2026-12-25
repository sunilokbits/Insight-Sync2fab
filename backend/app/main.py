"""FastAPI application entry point."""

import json
import logging
import os
import secrets
from pathlib import Path

from fastapi import FastAPI, Request, Form, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer
from starlette.concurrency import run_in_threadpool

try:  # load backend/.env so APP_SECRET_KEY is available for local runs
    from dotenv import load_dotenv as _load_dotenv
    _load_dotenv()
except Exception:  # noqa: BLE001
    pass

from app.api import (
    clients_router,
    settings_router,
    assessment_router,
    conversion_router,
    data_migration_router,
    validation_router,
    monitoring_router,
    cost_governance_router,
    scheduler_router,
    reports_router,
    data_modeling_router,
    dashboard_router,
    users_router,
    migration_path_router,
    snowflake_source_router,
    fabric_router,
    fabric_scheduler_router,
    fabric_governance_router,
    fabric_data_modeling_router,
    fabric_sql_conversion_router,
    chatbot_router,
)
from app.services.user_service import UserService
from app.services import access_control as _access
from app.services.sso_service import is_sso_configured, get_auth_url, complete_auth
from app.services.migration_path_service import MigrationPathService

# Migration-path service drives nav/page gating for the active client.
_path_svc = MigrationPathService()
# Single-tenant demo: the UI operates on the "default" client.
_UI_CLIENT_ID = "default"


def _active_path_context() -> dict:
    """Return the active migration-path context for the UI client.

    Never raises — falls back to the default path so the UI always renders.
    """
    try:
        return _path_svc.path_context(_UI_CLIENT_ID)
    except Exception:  # noqa: BLE001
        default_key = _path_svc.registry().default_path_key()
        path = _path_svc.get_path(default_key)
        return {
            "migration_path": path.key,
            "source_type": path.source_types[0] if path.source_types else "",
            "destination_type": path.destination_type,
            "path_label": path.label,
            "indicator": path.indicator.model_dump(),
            "visible_pages": path.visible_pages,
            "features": path.features,
            "all_paths": [{"key": p.key, "label": p.label, "default": p.default}
                          for p in _path_svc.list_paths()],
        }


# Pages always reachable regardless of the active migration path.
_ALWAYS_ALLOWED_PAGES = {"/dashboard", "/settings", "/users", "/help"}

TEMPLATES_DIR = Path(__file__).parent / "templates"
templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

# ── Cookie-based session ─────────────────────────────────
# The session cookie is signed with APP_SECRET_KEY, so it can't be edited
# (e.g. to claim the admin role) or forged. Old unsigned cookies are
# rejected, which simply sends the user back to the login page.
SESSION_COOKIE = "mig_session"
SESSION_MAX_AGE_SECONDS = 12 * 60 * 60  # 12 hours
_logger = logging.getLogger(__name__)
_secret_key = os.getenv("APP_SECRET_KEY", "")
if not _secret_key or _secret_key in ("change-me", "change-this-to-a-secure-random-key") or len(_secret_key) < 32:
    # No real key configured: use a random per-process key. Sessions then
    # don't survive a restart, but can never be forged.
    _logger.warning("APP_SECRET_KEY is not set; using a random key (sessions reset on restart).")
    _secret_key = secrets.token_urlsafe(48)
_session_signer = URLSafeTimedSerializer(_secret_key, salt="mig-session")
_user_service = UserService()

app = FastAPI(
    title="SQL → Snowflake Migration Studio",
    description="Enterprise-grade, configuration-driven migration platform",
    version="1.0.0",
)

# Brand assets (logo, favicon). Public: the login page needs them.
app.mount("/static", StaticFiles(directory=str(Path(__file__).parent / "static")), name="static")

# The UI is same-origin, so no cross-origin access is needed by default.
# Set CORS_ORIGINS (comma-separated) to allow specific trusted origins.
# Never "*" together with cookies: that would let any website read the API
# with a signed-in user's session.
_cors_origins = [o.strip() for o in os.getenv("CORS_ORIGINS", "").split(",") if o.strip()]
if _cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=_cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

# ── API routers ──────────────────────────────────────────
app.include_router(clients_router, prefix="/api/clients", tags=["Clients"])
app.include_router(settings_router, prefix="/api/settings", tags=["Settings Cart"])
app.include_router(assessment_router, prefix="/api/assessment", tags=["Assessment Cart"])
app.include_router(conversion_router, prefix="/api/conversion", tags=["Conversion Cart"])
app.include_router(data_migration_router, prefix="/api/data-migration", tags=["Data Migration Cart"])
app.include_router(validation_router, prefix="/api/validation", tags=["Validation Cart"])
app.include_router(monitoring_router, prefix="/api/monitoring", tags=["Monitoring Cart"])
app.include_router(
    cost_governance_router,
    prefix="/api/cost-governance",
    tags=["Cost & Governance Cart"],
)
app.include_router(
    scheduler_router,
    prefix="/api/scheduler",
    tags=["Job Scheduler Cart"],
)
app.include_router(
    reports_router,
    prefix="/api/reports",
    tags=["Reports Cart"],
)
app.include_router(
    data_modeling_router,
    prefix="/api/data-modeling",
    tags=["Data Modeling Cart"],
)
app.include_router(
    dashboard_router,
    prefix="/api/dashboard",
    tags=["Dashboard"],
)
app.include_router(
    users_router,
    prefix="/api/users",
    tags=["Users"],
)
app.include_router(
    migration_path_router,
    prefix="/api/migration-path",
    tags=["Migration Path"],
)
app.include_router(
    snowflake_source_router,
    prefix="/api/snowflake-source",
    tags=["Snowflake Source"],
)
app.include_router(
    fabric_router,
    prefix="/api/fabric",
    tags=["Fabric Destination"],
)
app.include_router(
    fabric_scheduler_router,
    prefix="/api/fabric-scheduler",
    tags=["Fabric Job Scheduler"],
)
app.include_router(
    fabric_governance_router,
    prefix="/api/fabric-governance",
    tags=["Fabric Cost & Governance"],
)
app.include_router(
    fabric_data_modeling_router,
    prefix="/api/fabric-data-modeling",
    tags=["Fabric Data Modeling"],
)
app.include_router(
    fabric_sql_conversion_router,
    prefix="/api/fabric-sql-conversion",
    tags=["Fabric SQL Conversion"],
)
app.include_router(
    chatbot_router,
    prefix="/api/chatbot",
    tags=["Chatbot"],
)


@app.get("/api/health")
async def health():
    return {"status": "ok", "service": "migration-studio"}


# ── Ensure "default" client exists on startup ────────────
@app.on_event("startup")
async def _ensure_default_client():
    import os, json as _json
    from app.services.client_service import ClientService
    from app.models.client_config import ClientConfig
    from app.models.settings_model import (
        SnowflakeEnvironmentConfig, WarehouseConfig, SchemaConfig,
        MetadataDrivenConfig, LayerConfig, TableJobConfig,
        CloudProvider, SnowflakeEdition,
    )
    from app.models.source_model import SourceConnection, SourceConfig, SourceType

    svc = ClientService()
    client = svc.get_client("default")

    # ── Snowflake env from environment variables ──
    sf_account  = os.getenv("SNOWFLAKE_ACCOUNT")
    sf_user     = os.getenv("SNOWFLAKE_USER")
    sf_password = os.getenv("SNOWFLAKE_PASSWORD")

    sf_env = None
    if sf_account and sf_user and sf_password:
        # Warehouse config
        wh_name = os.getenv("SNOWFLAKE_WAREHOUSE", "MIGRATION_WH")
        wh_size = os.getenv("SNOWFLAKE_WAREHOUSE_SIZE", "Small")
        wh_suspend = int(os.getenv("SNOWFLAKE_WAREHOUSE_SUSPEND", "300"))
        wh_resume = os.getenv("SNOWFLAKE_WAREHOUSE_RESUME", "true").lower() == "true"

        # Databases (comma-separated)
        db_str = os.getenv("SNOWFLAKE_DATABASES", "MIGRATION_DB,METACONFIGDB")
        databases = [d.strip() for d in db_str.split(",") if d.strip()]

        # Schemas (JSON array or default)
        schemas_json = os.getenv("SNOWFLAKE_SCHEMAS", "")
        if schemas_json:
            try:
                schemas_raw = _json.loads(schemas_json)
                schemas = [SchemaConfig(**s) for s in schemas_raw]
            except Exception:
                schemas = []
        else:
            # Default schemas: MIGRATION_DB gets RAW/BRONZE/SILVER, METACONFIGDB gets MIGRATION_METADATA
            schemas = [
                SchemaConfig(database_name="MIGRATION_DB", schema_name="RAW"),
                SchemaConfig(database_name="MIGRATION_DB", schema_name="BRONZE"),
                SchemaConfig(database_name="MIGRATION_DB", schema_name="SILVER"),
                SchemaConfig(database_name="METACONFIGDB", schema_name="MIGRATION_METADATA"),
            ]

        # Metadata-driven config (table_jobs from JSON env var)
        md_enabled = os.getenv("METADATA_DRIVEN_ENABLED", "true").lower() == "true"
        table_jobs_json = os.getenv("METADATA_TABLE_JOBS", "")
        table_jobs = []
        if table_jobs_json:
            try:
                tj_raw = _json.loads(table_jobs_json)
                table_jobs = [TableJobConfig(**tj) for tj in tj_raw]
            except Exception:
                table_jobs = []
        if not table_jobs:
            # Default table jobs matching local config
            table_jobs = [
                TableJobConfig(source_schema="dbo", source_table="BillingTable",
                               load_type="incremental", incremental_column="BillID",
                               primary_key="BillID", engine="spark", enabled=True),
                TableJobConfig(source_schema="dbo", source_table="DimDate",
                               load_type="full", engine="pandas", enabled=True),
                TableJobConfig(source_schema="dbo", source_table="DimDepartment",
                               load_type="full", engine="pandas", enabled=True),
            ]

        metadata_config = MetadataDrivenConfig(
            enabled=md_enabled,
            layers=[
                LayerConfig(schema_name="RAW", enabled=True, description="Landing zone – exact copy from source"),
                LayerConfig(schema_name="BRONZE", enabled=True, description="Cleansed, typed, deduped"),
                LayerConfig(schema_name="SILVER", enabled=True, description="Business-ready, conformed, enriched"),
            ],
            table_jobs=table_jobs,
        )

        sf_env = SnowflakeEnvironmentConfig(
            client_id="default",
            account=sf_account,
            user=sf_user,
            password=sf_password,
            cloud=CloudProvider(os.getenv("SNOWFLAKE_CLOUD", "azure")),
            region=os.getenv("SNOWFLAKE_REGION", "AZURE_CENTRALINDIA"),
            edition=SnowflakeEdition(os.getenv("SNOWFLAKE_EDITION", "standard")),
            role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
            warehouses=[WarehouseConfig(
                name=wh_name, size=wh_size,
                auto_suspend_seconds=wh_suspend, auto_resume=wh_resume,
            )],
            databases=databases,
            schemas=schemas,
            metadata_config=metadata_config,
            is_trial=False,
        )

    # ── Source connection from environment variables ──
    src_host = os.getenv("SOURCE_HOST")
    src_user = os.getenv("SOURCE_USERNAME")
    src_pass = os.getenv("SOURCE_PASSWORD")
    src_cfg = None
    # Placeholder values from .env.example must never become a real source.
    _placeholder = any(p in (src_host or "").lower() for p in ("your-server", "myserver", "<", "example"))
    if src_host and src_user and src_pass and not _placeholder:
        src_cfg = SourceConfig(
            connection=SourceConnection(
                client_id="default",
                source_id=os.getenv("SOURCE_ID", "env_source"),
                source_type=SourceType(os.getenv("SOURCE_TYPE", "azure_sql")),
                host=src_host,
                port=int(os.getenv("SOURCE_PORT", "1433")),
                database=os.getenv("SOURCE_DATABASE", ""),
                username=src_user,
                password=src_pass,
            ),
            selected_tables=[],
        )

    # ── Create or update the client ──
    if not client:
        svc.create_client(ClientConfig(
            client_id="default",
            client_name="default",
            description="Auto-created from Settings page",
            snowflake_env=sf_env,
            sources=[src_cfg] if src_cfg else [],
        ))
    else:
        needs_update = False

        # Always sync full snowflake_env from env vars (ensures Azure matches local)
        if sf_env:
            client.snowflake_env = sf_env
            needs_update = True

        # Seed the source from env vars only when it doesn't exist yet. Once
        # saved on the Settings page, the saved values win — overwriting them
        # on every restart silently reverted users' source connections.
        # Set SOURCE_SYNC_ON_STARTUP=true to force the old "env wins" behaviour.
        if src_cfg:
            existing_src = next(
                (s for s in client.sources if s.connection.source_id == src_cfg.connection.source_id),
                None,
            )
            force_sync = os.getenv("SOURCE_SYNC_ON_STARTUP", "false").lower() == "true"
            if not existing_src:
                client.sources.append(src_cfg)
                needs_update = True
            elif force_sync and (existing_src.connection.host != src_cfg.connection.host or
                                 existing_src.connection.password != src_cfg.connection.password or
                                 existing_src.connection.username != src_cfg.connection.username or
                                 existing_src.connection.database != src_cfg.connection.database):
                idx = client.sources.index(existing_src)
                src_cfg.selected_tables = existing_src.selected_tables
                client.sources[idx] = src_cfg
                needs_update = True

        if needs_update:
            svc.update_client("default", client)


@app.on_event("startup")
async def _ensure_users_table():
    _user_service.ensure_table()


@app.on_event("startup")
async def _prewarm_caches():
    """Warm the Key Vault, scheduler and LH_Control caches in the background
    so the first Dashboard/Monitoring load after a restart isn't the one
    paying ~10s of OneLake round-trips. Best effort; never blocks startup."""
    import threading

    def _warm():
        try:
            from app.services.migration_path_service import MigrationPathService
            from app.services.client_service import ClientService
            from app.services.scheduler_service import SchedulerService
            client_svc = ClientService()
            ctx = MigrationPathService().path_context("default")
            if (ctx or {}).get("destination_type") != "fabric":
                SchedulerService().list_schedules("default")
                return
            from concurrent.futures import ThreadPoolExecutor
            from app.services.control_store import ControlStore, TABLE_JOBS
            from app.services.fabric_scheduler_service import FabricSchedulerService
            from app.services.metadata_service import (
                MDT_JOB_RUN, MDT_JOB_RUN_TABLE, MDT_VALIDATION_RESULT)
            cs = ControlStore(client_svc)
            with ThreadPoolExecutor(max_workers=5) as pool:
                pool.submit(FabricSchedulerService().list_schedules, "default")
                list(pool.map(lambda t: cs.read_rows("default", t),
                              (MDT_JOB_RUN, MDT_JOB_RUN_TABLE, MDT_VALIDATION_RESULT, TABLE_JOBS)))
            logging.getLogger(__name__).info("Startup cache prewarm finished")
        except Exception as exc:  # noqa: BLE001
            logging.getLogger(__name__).info("Startup cache prewarm skipped: %s", exc)

    threading.Thread(target=_warm, name="cache-prewarm", daemon=True).start()


# ── Helper ───────────────────────────────────────────────
def _get_session(request: Request) -> dict | None:
    """Return the session from the signed cookie, or None when the cookie is
    missing, tampered with, expired, or in the old unsigned format."""
    raw = request.cookies.get(SESSION_COOKIE)
    if not raw:
        return None
    try:
        data = _session_signer.loads(raw, max_age=SESSION_MAX_AGE_SECONDS)
    except (BadSignature, SignatureExpired):
        return None
    if not isinstance(data, dict):
        return None
    # Page permissions always come from the role, not the cookie's copy.
    role = _access.role_of(data)
    data["role"] = role.value
    data["permissions"] = _access.page_permissions(role)
    return data


def _is_logged_in(request: Request) -> bool:
    return _get_session(request) is not None


def _is_https(request: Request) -> bool:
    return request.headers.get("x-forwarded-proto", request.url.scheme) == "https"


def _write_session_cookie(response: Response, request: Request, value: str, max_age: int) -> None:
    """Over HTTPS the session cookie is SameSite=None + Partitioned so the app
    keeps its sign-in when embedded in the Fabric App (a cross-site frame).
    Partitioned (CHIPS) keeps the framed copy separate from the top-level one.
    Cross-site request forgery is blocked by _block_cross_site_writes instead.
    Plain-HTTP local runs keep SameSite=Lax.

    Written by hand: Starlette only emits `Partitioned` on Python 3.14+.
    The value is itsdangerous URL-safe text, so it needs no quoting."""
    if _is_https(request):
        response.headers.append(
            "set-cookie",
            f"{SESSION_COOKIE}={value}; Max-Age={max_age}; Path=/; Secure; HttpOnly; SameSite=None; Partitioned")
    else:
        response.set_cookie(SESSION_COOKIE, value, max_age=max_age, httponly=True, samesite="lax")


def _set_session_cookie(response: Response, request: Request, session_data: dict) -> None:
    """Write the signed session cookie."""
    _write_session_cookie(response, request, _session_signer.dumps(session_data), SESSION_MAX_AGE_SECONDS)


# ── Embedding in the Fabric App ──────────────────────────
# Only these sites may show the app in a frame (CSP frame-ancestors). Override
# with FRAME_ANCESTORS (space-separated CSP sources). The Fabric portal hosts
# are included because Fabric may render the Fabric App inside its portal.
_DEFAULT_FRAME_ANCESTORS = (
    "'self' https://wide-dawn-6bf9e7cae1-westus.webapp.fabricapps.net "
    "https://app.fabric.microsoft.com https://*.fabric.microsoft.com "
    "https://app.powerbi.com https://*.powerbi.com"
)
_FRAME_ANCESTORS = " ".join((os.getenv("FRAME_ANCESTORS") or _DEFAULT_FRAME_ANCESTORS).split())
_UNSAFE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


def _own_origin(request: Request) -> str:
    scheme = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host") or request.headers.get("host") or request.url.netloc
    return f"{scheme}://{host}".lower()


@app.middleware("http")
async def _block_cross_site_writes(request: Request, call_next):
    """Reject state-changing requests sent by another website (CSRF).

    Browsers attach an Origin header to cross-site writes, so a write whose
    Origin is not this app (or a configured CORS origin) is refused. Requests
    without Origin (scripts, health probes, tests) carry no browser cookies
    from another site and are allowed."""
    if request.method in _UNSAFE_METHODS:
        origin = (request.headers.get("origin") or "").rstrip("/").lower()
        if origin and origin != _own_origin(request) and origin not in {o.lower() for o in _cors_origins}:
            logging.getLogger(__name__).warning(
                "Blocked cross-site %s %s from origin %s", request.method, request.url.path, origin)
            return JSONResponse({"detail": "Cross-site request blocked."}, status_code=403)
    response = await call_next(request)
    response.headers["Content-Security-Policy"] = f"frame-ancestors {_FRAME_ANCESTORS}"
    return response


# ── API authentication ───────────────────────────────────
# Every /api route needs a logged-in session, and the session's role must
# allow the call (see app/services/access_control.py for the policy).
_PUBLIC_API_PATHS = {"/api/health"}


@app.middleware("http")
async def _require_api_session(request: Request, call_next):
    path = request.url.path
    if path.startswith("/api/") and path not in _PUBLIC_API_PATHS and request.method != "OPTIONS":
        session = _get_session(request)
        if session is None:
            return JSONResponse({"detail": "Not authenticated. Please sign in."}, status_code=401)
        denied = _access.check_api(session, request.method, path)
        if denied:
            logging.getLogger(__name__).info(
                "403 %s %s for role=%s", request.method, path, session.get("role"))
            return JSONResponse({"detail": denied}, status_code=403)
    return await call_next(request)


# ── Login ────────────────────────────────────────────────
@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    if _is_logged_in(request):
        return RedirectResponse("/dashboard", status_code=302)
    return templates.TemplateResponse(request=request, name="login.html", context={
        "error": None, "email": "", "sso_enabled": is_sso_configured()
    })


@app.post("/login", response_class=HTMLResponse)
async def login_submit(request: Request, email: str = Form(...), password: str = Form(...)):
    # authenticate() queries Snowflake — run it off the event loop.
    session = await run_in_threadpool(_user_service.authenticate, email, password)
    if session:
        response = RedirectResponse("/dashboard", status_code=302)
        _set_session_cookie(response, request, {
            "email": session.email,
            "display_name": session.display_name,
            "role": session.role.value,
            "permissions": session.permissions,
        })
        return response
    return templates.TemplateResponse(
        request=request, name="login.html", context={
            "error": "Invalid credentials. Please try again.", "email": email, "sso_enabled": is_sso_configured()
        }
    )


@app.post("/logout")
async def logout(request: Request):
    response = RedirectResponse("/login", status_code=302)
    # A partitioned cookie is only removed by repeating its attributes; also
    # clear any older Lax cookie from before embedding was enabled.
    _write_session_cookie(response, request, "", 0)
    if _is_https(request):
        response.headers.append("set-cookie", f"{SESSION_COOKIE}=; Max-Age=0; Path=/; Secure; HttpOnly; SameSite=Lax")
    return response


# ── Azure AD SSO ─────────────────────────────────────────
# In-memory flow cache (for demo/single-instance; use Redis in prod)
_sso_flows: dict[str, dict] = {}


@app.get("/auth/login")
async def sso_login(request: Request):
    """Redirect user to Microsoft login."""
    if not is_sso_configured():
        return RedirectResponse("/login", status_code=302)
    scheme = request.headers.get("x-forwarded-proto", request.url.scheme)
    host = request.headers.get("x-forwarded-host", request.url.netloc)
    redirect_uri = f"{scheme}://{host}/auth/callback"
    flow = get_auth_url(redirect_uri)
    if not flow:
        return RedirectResponse("/login", status_code=302)
    # Store flow by state for callback verification
    _sso_flows[flow["state"]] = flow
    return RedirectResponse(flow["auth_uri"], status_code=302)


@app.get("/auth/callback")
async def sso_callback(request: Request):
    """Handle Microsoft redirect after user authenticates."""
    from app.models.user_model import UserRole, ROLE_PERMISSIONS

    state = request.query_params.get("state", "")
    flow = _sso_flows.pop(state, None)
    if not flow:
        return RedirectResponse("/login", status_code=302)

    # Exchange code for user info (msal network call — off the event loop)
    user_info = await run_in_threadpool(complete_auth, flow, dict(request.query_params))
    if not user_info:
        return templates.TemplateResponse(
            request=request, name="login.html",
            context={"error": "SSO authentication failed. Please try again or use email/password.", "email": ""}
        )

    email = user_info["email"]
    name = user_info["name"]

    # Look up user in our USERS table
    users = await run_in_threadpool(_user_service.list_users)
    matched = next((u for u in users if u.email.lower() == email.lower()), None)

    if matched and not matched.is_active:
        return templates.TemplateResponse(
            request=request, name="login.html",
            context={"error": "Your account is deactivated. Contact an administrator.", "email": ""}
        )

    if matched:
        role = UserRole(matched.role) if isinstance(matched.role, str) else matched.role
        permissions = ROLE_PERMISSIONS.get(role, [])
        session_data = {
            "email": matched.email,
            "display_name": matched.display_name,
            "role": role.value,
            "permissions": permissions,
        }
    else:
        # User not in DB — auto-provision as viewer. SSO users sign in through
        # Microsoft, so give them a random unguessable password: a fixed one
        # would let anyone sign in as them via the email/password form.
        from app.models.user_model import UserCreate
        new_user = UserCreate(email=email, display_name=name, role=UserRole.VIEWER)
        await run_in_threadpool(_user_service.create_user, new_user, password=secrets.token_urlsafe(32))
        permissions = ROLE_PERMISSIONS.get(UserRole.VIEWER, [])
        session_data = {
            "email": email,
            "display_name": name,
            "role": "viewer",
            "permissions": permissions,
        }

    response = RedirectResponse("/dashboard", status_code=302)
    _set_session_cookie(response, request, session_data)
    return response


# ── Root redirect ────────────────────────────────────────
@app.get("/", response_class=HTMLResponse)
async def root(request: Request):
    if _is_logged_in(request):
        return RedirectResponse("/dashboard", status_code=302)
    return RedirectResponse("/login", status_code=302)


# ── Cart pages ───────────────────────────────────────────
CART_PAGES = {
    "/dashboard":       {"title": "Dashboard",         "step": 0, "subtitle": "Migration Command Center — real-time overview of your pipeline", "template": "carts/dashboard.html"},
    "/settings":        {"title": "Settings",          "step": 1, "subtitle": "Configure your Snowflake environment — cloud, warehouses, roles, schemas", "template": "carts/settings.html"},
    "/assessment":      {"title": "Assessment",         "step": 2, "subtitle": "Analyze source objects for migration readiness, discover PK & PI columns", "template": "carts/assessment.html"},
    "/job-configuration": {"title": "Job Configuration", "step": 3, "subtitle": "Define per-table migration jobs — source tables, load types, layer mapping", "template": "carts/job_configuration.html"},
    "/scheduler":        {"title": "Job Scheduler",     "step": 4, "subtitle": "Schedule migration jobs, track run history, and manage automated execution", "template": "carts/scheduler.html"},
    "/conversion":      {"title": "Conversion",         "step": 5, "subtitle": "Convert DDL, data types, and stored procedures to Snowflake syntax", "template": "carts/conversion.html"},
    "/data-movement":   {"title": "Data Movement",       "step": 6, "subtitle": "Move data from Snowflake into Microsoft Fabric — Bronze/Silver medallion, full & incremental loads", "template": "carts/data_movement.html"},
    "/data-migration":  {"title": "Data Migration",     "step": 7, "subtitle": "Execute metadata-driven data migration from Source to Snowflake with per-job progress", "template": "carts/data_migration.html"},
    "/validation":      {"title": "Validation",         "step": 8, "subtitle": "Verify data integrity, row counts, and quality rules post-migration", "template": "carts/validation.html"},
    "/monitoring":      {"title": "Monitoring",         "step": 9, "subtitle": "Real-time dashboards, logs, and alerting for migration jobs", "template": "carts/monitoring.html"},
    "/cost-governance": {"title": "FinOps",             "step": 10, "subtitle": "Cost visibility, capacity, RBAC and optimization insights", "template": "carts/cost_governance.html"},
    "/reports":         {"title": "Reports",            "step": 11, "subtitle": "Interactive migration dashboards, date-filtered reports, Excel & PDF downloads", "template": "carts/reports.html"},
    "/data-modeling":   {"title": "Data Modeling",       "step": 12, "subtitle": "Design Gold-layer tables, define relationships, ER diagrams & deploy to Snowflake", "template": "carts/data_modeling.html"},
    "/users":           {"title": "User Management",    "step": 0, "subtitle": "Manage platform users, assign roles, and control access", "template": "carts/users.html"},
}


def _nav_step(path: str, path_ctx: dict | None = None) -> int:
    """Step number of a page among the pages the active path shows, so
    hiding a page (e.g. Data Movement on Fabric paths) leaves no gap."""
    visible = (path_ctx or {}).get("visible_pages") or []
    n = 0
    for p, info in CART_PAGES.items():
        if not info["step"] or (visible and p not in visible):
            continue
        n += 1
        if p == path:
            return n
    return CART_PAGES.get(path, {}).get("step", 0)


templates.env.globals["nav_step"] = _nav_step


@app.get("/help", response_class=HTMLResponse)
async def help_page(request: Request):
    if not _is_logged_in(request):
        return RedirectResponse("/login", status_code=302)
    session = _get_session(request)
    return templates.TemplateResponse(request=request, name="help.html", context={
        "page_title": "Help & Documentation",
        "active_path": "/help",
        "user_session": session,
        "path_ctx": _active_path_context(),
    })


@app.get("/{cart_path:path}", response_class=HTMLResponse)
async def cart_page(request: Request, cart_path: str):
    path = "/" + cart_path
    if path not in CART_PAGES:
        return RedirectResponse("/dashboard", status_code=302)
    if not _is_logged_in(request):
        return RedirectResponse("/login", status_code=302)

    session = _get_session(request)
    # Permission check (derived from the role in _get_session)
    if not _access.can_view_page(session, path):
        return RedirectResponse("/dashboard", status_code=302)

    # Migration-path visibility gating: hide pages not relevant to the
    # active path (e.g. cost-governance / data-modeling on snowflake→fabric).
    path_ctx = _active_path_context()
    visible = path_ctx.get("visible_pages", [])
    if path not in _ALWAYS_ALLOWED_PAGES and visible and path not in visible:
        return RedirectResponse("/dashboard", status_code=302)

    info = CART_PAGES[path]
    tpl = info.get("template", "carts/generic.html")
    return templates.TemplateResponse(request=request, name=tpl, context={
        "page_title": info["title"],
        "step": _nav_step(path, path_ctx),
        "subtitle": info["subtitle"],
        "active_path": path,
        "user_session": session,
        "path_ctx": path_ctx,
    })
