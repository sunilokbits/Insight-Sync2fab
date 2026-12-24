# SQL → Snowflake Migration Studio

Enterprise-grade, interactive, UI-based migration platform supporting multi-client,
multi-source database migration using configuration only.

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│         Server-Rendered UI (Jinja2 Templates)            │
│  (Snowflake-style UX with Left Nav + Cart Modules)      │
└──────────────────────┬──────────────────────────────────┘
                       │ FastAPI routes
┌──────────────────────▼──────────────────────────────────┐
│                 Python + FastAPI Backend                 │
│  ┌─────────┐ ┌──────────┐ ┌───────────┐ ┌───────────┐  │
│  │ Settings│ │  Source   │ │Assessment │ │Conversion │  │
│  │  API    │ │  API     │ │  API      │ │  API      │  │
│  └─────────┘ └──────────┘ └───────────┘ └───────────┘  │
│  ┌─────────┐ ┌──────────┐ ┌───────────┐ ┌───────────┐  │
│  │Migration│ │Validation│ │Monitoring │ │  Cost &   │  │
│  │  API    │ │  API     │ │  API      │ │Governance │  │
│  └─────────┘ └──────────┘ └───────────┘ └───────────┘  │
└──────────────────────┬──────────────────────────────────┘
                       │
┌──────────────────────▼──────────────────────────────────┐
│            Execution Engine (Snowpark / Spark)           │
└──────────────────────┬──────────────────────────────────┘
                       │
┌──────────────────────▼──────────────────────────────────┐
│        Snowflake  /  Source Databases                    │
└─────────────────────────────────────────────────────────┘
```

## Quick Start

### Backend (Windows)

One-time setup: create a virtual environment and install dependencies.
```powershell
cd backend
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Start the app with the start script (uses `.venv312` if present, otherwise `.venv`):
```powershell
.\backend\_start_backend.ps1              # http://127.0.0.1:8013
.\backend\_start_backend.ps1 -Port 8020   # pick another port if 8013 is taken
```

The server runs in the background. Its output is written to
`backend\uvicorn_local.log` and `backend\uvicorn_local.err.log`.

Stop it with the stop script (pass the same `-Port` you started it with):
```powershell
.\backend\_stop_backend.ps1
.\backend\_stop_backend.ps1 -Port 8020
```

The app is served entirely by FastAPI + Jinja2 templates — no separate frontend build step is required.

### Admin sign-in

There is no built-in login. Set these in `backend/.env` (local) or as App Service
app settings (Azure):

| Setting | Value |
|---|---|
| `ADMIN_EMAIL` | the admin's sign-in email |
| `ADMIN_DISPLAY_NAME` | optional display name |
| `ADMIN_PASSWORD_HASH` | a PBKDF2 hash — generate it without echoing the password: |

```powershell
cd backend
.\.venv\Scripts\python.exe -c "import getpass; from app.services.user_service import hash_admin_password; print(hash_admin_password(getpass.getpass()))"
```

`APP_SECRET_KEY` must be at least 32 random characters, or sessions reset on every restart.

### Docker / Azure App Service

The root `Dockerfile` builds the app (port 8000). On App Service set
`WEBSITES_PORT=8000`, `WEBSITES_ENABLE_APP_SERVICE_STORAGE=true` and
`MIGRATION_STORE_DIR=/home/migrations` so client configs persist across restarts.
Secrets are read from Azure Key Vault (`KEYVAULT_URL`) using the app's managed identity.

### What each environment needs

No client secrets are stored in GitHub or in App Service settings.

| Where | Setting / secret | Source |
|---|---|---|
| GitHub Actions → Azure | `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` | IDs in `.github/workflows/cicd.yml`; sign-in is OIDC (federated credential), so **no `AZURE_CLIENT_SECRET`** |
| App Service settings | `APP_SECRET_KEY`, `ADMIN_EMAIL`, `ADMIN_DISPLAY_NAME`, `ADMIN_PASSWORD_HASH`, `WEBSITES_PORT`, `WEBSITES_ENABLE_APP_SERVICE_STORAGE`, `MIGRATION_STORE_DIR` | set on the web app (`deploy/set_azure_admin.ps1` for the admin login) |
| Key Vault (read by the web app's managed identity) | `source-Azuresql-password`, `source-Sqlserver-password`, `source-Azuresynapse-password`, `source-Snowflake-password`, `destination-Microsoftfabric-password`, `destination-Snowflake-password` | Key Vault named in the client config (Settings page) |
| Client config (`/home/migrations/*.json`) | connection details, Fabric workspace and service-principal client ID | Settings page |

**On hold – in-app "Sign in with Microsoft":** needs an app registration. When it's ready, set
`AZURE_AD_CLIENT_ID`, `AZURE_AD_TENANT_ID` and `AZURE_AD_CLIENT_SECRET` (store the secret as a Key Vault
reference) on the web app; the button appears on the login page only once these are set.

## Project Structure
```
SqltoSnowflakeMigStudio/
├── backend/                  # Python FastAPI backend
│   ├── app/
│   │   ├── api/              # Route handlers per cart
│   │   ├── models/           # Pydantic models & metadata
│   │   ├── services/         # Business logic per module
│   │   ├── engine/           # Snowpark/Spark execution
│   │   ├── config/           # Configuration management
│   │   ├── templates/        # Jinja2 pages (layout, cart modules)
│   │   └── main.py           # FastAPI application entry
│   ├── migrations/           # Client migration configs
│   ├── requirements.txt
│   └── .env.example
└── config/                   # Global config templates
```
