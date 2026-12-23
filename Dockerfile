FROM python:3.11-slim

# Install ODBC driver for SQL Server connectivity
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        curl gnupg2 apt-transport-https unixodbc unixodbc-dev gcc g++ \
        libgssapi-krb5-2 libstdc++6 && \
    curl -fsSL https://packages.microsoft.com/keys/microsoft.asc | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg && \
    echo "deb [arch=amd64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" > /etc/apt/sources.list.d/mssql-release.list && \
    apt-get update && \
    ACCEPT_EULA=Y apt-get install -y msodbcsql17 msodbcsql18 && \
    apt-get purge -y --auto-remove curl gnupg2 gcc g++ && \
    rm -rf /var/lib/apt/lists/* && \
    odbcinst -q -d

WORKDIR /app

# Install Python dependencies
COPY backend/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code (backend/jars is only for local PySpark runs and is
# not needed here; Fabric Spark runs inside Fabric).
COPY backend/app ./app
COPY config ./config

# Azure App Service uses PORT env var (default 8000).
# Saved client settings and run history live under MIGRATION_STORE_DIR —
# point it at /home (persistent App Service storage) in the app settings.
ENV PORT=8000 \
    PYTHONUNBUFFERED=1 \
    MIGRATION_STORE_DIR=/home/migrations
EXPOSE 8000

# Multiple workers so a single slow/blocking request (e.g. a Fabric REST
# call or Key Vault lookup that's momentarily slow) can't starve every
# other request on the site — with only 1 worker, one stuck call hangs
# the entire app (health checks, unrelated pages, everything) until it
# times out or the app is manually restarted. Kept at 2 (matching the
# P1v3 plan's 2 vCPUs) rather than higher — over-subscribing workers
# beyond the actual core count adds OS-level scheduling contention
# without adding real throughput, since each async worker already
# multiplexes many concurrent requests on its own event loop.
CMD ["sh", "-c", "uvicorn app.main:app --host 0.0.0.0 --port ${PORT} --workers 2"]
