"""Settings Service – Snowflake environment management & auto-deploy."""

from __future__ import annotations

import logging
from typing import Optional, Tuple

from app.models.settings_model import SnowflakeEnvironmentConfig, SettingsResponse
from app.services.client_service import ClientService
from app.engine.snowflake_connector import get_snowflake_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()


class SettingsService:
    def get_settings(self, client_id: str) -> Optional[SnowflakeEnvironmentConfig]:
        client = _client_svc.get_client(client_id)
        return client.snowflake_env if client else None

    def save_settings(
        self, client_id: str, config: SnowflakeEnvironmentConfig
    ) -> SnowflakeEnvironmentConfig:
        client = _client_svc.get_client(client_id)
        if not client:
            # Auto-create client on first save (single-tenant convenience)
            from app.models.client_config import ClientConfig
            client = ClientConfig(
                client_id=client_id,
                client_name=client_id,
                description="Auto-created from Settings page",
            )
            _client_svc.create_client(client)
        client.snowflake_env = config
        _client_svc.update_client(client_id, client)
        return config

    def validate_connection(self, client_id: str) -> Tuple[bool, str]:
        settings = self.get_settings(client_id)
        if not settings:
            return False, "No settings configured"
        try:
            conn = get_snowflake_connection(settings)
            cur = conn.cursor()
            cur.execute("SELECT CURRENT_VERSION()")
            version = cur.fetchone()[0]
            cur.close()
            conn.close()
            return True, f"Connected – Snowflake {version}"
        except Exception as exc:
            logger.exception("Snowflake connection failed")
            return False, str(exc)

    def deploy_infrastructure(
        self, client_id: str
    ) -> Optional[SettingsResponse]:
        settings = self.get_settings(client_id)
        if not settings:
            return None

        deployed: dict = {
            "warehouses": [], "roles": [], "databases": [],
            "schemas": [], "stages": [], "metadata_table": False,
        }

        try:
            conn = get_snowflake_connection(settings)
            cur = conn.cursor()

            # Deploy databases
            for db in settings.databases:
                cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
                deployed["databases"].append(db)

            # Deploy schemas (including source schemas + layer schemas)
            for schema in settings.schemas:
                fqn = f"{schema.database_name}.{schema.schema_name}"
                ma = " WITH MANAGED ACCESS" if schema.managed_access else ""
                cur.execute(f"CREATE SCHEMA IF NOT EXISTS {fqn}{ma}")
                deployed["schemas"].append(fqn)

            # ── Metadata-driven layer schemas ──
            mc = settings.metadata_config
            if mc and mc.enabled and settings.databases:
                db = settings.databases[0]
                # Ensure all layer schemas exist
                for layer in mc.layers:
                    if layer.enabled:
                        layer_fqn = f"{db}.{layer.schema_name}"
                        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {layer_fqn}")
                        if layer_fqn not in deployed["schemas"]:
                            deployed["schemas"].append(layer_fqn)
                        cur.execute(
                            f"COMMENT IF EXISTS ON SCHEMA {layer_fqn} IS "
                            f"'{layer.description}'"
                        )

                # Create MIGRATION_METADATA control table in RAW schema
                raw_schema = mc.layers[0].schema_name if mc.layers else "RAW"
                metadata_fqn = f"{db}.{raw_schema}.MIGRATION_METADATA"
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {metadata_fqn} (
                        JOB_ID          NUMBER AUTOINCREMENT PRIMARY KEY,
                        SOURCE_SCHEMA   VARCHAR(256)  NOT NULL,
                        SOURCE_TABLE    VARCHAR(256)  NOT NULL,
                        LOAD_TYPE       VARCHAR(20)   NOT NULL DEFAULT 'full',
                        INCREMENTAL_COL VARCHAR(256),
                        PRIMARY_KEY_COL VARCHAR(256),
                        RAW_SCHEMA      VARCHAR(256)  NOT NULL DEFAULT '{raw_schema}',
                        BRONZE_SCHEMA   VARCHAR(256)  NOT NULL DEFAULT '{mc.layers[1].schema_name if len(mc.layers) > 1 else "BRONZE"}',
                        SILVER_SCHEMA   VARCHAR(256)  NOT NULL DEFAULT '{mc.layers[2].schema_name if len(mc.layers) > 2 else "SILVER"}',
                        IS_ENABLED      BOOLEAN       NOT NULL DEFAULT TRUE,
                        SCHEDULE_CRON   VARCHAR(100),
                        LAST_RUN_AT     TIMESTAMP_NTZ,
                        LAST_RUN_STATUS VARCHAR(20),
                        LAST_RUN_ROWS   NUMBER        DEFAULT 0,
                        WATERMARK_VALUE VARCHAR(256),
                        NOTES           VARCHAR(1000),
                        CREATED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                        UPDATED_AT      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
                    )
                """)
                deployed["metadata_table"] = True

                # Seed table jobs into metadata table
                if mc.table_jobs:
                    for job in mc.table_jobs:
                        cur.execute(f"""
                            MERGE INTO {metadata_fqn} tgt
                            USING (SELECT
                                '{job.source_schema}' AS src_schema,
                                '{job.source_table}' AS src_table
                            ) src
                            ON tgt.SOURCE_SCHEMA = src.src_schema
                               AND tgt.SOURCE_TABLE = src.src_table
                            WHEN MATCHED THEN UPDATE SET
                                LOAD_TYPE       = '{job.load_type.value}',
                                INCREMENTAL_COL = {_sql_str(job.incremental_column)},
                                PRIMARY_KEY_COL = {_sql_str(job.primary_key)},
                                RAW_SCHEMA      = '{job.raw_schema}',
                                BRONZE_SCHEMA   = '{job.bronze_schema}',
                                SILVER_SCHEMA   = '{job.silver_schema}',
                                IS_ENABLED      = {str(job.enabled).upper()},
                                SCHEDULE_CRON   = {_sql_str(job.schedule_cron)},
                                NOTES           = {_sql_str(job.notes)},
                                UPDATED_AT      = CURRENT_TIMESTAMP()
                            WHEN NOT MATCHED THEN INSERT (
                                SOURCE_SCHEMA, SOURCE_TABLE, LOAD_TYPE,
                                INCREMENTAL_COL, PRIMARY_KEY_COL,
                                RAW_SCHEMA, BRONZE_SCHEMA, SILVER_SCHEMA,
                                IS_ENABLED, SCHEDULE_CRON, NOTES
                            ) VALUES (
                                '{job.source_schema}', '{job.source_table}', '{job.load_type.value}',
                                {_sql_str(job.incremental_column)}, {_sql_str(job.primary_key)},
                                '{job.raw_schema}', '{job.bronze_schema}', '{job.silver_schema}',
                                {str(job.enabled).upper()}, {_sql_str(job.schedule_cron)}, {_sql_str(job.notes)}
                            )
                        """)
                    deployed["metadata_jobs_seeded"] = len(mc.table_jobs)

            # Deploy warehouses
            for wh in settings.warehouses:
                sql = (
                    f"CREATE WAREHOUSE IF NOT EXISTS {wh.name} "
                    f"WAREHOUSE_SIZE = '{wh.size.value}' "
                    f"AUTO_SUSPEND = {wh.auto_suspend_seconds} "
                    f"AUTO_RESUME = {str(wh.auto_resume).upper()} "
                    f"MIN_CLUSTER_COUNT = {wh.min_cluster_count} "
                    f"MAX_CLUSTER_COUNT = {wh.max_cluster_count} "
                    f"SCALING_POLICY = '{wh.scaling_policy}'"
                )
                cur.execute(sql)
                deployed["warehouses"].append(wh.name)

            # Deploy roles
            for role in settings.roles:
                cur.execute(f"CREATE ROLE IF NOT EXISTS {role.role_name}")
                if role.parent_role:
                    cur.execute(
                        f"GRANT ROLE {role.role_name} TO ROLE {role.parent_role}"
                    )
                deployed["roles"].append(role.role_name)

            # Deploy stages
            for stage in settings.stages:
                if stage.stage_type == "INTERNAL":
                    cur.execute(f"CREATE STAGE IF NOT EXISTS {stage.name}")
                else:
                    url_clause = f" URL = '{stage.url}'" if stage.url else ""
                    si_clause = (
                        f" STORAGE_INTEGRATION = {stage.storage_integration}"
                        if stage.storage_integration
                        else ""
                    )
                    cur.execute(
                        f"CREATE STAGE IF NOT EXISTS {stage.name}{url_clause}{si_clause}"
                    )
                deployed["stages"].append(stage.name)

            cur.close()
            conn.close()

            return SettingsResponse(
                client_id=client_id,
                status="deployed",
                deployed_objects=deployed,
                message="Infrastructure deployed successfully",
            )
        except Exception as exc:
            logger.exception("Infrastructure deployment failed")
            return SettingsResponse(
                client_id=client_id,
                status="failed",
                deployed_objects=deployed,
                message=str(exc),
            )


def _sql_str(val: str | None) -> str:
    """Return a SQL-safe string literal or NULL."""
    if not val:
        return "NULL"
    # Escape single quotes to prevent injection
    safe = val.replace("'", "''")
    return f"'{safe}'"
