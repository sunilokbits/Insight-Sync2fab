"""Spark-based migration engine – uses PySpark + Snowflake Spark Connector.

Provides JDBC parallel-partitioned reads from SQL Server and high-throughput
writes to Snowflake via the Snowflake Spark Connector (net.snowflake.spark.snowflake).
Falls back gracefully if PySpark / Java is not available.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Optional, Set

logger = logging.getLogger(__name__)

# ── JAR directory (relative to backend root) ─────────────────
_BACKEND_DIR = Path(__file__).resolve().parent.parent.parent
_JARS_DIR = _BACKEND_DIR / "jars"

_SPARK_AVAILABLE: Optional[bool] = None


def is_spark_available() -> bool:
    """Check whether PySpark + Java are both available on this machine."""
    global _SPARK_AVAILABLE
    if _SPARK_AVAILABLE is not None:
        return _SPARK_AVAILABLE
    try:
        from pyspark.sql import SparkSession  # noqa: F401
        # Verify Java is actually installed (PySpark imports fine without it)
        import subprocess
        result = subprocess.run(
            ["java", "-version"],
            capture_output=True, timeout=10,
        )
        if result.returncode != 0:
            logger.warning("PySpark found but Java is not installed — Spark engine disabled")
            _SPARK_AVAILABLE = False
        else:
            _SPARK_AVAILABLE = True
    except FileNotFoundError:
        logger.warning("Java not found on PATH — Spark engine disabled")
        _SPARK_AVAILABLE = False
    except Exception:
        _SPARK_AVAILABLE = False
    return _SPARK_AVAILABLE


def _get_jar_paths() -> str:
    """Return comma-separated JAR file paths for Spark config."""
    jars = []
    if _JARS_DIR.exists():
        for f in _JARS_DIR.iterdir():
            if f.suffix == ".jar":
                jars.append(str(f))
    return ",".join(jars)


def _build_spark_session():
    """Create a local Spark session with the required JARs."""
    from pyspark.sql import SparkSession

    jar_paths = _get_jar_paths()
    builder = (
        SparkSession.builder
        .appName("MigrationStudio")
        .master("local[*]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    )
    if jar_paths:
        builder = builder.config("spark.jars", jar_paths)

    return builder.getOrCreate()


class SparkMigrationEngine:
    """Migrate a single table Source → Snowflake RAW layer via PySpark."""

    def __init__(self):
        self._spark = None

    def _get_spark(self):
        if self._spark is None:
            self._spark = _build_spark_session()
        return self._spark

    def migrate_table_to_raw(
        self,
        *,
        # Source (SQL Server)
        src_host: str,
        src_port: int,
        src_database: str,
        src_username: str,
        src_password: str,
        src_schema: str,
        src_table: str,
        # Snowflake target
        sf_account: str,
        sf_user: str,
        sf_password: str,
        sf_database: str,
        sf_warehouse: str,
        sf_role: str,
        sf_schema: str,       # RAW schema
        target_table: str,
        # Options
        pii_columns: Optional[Set[str]] = None,
        load_type: str = "full",
        incremental_column: Optional[str] = None,
        watermark_value: Optional[str] = None,
        num_partitions: int = 8,
        fetch_size: int = 100_000,
        progress_callback=None,
    ) -> int:
        """Read from SQL Server via JDBC, apply PII masking, write to Snowflake.

        Returns the number of rows migrated.
        """
        from pyspark.sql import functions as F

        spark = self._get_spark()

        # ── JDBC URL for SQL Server ──────────────────────────
        jdbc_url = (
            f"jdbc:sqlserver://{src_host}:{src_port};"
            f"databaseName={src_database};"
            f"encrypt=false;trustServerCertificate=true"
        )

        # Build dbtable or query with incremental WHERE
        if incremental_column and watermark_value:
            dbtable = (
                f"(SELECT * FROM [{src_schema}].[{src_table}] "
                f"WHERE [{incremental_column}] > '{watermark_value}') AS inc_q"
            )
        else:
            dbtable = f"[{src_schema}].[{src_table}]"

        logger.info("Spark: reading %s from %s:%d/%s", dbtable, src_host, src_port, src_database)

        # ── Read from source ─────────────────────────────────
        reader = (
            spark.read
            .format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", dbtable)
            .option("user", src_username)
            .option("password", src_password)
            .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
            .option("fetchsize", str(fetch_size))
            .option("numPartitions", str(num_partitions))
        )

        df = reader.load()
        row_count = df.count()
        logger.info("Spark: read %d rows from %s", row_count, dbtable)

        if row_count == 0:
            return 0

        if progress_callback:
            progress_callback(row_count, 0, "reading_complete")

        # ── Normalise column names to uppercase ──────────────
        for col in df.columns:
            df = df.withColumnRenamed(col, col.upper())

        # ── PII masking ──────────────────────────────────────
        if pii_columns:
            for pii_col in pii_columns:
                uc = pii_col.upper()
                if uc in [c.upper() for c in df.columns]:
                    df = df.withColumn(
                        uc,
                        F.when(F.col(uc).isNull(), F.lit(None))
                         .otherwise(F.lit("xxxxxxxxxxxx"))
                    )
            logger.info("Spark: masked %d PII columns", len(pii_columns))

        # ── Snowflake connection URL for Spark Connector ─────
        sf_host = f"{sf_account}.snowflakecomputing.com"
        sf_options = {
            "sfURL": sf_host,
            "sfAccount": sf_account,
            "sfUser": sf_user,
            "sfPassword": sf_password,
            "sfDatabase": sf_database,
            "sfSchema": sf_schema,
            "sfWarehouse": sf_warehouse,
            "sfRole": sf_role,
            "dbtable": target_table,
        }

        # ── Write to Snowflake ───────────────────────────────
        write_mode = "overwrite" if load_type == "full" else "append"
        logger.info("Spark: writing %d rows to %s.%s.%s (mode=%s)",
                     row_count, sf_database, sf_schema, target_table, write_mode)

        df.write \
          .format("net.snowflake.spark.snowflake") \
          .options(**sf_options) \
          .mode(write_mode) \
          .save()

        if progress_callback:
            progress_callback(row_count, row_count, "write_complete")

        logger.info("Spark: migration complete for %s – %d rows", target_table, row_count)
        return row_count

    def stop(self):
        """Stop the Spark session."""
        if self._spark:
            try:
                self._spark.stop()
            except Exception:
                pass
            self._spark = None
