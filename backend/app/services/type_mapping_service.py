"""Type-mapping service.

Loads the type-mapping file declared by a migration path and maps source
column types to destination types, preserving precision/scale/length
where meaningful. Used by the Conversion cart.

For snowflake_to_fabric this maps Snowflake types → Fabric Lakehouse
(Delta/Spark SQL) types using config/snowflake_to_fabric_type_mappings.yaml.
"""

from __future__ import annotations

import logging
import re
from functools import lru_cache
from typing import Optional

import yaml

from app.config.migration_config import config_dir, get_path

logger = logging.getLogger(__name__)


@lru_cache(maxsize=8)
def _load_mapping_file(filename: str) -> dict:
    fp = config_dir() / filename
    try:
        return yaml.safe_load(fp.read_text(encoding="utf-8")) or {}
    except FileNotFoundError:
        logger.warning("Type-mapping file not found: %s", fp)
        return {}
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to load type-mapping file %s: %s", fp, exc)
        return {}


# Fallback translation from Fabric Lakehouse (Delta) types to Fabric
# Warehouse (T-SQL) types, used when a source type has no explicit
# warehouse_override in the mapping file.
_DELTA_TO_TSQL = {
    "STRING": "VARCHAR(8000)",
    "INT": "INT",
    "BIGINT": "BIGINT",
    "SMALLINT": "SMALLINT",
    "DOUBLE": "FLOAT",
    "FLOAT": "REAL",
    "BOOLEAN": "BIT",
    "DATE": "DATE",
    "TIMESTAMP": "DATETIME2(6)",
    "BINARY": "VARBINARY(8000)",
}


class TypeMappingService:
    def get_mappings_for_path(self, path_key: str) -> dict:
        path = get_path(path_key)
        if not path.type_mapping_file:
            return {}
        return _load_mapping_file(path.type_mapping_file)

    def mapping_table(self, path_key: str) -> list[dict]:
        """Return the raw source→target mapping table for display."""
        data = self.get_mappings_for_path(path_key)
        mappings = data.get("mappings", {})
        notes = data.get("notes", [])
        rows = [{"source_type": k, "target_type": v} for k, v in mappings.items()]
        return {"rows": rows, "notes": notes}  # type: ignore[return-value]

    def map_type(
        self,
        path_key: str,
        source_type: str,
        *,
        precision: Optional[int] = None,
        scale: Optional[int] = None,
        length: Optional[int] = None,
        warehouse: bool = False,
    ) -> str:
        """Map a single source type to the destination type.

        Precision/scale is applied to DECIMAL targets. When ``warehouse`` is
        True the Fabric **Warehouse** (T-SQL) type is returned, preferring an
        explicit ``warehouse_overrides`` entry and otherwise translating the
        Lakehouse (Delta) type to its T-SQL equivalent.
        """
        data = self.get_mappings_for_path(path_key)
        mappings = {k.lower(): v for k, v in data.get("mappings", {}).items()}

        norm = (source_type or "").strip().lower()
        # Strip any inline precision from the source e.g. "NUMBER(10,2)"
        base = re.split(r"[(\s]", norm, 1)[0]

        if warehouse:
            overrides = {k.lower(): v for k, v in (data.get("warehouse_overrides") or {}).items()}
            if base in overrides or norm in overrides:
                target = overrides.get(base) or overrides.get(norm)
            else:
                delta = mappings.get(base) or mappings.get(norm) or "STRING"
                delta_base = re.split(r"[(\s]", delta, 1)[0].upper()
                target = _DELTA_TO_TSQL.get(delta_base, "VARCHAR(8000)")
        else:
            target = mappings.get(base) or mappings.get(norm) or "STRING"

        # Apply precision/scale to DECIMAL/NUMERIC targets
        if target.upper().startswith(("DECIMAL", "NUMERIC")) and precision is not None:
            sc = scale if scale is not None else 0
            kind = target.split("(")[0]
            target = f"{kind}({precision},{sc})"
        return target

    def map_columns(self, path_key: str, columns: list[dict], warehouse: bool = False) -> list[dict]:
        """Map a list of Snowflake column dicts (as produced by the
        snowflake_source_connector) to destination types."""
        out = []
        for col in columns:
            target = self.map_type(
                path_key,
                col.get("data_type", ""),
                precision=col.get("precision"),
                scale=col.get("scale"),
                length=col.get("max_length"),
                warehouse=warehouse,
            )
            out.append({
                "column_name": col.get("column_name"),
                "source_type": col.get("data_type"),
                "target_type": target,
                "nullable": col.get("nullable", True),
            })
        return out
