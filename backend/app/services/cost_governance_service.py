"""Cost & Governance Service – Snowflake credit tracking, RBAC, optimization."""

from __future__ import annotations

import logging
from datetime import datetime, timezone, timedelta

from app.models.cost_governance_model import (
    GovernanceReport,
    CreditUsageSummary,
    WarehouseUsage,
    RBACPolicy,
    CostOptimizationInsight,
)
from app.services.client_service import ClientService
from app.engine.snowflake_connector import get_snowflake_connection

logger = logging.getLogger(__name__)
_client_svc = ClientService()

# Snowflake credit cost approximations
CREDIT_COST_USD = 3.00  # Standard edition ~$2-4/credit


class CostGovernanceService:
    # ═══════════════ Credit Usage ═══════════════
    def get_credit_usage(self, client_id: str, days: int = 30) -> dict:
        """Query Snowflake ACCOUNT_USAGE views for credit, storage, and warehouse usage."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            return self._empty_credits(client_id, days)

        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            result = {
                "client_id": client_id,
                "period_days": days,
                "period_start": (datetime.now(timezone.utc) - timedelta(days=days)).isoformat(),
                "period_end": datetime.now(timezone.utc).isoformat(),
                "total_credits": 0.0,
                "estimated_cost_usd": 0.0,
                "warehouse_credits": 0.0,
                "cloud_services_credits": 0.0,
                "storage_gb": 0.0,
                "storage_cost_usd": 0.0,
                "warehouses": [],
                "daily_usage": [],
                "top_queries": [],
            }

            # 1. Warehouse metering (credits per warehouse)
            try:
                cur.execute(f"""
                    SELECT WAREHOUSE_NAME,
                           SUM(CREDITS_USED) AS TOTAL_CREDITS,
                           SUM(CREDITS_USED_COMPUTE) AS COMPUTE_CREDITS,
                           SUM(CREDITS_USED_CLOUD_SERVICES) AS CLOUD_CREDITS
                    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
                    WHERE START_TIME >= DATEADD(DAY, -{days}, CURRENT_TIMESTAMP())
                    GROUP BY WAREHOUSE_NAME
                    ORDER BY TOTAL_CREDITS DESC
                """)
                total_wh = 0.0
                total_cloud = 0.0
                for row in cur:
                    credits = float(row[1] or 0)
                    compute = float(row[2] or 0)
                    cloud = float(row[3] or 0)
                    total_wh += credits
                    total_cloud += cloud
                    result["warehouses"].append({
                        "name": row[0],
                        "credits": credits,
                        "compute_credits": compute,
                        "cloud_credits": cloud,
                        "cost_usd": round(credits * CREDIT_COST_USD, 2),
                    })
                result["warehouse_credits"] = round(total_wh, 4)
                result["cloud_services_credits"] = round(total_cloud, 4)
                result["total_credits"] = round(total_wh, 4)
                result["estimated_cost_usd"] = round(total_wh * CREDIT_COST_USD, 2)
            except Exception as e:
                logger.warning("Warehouse metering query failed: %s", e)

            # 2. Warehouse info (size, auto-suspend, state)
            try:
                cur.execute("SHOW WAREHOUSES")
                wh_meta = {}
                cols = [desc[0] for desc in cur.description] if cur.description else []
                for row in cur:
                    row_dict = dict(zip(cols, row))
                    name = row_dict.get("name", "")
                    wh_meta[name] = {
                        "size": row_dict.get("size", ""),
                        "state": row_dict.get("state", ""),
                        "auto_suspend": row_dict.get("auto_suspend", ""),
                        "auto_resume": row_dict.get("auto_resume", ""),
                        "min_cluster_count": row_dict.get("min_cluster_count", 1),
                        "max_cluster_count": row_dict.get("max_cluster_count", 1),
                        "type": row_dict.get("type", "STANDARD"),
                    }
                # Merge metadata into warehouse list
                for wh in result["warehouses"]:
                    meta = wh_meta.get(wh["name"], {})
                    wh.update(meta)
                # Add warehouses with 0 credits (existed but unused)
                existing_names = {w["name"] for w in result["warehouses"]}
                for name, meta in wh_meta.items():
                    if name not in existing_names:
                        result["warehouses"].append({
                            "name": name, "credits": 0.0,
                            "compute_credits": 0.0, "cloud_credits": 0.0,
                            "cost_usd": 0.0, **meta
                        })
            except Exception as e:
                logger.warning("SHOW WAREHOUSES failed: %s", e)

            # 3. Storage usage
            try:
                cur.execute("""
                    SELECT AVERAGE_STAGE_BYTES + AVERAGE_STORAGE_BYTES + AVERAGE_FAILSAFE_BYTES AS TOTAL_BYTES
                    FROM SNOWFLAKE.ACCOUNT_USAGE.STORAGE_USAGE
                    ORDER BY USAGE_DATE DESC LIMIT 1
                """)
                row = cur.fetchone()
                if row and row[0]:
                    gb = float(row[0]) / (1024 ** 3)
                    result["storage_gb"] = round(gb, 2)
                    # Storage cost: ~$23/TB/month = $0.023/GB/month
                    result["storage_cost_usd"] = round(gb * 0.023, 2)
            except Exception as e:
                logger.warning("Storage usage query failed: %s", e)

            # 4. Daily credit usage trend (last N days)
            try:
                cur.execute(f"""
                    SELECT TO_CHAR(START_TIME, 'YYYY-MM-DD') AS DAY,
                           SUM(CREDITS_USED) AS CREDITS
                    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
                    WHERE START_TIME >= DATEADD(DAY, -{days}, CURRENT_TIMESTAMP())
                    GROUP BY DAY ORDER BY DAY
                """)
                for row in cur:
                    result["daily_usage"].append({
                        "date": row[0],
                        "credits": round(float(row[1] or 0), 4),
                    })
            except Exception as e:
                logger.warning("Daily usage query failed: %s", e)

            # 5. Top expensive queries
            try:
                cur.execute(f"""
                    SELECT QUERY_ID, QUERY_TEXT, WAREHOUSE_NAME,
                           EXECUTION_TIME/1000 AS EXEC_SECS,
                           CREDITS_USED_CLOUD_SERVICES AS CREDITS,
                           USER_NAME, START_TIME
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(DAY, -{days}, CURRENT_TIMESTAMP())
                      AND EXECUTION_TIME > 0
                    ORDER BY EXECUTION_TIME DESC
                    LIMIT 10
                """)
                for row in cur:
                    result["top_queries"].append({
                        "query_id": row[0],
                        "query_text": (row[1] or "")[:200],
                        "warehouse": row[2],
                        "exec_secs": round(float(row[3] or 0), 1),
                        "credits": round(float(row[4] or 0), 6),
                        "user": row[5],
                        "start_time": str(row[6]) if row[6] else "",
                    })
            except Exception as e:
                logger.warning("Top queries failed: %s", e)

            cur.close()
            conn.close()
            return result

        except Exception as exc:
            logger.exception("Credit usage query failed: %s", exc)
            return self._empty_credits(client_id, days)

    def _empty_credits(self, client_id: str, days: int = 30):
        return {
            "client_id": client_id, "period_days": days,
            "total_credits": 0.0, "estimated_cost_usd": 0.0,
            "warehouse_credits": 0.0, "cloud_services_credits": 0.0,
            "storage_gb": 0.0, "storage_cost_usd": 0.0,
            "warehouses": [], "daily_usage": [], "top_queries": [],
        }

    # ═══════════════ RBAC ═══════════════
    def get_roles(self, client_id: str) -> list[dict]:
        """Query Snowflake roles and their grants."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            return []

        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            roles = []

            cur.execute("SHOW ROLES")
            cols = [desc[0] for desc in cur.description] if cur.description else []
            for row in cur:
                rd = dict(zip(cols, row))
                roles.append({
                    "name": rd.get("name", ""),
                    "owner": rd.get("owner", ""),
                    "comment": rd.get("comment", ""),
                    "assigned_to_users": int(rd.get("assigned_to_users", 0)),
                    "granted_roles": int(rd.get("granted_roles", 0)),
                    "granted_to_roles": int(rd.get("granted_to_roles", 0)),
                    "is_default": rd.get("is_default", ""),
                    "is_current": rd.get("is_current", ""),
                    "created_on": str(rd.get("created_on", "")),
                })

            cur.close()
            conn.close()
            return roles
        except Exception as exc:
            logger.warning("RBAC roles query failed: %s", exc)
            return []

    def get_role_grants(self, client_id: str, role_name: str) -> list[dict]:
        """Get grants for a specific role."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            return []

        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()
            grants = []

            cur.execute(f"SHOW GRANTS TO ROLE {role_name}")
            cols = [desc[0] for desc in cur.description] if cur.description else []
            for row in cur:
                rd = dict(zip(cols, row))
                grants.append({
                    "privilege": rd.get("privilege", ""),
                    "granted_on": rd.get("granted_on", ""),
                    "name": rd.get("name", ""),
                    "granted_by": rd.get("granted_by", ""),
                    "grant_option": rd.get("grant_option", ""),
                    "created_on": str(rd.get("created_on", "")),
                })

            cur.close()
            conn.close()
            return grants
        except Exception as exc:
            logger.warning("Role grants query failed for %s: %s", role_name, exc)
            return []

    def create_role(self, client_id: str, role_name: str, comment: str = "") -> dict:
        """Create a new Snowflake role."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            raise ValueError("Snowflake not configured")

        conn = get_snowflake_connection(client.snowflake_env)
        cur = conn.cursor()
        try:
            sql = f"CREATE ROLE IF NOT EXISTS {role_name}"
            if comment:
                sql += f" COMMENT = '{comment}'"
            cur.execute(sql)
            cur.close()
            conn.close()
            return {"status": "created", "role": role_name}
        except Exception as exc:
            cur.close()
            conn.close()
            raise ValueError(f"Failed to create role: {exc}")

    # ═══════════════ Optimization ═══════════════
    def get_optimization_insights(self, client_id: str) -> list[dict]:
        """Analyze usage and generate optimization recommendations."""
        client = _client_svc.get_client(client_id)
        if not client or not client.snowflake_env or not client.snowflake_env.account:
            return []

        insights = []
        try:
            conn = get_snowflake_connection(client.snowflake_env)
            cur = conn.cursor()

            # 1. Check for warehouses without auto-suspend
            try:
                cur.execute("SHOW WAREHOUSES")
                cols = [desc[0] for desc in cur.description] if cur.description else []
                for row in cur:
                    rd = dict(zip(cols, row))
                    name = rd.get("name", "")
                    auto_suspend = rd.get("auto_suspend", 0)
                    state = rd.get("state", "")
                    size = rd.get("size", "")

                    if auto_suspend and int(auto_suspend) > 600:
                        insights.append({
                            "category": "auto_suspend",
                            "severity": "warning",
                            "title": f"High auto-suspend timeout on {name}",
                            "description": f"Warehouse {name} has auto-suspend set to {auto_suspend}s ({int(int(auto_suspend)/60)}min). Consider reducing to 60-300s to save idle credits.",
                            "recommendation": f"ALTER WAREHOUSE {name} SET AUTO_SUSPEND = 60;",
                            "estimated_savings": round(float(auto_suspend) / 3600 * CREDIT_COST_USD * 0.3, 2),
                        })
                    if state == "STARTED" and auto_suspend == 0:
                        insights.append({
                            "category": "auto_suspend",
                            "severity": "high",
                            "title": f"No auto-suspend on {name}",
                            "description": f"Warehouse {name} is running without auto-suspend. It will burn credits continuously.",
                            "recommendation": f"ALTER WAREHOUSE {name} SET AUTO_SUSPEND = 60;",
                            "estimated_savings": round(24 * CREDIT_COST_USD * 0.5, 2),
                        })
            except Exception as e:
                logger.warning("Warehouse optimization check failed: %s", e)

            # 2. Check for underutilized warehouses (low query count)
            try:
                cur.execute("""
                    SELECT WAREHOUSE_NAME, COUNT(*) AS QRY_COUNT,
                           AVG(EXECUTION_TIME)/1000 AS AVG_EXEC_SEC,
                           SUM(CREDITS_USED_CLOUD_SERVICES) AS CREDITS
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
                    GROUP BY WAREHOUSE_NAME
                    HAVING QRY_COUNT < 10
                """)
                for row in cur:
                    insights.append({
                        "category": "warehouse_sizing",
                        "severity": "info",
                        "title": f"Low usage on warehouse {row[0]}",
                        "description": f"Only {row[1]} queries in the last 7 days (avg {round(float(row[2] or 0), 1)}s). Consider suspending or consolidating.",
                        "recommendation": f"Review if {row[0]} can be consolidated with another warehouse.",
                        "estimated_savings": 0,
                    })
            except Exception as e:
                logger.warning("Underutilized WH check failed: %s", e)

            # 3. Long-running queries
            try:
                cur.execute("""
                    SELECT COUNT(*) AS SLOW_COUNT
                    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
                    WHERE START_TIME >= DATEADD(DAY, -7, CURRENT_TIMESTAMP())
                      AND EXECUTION_TIME > 300000
                """)
                row = cur.fetchone()
                if row and int(row[0] or 0) > 0:
                    insights.append({
                        "category": "query_optimization",
                        "severity": "warning",
                        "title": f"{row[0]} slow queries (>5min) in last 7 days",
                        "description": "Long-running queries may benefit from larger warehouse or query optimization.",
                        "recommendation": "Review query plans with EXPLAIN and consider clustering keys.",
                        "estimated_savings": 0,
                    })
            except Exception as e:
                logger.warning("Slow query check failed: %s", e)

            # 4. Storage growth check
            try:
                cur.execute("""
                    SELECT STORAGE_BYTES, STAGE_BYTES, FAILSAFE_BYTES
                    FROM SNOWFLAKE.ACCOUNT_USAGE.STORAGE_USAGE
                    ORDER BY USAGE_DATE DESC LIMIT 1
                """)
                row = cur.fetchone()
                if row:
                    failsafe_gb = float(row[2] or 0) / (1024**3)
                    if failsafe_gb > 10:
                        insights.append({
                            "category": "storage",
                            "severity": "info",
                            "title": f"Failsafe storage: {round(failsafe_gb, 1)} GB",
                            "description": "Failsafe storage is accumulating. This is expected for Time Travel but review retention policies.",
                            "recommendation": "ALTER TABLE ... SET DATA_RETENTION_TIME_IN_DAYS = 1 for non-critical tables.",
                            "estimated_savings": round(failsafe_gb * 0.023, 2),
                        })
            except Exception as e:
                logger.warning("Storage check failed: %s", e)

            cur.close()
            conn.close()

            if not insights:
                insights.append({
                    "category": "general",
                    "severity": "info",
                    "title": "No optimization issues detected",
                    "description": "Your Snowflake environment looks well-configured. Keep monitoring usage patterns.",
                    "recommendation": "Continue regular reviews.",
                    "estimated_savings": 0,
                })

        except Exception as exc:
            logger.warning("Optimization analysis failed: %s", exc)
            insights.append({
                "category": "error",
                "severity": "info",
                "title": "Unable to analyze",
                "description": f"Could not connect to Snowflake ACCOUNT_USAGE views. Ensure the role has IMPORTED PRIVILEGES on SNOWFLAKE database. Error: {str(exc)[:100]}",
                "recommendation": "GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE TO ROLE ACCOUNTADMIN;",
                "estimated_savings": 0,
            })

        return insights

    # ═══════════════ Full Report ═══════════════
    def get_report(self, client_id: str) -> dict:
        credits = self.get_credit_usage(client_id)
        roles = self.get_roles(client_id)
        insights = self.get_optimization_insights(client_id)
        return {
            "client_id": client_id,
            "credit_usage": credits,
            "roles": roles,
            "optimization_insights": insights,
        }
