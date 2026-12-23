"""Chatbot Service – rule-based "Migration & Database Assistant".

Provides contextual, canned guidance for the Migration Studio application:
migration workflow steps, source/destination database guidance (Azure SQL,
SQL Server, Snowflake, Synapse, Fabric Lakehouse, Fabric Warehouse),
troubleshooting, validation, schema/type mapping, SQL examples, and
incremental-load (watermark) guidance.

Security: this service NEVER echoes or fabricates secrets, passwords,
connection strings, or tokens. Any question that appears to request such
values is redirected to an explanation of how the application secures
credentials (Azure Key Vault / the Settings cart).
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from app.services.data_agent_service import DataAgentService
from app.services.fabric_data_agent_client import FabricDataAgentClient

_data_agent = DataAgentService()
_fabric_data_agent = FabricDataAgentClient()


@dataclass(frozen=True)
class _Rule:
    keywords: tuple[str, ...]
    response: str


WELCOME_MESSAGE = (
    "Hi, I'm your Migration Assistant. I can help you plan and troubleshoot "
    "your migration — connecting sources and destinations, configuring jobs, "
    "mapping schemas, validating data, and understanding what each step of "
    "Migration Studio does. What would you like help with?"
)

SUGGESTED_PROMPT_CATEGORIES: tuple[dict, ...] = (
    {
        "label": "Getting started",
        "icon": "flag",
        "prompts": (
            "What are the steps to migrate my database?",
        ),
    },
    {
        "label": "Connections",
        "icon": "cable",
        "prompts": (
            "How do I connect to Snowflake?",
            "How do I connect to Azure SQL?",
            "How do I set up a connection to SQL Server?",
            "How do I configure Synapse as a source?",
        ),
    },
    {
        "label": "Fabric & modeling",
        "icon": "hub",
        "prompts": (
            "What is the difference between Fabric Lakehouse and Fabric Warehouse?",
            "How do I map data types between Snowflake and Fabric?",
        ),
    },
    {
        "label": "Scheduling & jobs",
        "icon": "schedule",
        "prompts": (
            "How do I create a job schedule?",
            "What is an incremental load / watermark column?",
            "List of jobs",
        ),
    },
    {
        "label": "Troubleshooting",
        "icon": "build",
        "prompts": (
            "Why did my migration job fail?",
            "How do I validate migrated data?",
            "How do I optimize large table migration?",
        ),
    },
    {
        "label": "Security & cost",
        "icon": "shield",
        "prompts": (
            "How is my database password stored securely?",
            "How do I view cost and governance reports?",
        ),
    },
    {
        "label": "Live migration data",
        "icon": "insights",
        "prompts": (
            "How many jobs migrated in the last 10 days?",
            "How many rows were migrated today?",
            "What was the most recent migration run?",
            "Show me the list of tables in LH_Control",
        ),
    },
)

# Flattened for callers/tests that just want a plain list (kept for backward
# compatibility with `suggested_prompts()`).
SUGGESTED_PROMPTS: tuple[str, ...] = tuple(
    p for cat in SUGGESTED_PROMPT_CATEGORIES for p in cat["prompts"]
)

FALLBACK_RESPONSE = (
    "I'm focused on helping with Migration Studio — database connections, "
    "job configuration, scheduling, conversion, data movement, validation, "
    "monitoring, and cost & governance. Could you rephrase your question in "
    "that context, or pick one of the suggested prompts?"
)

_SECURITY_KEYWORDS = (
    "password", "secret", "token", "credential", "connection string",
    "api key", "private key", "access key", "client secret",
)

_SECURITY_RESPONSE = (
    "For security, I can't display or reveal passwords, tokens, secrets, or "
    "connection strings — even in this chat. Migration Studio stores all "
    "credentials encrypted, and Fabric deployments reference them through "
    "Azure Key Vault rather than storing them in plain text. You can manage "
    "your credentials safely from the **Settings** cart; the underlying "
    "secret values are never displayed once saved."
)

_RULES: tuple[_Rule, ...] = (
    _Rule(
        keywords=("steps to migrate", "migration steps", "how does migration work",
                   "migration process", "migration workflow", "getting started"),
        response=(
            "A typical migration in Migration Studio follows these steps:\n\n"
            "1. **Assessment** – scan the source database and estimate effort/risk.\n"
            "2. **Job Configuration** – choose tables/objects and per-table load type "
            "(full or incremental).\n"
            "3. **Job Scheduler** – group jobs into a schedule and choose when it runs.\n"
            "4. **Conversion** – translate source DDL/SQL to the destination dialect.\n"
            "5. **Data Movement / Data Migration** – execute the actual data transfer.\n"
            "6. **Validation** – compare row counts/checksums between source and destination.\n"
            "7. **Monitoring** – track run history and job health.\n"
            "8. **Cost & Governance** – review spend and compliance.\n"
            "9. **Reports / Data Modeling** – analyze results and model the destination schema.\n\n"
            "You can jump to any step from the left-hand navigation."
        ),
    ),
    _Rule(
        keywords=("connect to snowflake", "snowflake connection", "snowflake source",
                   "snowflake account"),
        response=(
            "To connect Snowflake as a source, go to **Settings**, choose Snowflake, "
            "and provide your account identifier, warehouse, database, schema, and "
            "authentication method (username/password or key-pair). Credentials are "
            "stored securely and never shown again after saving. Once saved, use "
            "**Assessment** to validate connectivity before configuring jobs."
        ),
    ),
    _Rule(
        keywords=("azure sql", "sql database", "azure sql database"),
        response=(
            "For Azure SQL Database, add the server name (e.g. "
            "`yourserver.database.windows.net`), database name, and authentication "
            "(SQL auth or Entra ID) in the **Settings** cart. Ensure the Azure SQL "
            "firewall allows the Migration Studio backend's IP, then use "
            "**Assessment** to test the connection."
        ),
    ),
    _Rule(
        keywords=("sql server", "on-prem", "onprem", "on premises"),
        response=(
            "For on-premises or IaaS SQL Server, provide the host/instance name, "
            "port, database, and credentials in **Settings**. If the server isn't "
            "publicly reachable, make sure a gateway/VPN or firewall rule permits "
            "the migration engine to reach it before running **Assessment**."
        ),
    ),
    _Rule(
        keywords=("synapse",),
        response=(
            "To use Azure Synapse as a source, configure the Synapse SQL pool "
            "endpoint and credentials under **Settings**. Synapse-specific type "
            "mappings are applied automatically during **Conversion** using the "
            "`synapse_to_fabric_type_mappings.yaml` rules."
        ),
    ),
    _Rule(
        keywords=("lakehouse", "warehouse", "fabric lakehouse", "fabric warehouse"),
        response=(
            "**Fabric Lakehouse** stores data as Delta/Parquet files and is best for "
            "flexible, file-based, big-data or medallion-architecture workloads with "
            "Spark support. **Fabric Warehouse** is a fully relational T-SQL data "
            "warehouse best for BI/reporting workloads needing strict schemas and "
            "SQL-based transactions. You choose the destination type when defining "
            "the migration path in **Settings**."
        ),
    ),
    _Rule(
        keywords=("job schedule", "create a schedule", "scheduler", "schedule a job",
                   "cron", "recurring"),
        response=(
            "In **Job Scheduler**, pick one or more saved jobs from the Saved Jobs "
            "panel, give the schedule a name, choose a frequency (one-time, "
            "recurring, or cron-style), and save. Only *enabled* jobs from "
            "**Job Configuration** appear in the list. You can edit a job's load "
            "type, incremental column, or primary key directly from the Job Name "
            "dropdown before saving the schedule."
        ),
    ),
    _Rule(
        keywords=("incremental", "watermark", "cdc", "delta load"),
        response=(
            "Incremental loads use a **watermark column** — typically a "
            "monotonically increasing timestamp or ID (e.g. `ModifiedDate`, "
            "`UpdatedAt`, an identity column) — to pull only new/changed rows since "
            "the last successful run. Set the load type to *Incremental* and choose "
            "the watermark column in **Job Configuration**. Make sure the column is "
            "indexed and reliably updated on every insert/update for accurate "
            "incremental runs."
        ),
    ),
    _Rule(
        keywords=("primary key",),
        response=(
            "The primary key you configure per table is used for validation "
            "(row-matching) and for merge/upsert logic during incremental loads. "
            "Set it in **Job Configuration** or via the inline edit dropdown in the "
            "Saved Jobs panel on **Job Scheduler**."
        ),
    ),
    _Rule(
        keywords=("type mapping", "data type", "map data types", "schema mapping",
                   "dtype", "convert types"),
        response=(
            "Type mapping between source and destination is driven by the YAML "
            "rule files under `config/` (e.g. `snowflake_to_fabric_type_mappings.yaml`, "
            "`synapse_to_fabric_type_mappings.yaml`, `type_mappings.yaml`). The "
            "**Conversion** cart applies these automatically and flags any type "
            "that has no direct mapping so you can review it before migrating."
        ),
    ),
    _Rule(
        keywords=("sql example", "sample sql", "write a query", "sql query example"),
        response=(
            "Here's a simple incremental extraction example:\n\n"
            "```sql\n"
            "SELECT *\n"
            "FROM dbo.Orders\n"
            "WHERE ModifiedDate > @LastWatermarkValue\n"
            "ORDER BY ModifiedDate;\n"
            "```\n\n"
            "Migration Studio generates the equivalent extraction/merge SQL for you "
            "in the **Conversion** and **Data Migration** carts based on your job "
            "configuration."
        ),
    ),
    _Rule(
        keywords=("job failed", "why did my job fail", "troubleshoot", "error",
                   "failed", "fail", "not working", "stuck", "job stuck"),
        response=(
            "For failed or stuck jobs: 1) Check **Monitoring** for the run's error "
            "message and stack trace. 2) Verify source/destination connectivity in "
            "**Settings**. 3) Confirm the table's load type, watermark column, and "
            "primary key are set correctly in **Job Configuration**. 4) Re-run the "
            "job from **Data Migration** once the issue is fixed. If the status "
            "looks stuck at `Running`, refresh — the Live Job Status widget polls "
            "automatically and will resolve once the backend run record updates."
        ),
    ),
    _Rule(
        keywords=("validate", "validation", "row count", "checksum", "data quality"),
        response=(
            "The **Validation** cart compares row counts (and optionally column "
            "checksums) between source and destination for each migrated table, "
            "flagging mismatches. Run it after each Data Migration job completes, "
            "and re-run validation any time you change a table's load type or "
            "primary key."
        ),
    ),
    _Rule(
        keywords=("optimize", "large table", "performance", "slow migration", "speed up"),
        response=(
            "To optimize large-table migrations: use **incremental loads** with a "
            "reliable watermark column instead of full loads, partition very large "
            "tables if possible, schedule large jobs during low-traffic windows via "
            "**Job Scheduler**, and monitor Spark/engine resource usage in "
            "**Monitoring** to right-size compute."
        ),
    ),
    _Rule(
        keywords=("cost", "governance", "spend", "budget"),
        response=(
            "The **Cost & Governance** cart tracks estimated and actual spend for "
            "your migration workloads and surfaces governance/compliance checks. "
            "Use it to monitor budget thresholds and review policy compliance "
            "across your migration jobs."
        ),
    ),
    _Rule(
        keywords=("add a client", "new client", "client configuration", "onboard a client"),
        response=(
            "New clients are configured from the **Users**/admin area using the "
            "`client_template.yaml` structure — set the client ID, source and "
            "destination connection details, and migration path. Contact an admin "
            "if you don't see the option to add a new client."
        ),
    ),
    _Rule(
        keywords=("permission", "role", "access level", "what can i do", "user role"),
        response=(
            "Access is role-based: admins can manage users and see every page; "
            "other roles only see the pages granted to them (shown in the left "
            "sidebar). Ask an admin to adjust your permissions from the **Users** "
            "cart if a page you need is missing."
        ),
    ),
)


class ChatbotService:
    """Rule-based FAQ assistant, augmented with two Data Agent tiers:

    1. A local :class:`DataAgentService` that answers real questions about
       migration job data (grounded in live LH_Control metadata) with zero
       external calls.
    2. An optional, opt-in :class:`FabricDataAgentClient` that forwards
       unrecognized questions to a real, published Microsoft Fabric Data
       Agent (e.g. "FabricBridge") over its MCP endpoint, for richer
       natural-language answers grounded in whatever data sources that
       agent was configured with. Only used when explicitly enabled via
       ``FABRIC_DATA_AGENT_ENABLED`` (see ``fabric_data_agent_client.py``);
       otherwise this tier is skipped and behavior is unchanged.

    Everything else falls back to canned FAQ rules. This service never
    echoes secrets."""

    async def get_reply(self, message: str, client_id: str = "default") -> str:
        text = (message or "").strip().lower()
        if not text:
            return FALLBACK_RESPONSE

        # Security guard takes precedence over everything else.
        if any(kw in text for kw in _SECURITY_KEYWORDS):
            return _SECURITY_RESPONSE

        # Tier 1 – local Data Agent: real questions about job data ("how
        # many jobs migrated in the last 10 days") get a grounded answer
        # instead of falling through to the canned FAQ rules below.
        # Data Agent reads LH_Control synchronously (deltalake/Fabric I/O) –
        # run it in a worker thread so it never blocks the event loop.
        import anyio
        import functools

        data_answer = await anyio.to_thread.run_sync(
            functools.partial(_data_agent.answer, message, client_id=client_id)
        )
        if data_answer is not None:
            return data_answer

        # Tier 2 – real Fabric Data Agent (e.g. FabricBridge), opt-in only.
        if _fabric_data_agent.is_configured(client_id=client_id):
            remote_answer = await _fabric_data_agent.ask(message, client_id=client_id)
            if remote_answer is not None:
                return remote_answer

        for rule in _RULES:
            if any(_contains(text, kw) for kw in rule.keywords):
                return rule.response

        return FALLBACK_RESPONSE

    def welcome_message(self) -> str:
        return WELCOME_MESSAGE

    def suggested_prompts(self) -> list[str]:
        return list(SUGGESTED_PROMPTS)

    def suggested_prompt_categories(self) -> list[dict]:
        """Grouped suggested prompts (label + icon + prompts), used by the
        chat widget to show a compact, categorized set of hints instead of
        one long wall of chips."""
        return [
            {"label": cat["label"], "icon": cat["icon"], "prompts": list(cat["prompts"])}
            for cat in SUGGESTED_PROMPT_CATEGORIES
        ]


def _contains(text: str, keyword: str) -> bool:
    if " " in keyword:
        return keyword in text
    return re.search(rf"\b{re.escape(keyword)}\b", text) is not None
