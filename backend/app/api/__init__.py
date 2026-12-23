from .clients import router as clients_router
from .settings import router as settings_router
from .assessment import router as assessment_router
from .conversion import router as conversion_router
from .data_migration import router as data_migration_router
from .validation import router as validation_router
from .monitoring import router as monitoring_router
from .cost_governance import router as cost_governance_router
from .scheduler import router as scheduler_router
from .reports import router as reports_router
from .data_modeling import router as data_modeling_router
from .dashboard import router as dashboard_router
from .users import router as users_router
from .migration_path import router as migration_path_router
from .snowflake_source import router as snowflake_source_router
from .fabric import router as fabric_router
from .fabric_scheduler import router as fabric_scheduler_router
from .fabric_governance import router as fabric_governance_router
from .fabric_data_modeling import router as fabric_data_modeling_router
from .fabric_sql_conversion import router as fabric_sql_conversion_router
from .chatbot import router as chatbot_router

__all__ = [
    "clients_router",
    "settings_router",
    "assessment_router",
    "conversion_router",
    "data_migration_router",
    "validation_router",
    "monitoring_router",
    "cost_governance_router",
    "scheduler_router",
    "reports_router",
    "data_modeling_router",
    "dashboard_router",
    "users_router",
    "migration_path_router",
    "snowflake_source_router",
    "fabric_router",
    "fabric_scheduler_router",
    "fabric_governance_router",
    "fabric_data_modeling_router",
    "fabric_sql_conversion_router",
    "chatbot_router",
]
