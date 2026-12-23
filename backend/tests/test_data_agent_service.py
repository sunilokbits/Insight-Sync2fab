"""Tests for DataAgentService – grounded answers over job-run metadata."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.services.data_agent_service import DataAgentService


def _iso(days_ago: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(days=days_ago)).isoformat()


class _FakeMetadataService:
    """Stand-in for MetadataService with canned run/table data."""

    def __init__(self, runs, tables_by_run=None):
        self._runs = runs
        self._tables_by_run = tables_by_run or {}

    def get_recent_run_ids(self, client_id, limit=50):
        return self._runs[:limit]

    def get_run_tables(self, client_id, run_id):
        return self._tables_by_run.get(run_id, [])


class _FakeControlStore:
    """Stand-in for ControlStore.status()."""

    def __init__(self, status_result):
        self._status_result = status_result

    def status(self, client_id):
        return self._status_result


def test_non_data_question_returns_none():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    assert agent.answer("How do I connect to Snowflake?") is None


def test_no_jobs_migrated_in_window():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    reply = agent.answer("how many jobs migrated in the last 10 days")
    assert "No jobs have been migrated" in reply
    assert "10 days" in reply


def test_counts_successful_jobs_in_window():
    runs = [
        {"run_id": "r1", "status": "SUCCESS", "started_at": _iso(1), "total_tables": 2,
         "success_count": 2, "failed_count": 0},
        {"run_id": "r2", "status": "SUCCESS", "started_at": _iso(3), "total_tables": 1,
         "success_count": 1, "failed_count": 0},
        {"run_id": "r3", "status": "FAILED", "started_at": _iso(2), "total_tables": 1,
         "success_count": 0, "failed_count": 1},
        {"run_id": "r4", "status": "SUCCESS", "started_at": _iso(20), "total_tables": 1,
         "success_count": 1, "failed_count": 0},
    ]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("how many jobs migrated in the last 10 days")
    assert "2 jobs were migrated successfully" in reply


def test_counts_failed_jobs():
    runs = [
        {"run_id": "r1", "status": "FAILED", "started_at": _iso(1)},
        {"run_id": "r2", "status": "SUCCESS", "started_at": _iso(1)},
    ]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("how many jobs failed in the last 10 days")
    assert "1 job failed" in reply


def test_rows_migrated_sums_run_tables():
    # 0.5 days ago (not exactly 1 day) so this never races against the
    # 1-day "today" cutoff computed inside answer() a moment later.
    runs = [{"run_id": "r1", "status": "SUCCESS", "started_at": _iso(0.5)}]
    tables = {"r1": [{"rows_written": 100}, {"rows_written": 50}]}
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs, tables))
    reply = agent.answer("how many rows were migrated today")
    assert "150 rows were migrated" in reply


def test_most_recent_run_summary():
    runs = [{"run_id": "abc123", "status": "SUCCESS", "started_at": "2026-08-05T10:00:00+00:00",
             "total_tables": 3, "success_count": 3, "failed_count": 0}]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("what was the most recent migration run?")
    assert "abc123" in reply
    assert "Success" in reply
    assert "3/3 table(s) succeeded" in reply


def test_no_jobs_at_all():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    reply = agent.answer("what was the last run?")
    assert "No migration jobs have been run yet." == reply


def test_list_jobs_returns_bulleted_run_summaries():
    runs = [
        {"run_id": "RUN_20260804_180037_0ef18001", "status": "SUCCESS", "started_at": _iso(1),
         "total_tables": 2, "success_count": 2, "failed_count": 0},
        {"run_id": "RUN_20260803_090012_ab12cd34", "status": "FAILED", "started_at": _iso(2),
         "total_tables": 1, "success_count": 0, "failed_count": 1},
    ]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("list of jobs")
    assert "Here is a list of recent jobs in the system (from the LH_Control data):" in reply
    assert "RUN_20260804_180037_0ef18001" in reply
    assert "RUN_20260803_090012_ab12cd34" in reply
    assert "Success" in reply
    assert "Failed" in reply


def test_list_jobs_no_runs():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    reply = agent.answer("show me the jobs")
    assert reply == "No migration jobs have been run yet."


def test_list_tables_configured_returns_existing_only():
    status_result = {
        "configured": True,
        "tables": {
            "job_run": True,
            "job_run_table": True,
            "job_schedules": True,
            "movement_run_history": False,
            "watermarks": False,
        },
    }
    agent = DataAgentService(
        metadata_service=_FakeMetadataService([]),
        control_store=_FakeControlStore(status_result),
    )
    reply = agent.answer("show me the list of tables in lh_control")
    assert "job_run" in reply
    assert "job_run_table" in reply
    assert "job_schedules" in reply
    assert "movement_run_history" not in reply
    assert "watermarks" not in reply


def test_list_tables_not_configured_falls_back_to_known_names():
    status_result = {"configured": False, "tables": {}}
    agent = DataAgentService(
        metadata_service=_FakeMetadataService([]),
        control_store=_FakeControlStore(status_result),
    )
    reply = agent.answer("which tables exist in LH_Control?")
    assert "job_run" in reply
    assert "job_schedules" in reply
    assert "isn't reachable" in reply


# ── Dynamic fallback classifier: novel phrasing not on the fixed lists ──

def test_dynamic_fallback_count_of_failed_migrations_this_week():
    runs = [
        {"run_id": "r1", "status": "FAILED", "started_at": _iso(2)},
        {"run_id": "r2", "status": "SUCCESS", "started_at": _iso(1)},
        {"run_id": "r3", "status": "FAILED", "started_at": _iso(20)},  # outside window
    ]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("Could you tell me the count of failed migrations this week?")
    assert "1 job failed" in reply
    assert "7 days" in reply


def test_dynamic_fallback_display_run_history():
    runs = [{"run_id": "RUN_ABC", "status": "SUCCESS", "started_at": _iso(1),
             "total_tables": 1, "success_count": 1, "failed_count": 0}]
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs))
    reply = agent.answer("please display the run history")
    assert "RUN_ABC" in reply
    assert "Here is a list of recent jobs" in reply


def test_dynamic_fallback_records_written_yesterday():
    # 0.5 days ago (not exactly 1 day) so this never races against the
    # 1-day "yesterday" cutoff computed inside answer() a moment later.
    runs = [{"run_id": "r1", "status": "SUCCESS", "started_at": _iso(0.5)}]
    tables = {"r1": [{"rows_written": 42}]}
    agent = DataAgentService(metadata_service=_FakeMetadataService(runs, tables))
    reply = agent.answer("how many records were written yesterday")
    assert "42 rows were migrated" in reply


def test_dynamic_fallback_what_tables_inside_control_lakehouse():
    status_result = {"configured": True, "tables": {"job_run": True, "watermarks": False}}
    agent = DataAgentService(
        metadata_service=_FakeMetadataService([]),
        control_store=_FakeControlStore(status_result),
    )
    reply = agent.answer("what tables live inside the control lakehouse?")
    assert "job_run" in reply
    assert "watermarks" not in reply


def test_dynamic_fallback_batch_status_word_without_count_or_list():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    reply = agent.answer("did any batches fail recently")
    assert "No jobs have failed" in reply


def test_dynamic_fallback_unrelated_question_still_returns_none():
    agent = DataAgentService(metadata_service=_FakeMetadataService([]))
    assert agent.answer("Why did my migration job fail?") is None
    assert agent.answer("How do I create a job schedule?") is None
