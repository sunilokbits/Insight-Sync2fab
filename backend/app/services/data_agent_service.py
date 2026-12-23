"""Data Agent Service – answers natural-language questions about real
migration job data, grounded in the live LH_Control metadata
(``metadata_job_run`` / ``metadata_job_run_table``).

This mirrors what a Microsoft Fabric Data Agent (AI Skill) does when asked
a question like "how many jobs migrated in the last 10 days" over
Lakehouse tables: parse the question, query the real data, and answer
with real numbers — e.g. "3 jobs were migrated successfully in the last
10 days, totaling 12,500 rows." instead of a canned FAQ response.

``ChatbotService`` calls :meth:`DataAgentService.answer` first; if it
returns ``None`` (the message isn't recognized as a data question), the
caller falls back to its rule-based FAQ.

Never raises: ``MetadataService`` already degrades to ``[]`` when Fabric
/ LH_Control isn't reachable or configured, so this service simply reports
"no jobs found" in that case rather than erroring.

Dynamic (non-LLM) NLP matching
-------------------------------
This service intentionally does NOT call an external LLM (no new secret,
no network dependency, no added cost/latency — consistent with
``chatbot_service.py``'s "no external LLM calls" design). Recognition
happens in two tiers so phrasing the user didn't type verbatim still gets
a grounded answer instead of falling through to the generic FAQ:

1. **Fast path** – fixed phrase lists (``_LIST_TABLES_KEYWORDS`` etc.) for
   the exact prompts surfaced as suggested chips in the chat widget.
2. **Dynamic fallback** – :func:`_dynamic_classify` tokenizes the message
   and composes an intent from *domain* words (job/run/migration vs.
   row/record vs. table) plus *action* words (count vs. list vs. "most
   recent"), independent of exact phrasing/word order. Status
   (success/failed/running) and time-window ("last N days", "today",
   "this week") parsing already scan the whole message rather than
   requiring an exact phrase, so combining synonyms in any order (e.g.
   "Could you tell me the count of failed migrations this week?") is
   answered the same as a fast-path phrase.

If neither tier recognizes an intent, :meth:`answer` returns ``None`` so
``ChatbotService`` can fall back to the FAQ rules — this service never
guesses or fabricates an answer for a question it can't ground in real
data.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

from app.services.control_store import ALL_TABLES, ControlStore
from app.services.metadata_service import MetadataService

logger = logging.getLogger(__name__)

# Single-tenant demo: the UI always operates on the "default" client
# (mirrors app.main._UI_CLIENT_ID) until multi-tenant auth is introduced.
DEFAULT_CLIENT_ID = "default"

# Words in the user's question -> job_run.status value(s) they map to.
_STATUS_WORDS: tuple[tuple[tuple[str, ...], tuple[str, ...]], ...] = (
    (("migrated", "completed", "successful", "succeeded", "success"), ("SUCCESS",)),
    (("failed", "fail", "failure", "errored", "error", "unsuccessful"), ("FAILED", "PARTIAL_FAILED")),
    (("running", "in progress", "in-flight", "active"), ("RUNNING",)),
    (("partial", "partially failed"), ("PARTIAL_FAILED",)),
)

# Phrases that indicate the user wants to see LH_Control's table names
# (e.g. "show me the list of tables in lh_control", mirroring the
# Fabric Data Agent "list tables" behavior).
_LIST_TABLES_KEYWORDS = (
    "list of tables", "list tables", "which tables", "what tables",
    "show me the tables", "show tables", "tables are in", "tables exist",
)

# Phrases that indicate the user wants a list of recent job RUNS (with
# run_id/status), as opposed to a plain count (e.g. "list of jobs",
# mirroring the Fabric Data Agent's "list of jobs" behavior).
_LIST_JOBS_KEYWORDS = (
    "list of jobs", "list jobs", "list of runs", "list runs",
    "list of migrations", "show me the jobs", "show jobs",
    "show recent jobs", "recent jobs", "job list", "jobs list",
    "list recent jobs",
)

# Phrases that indicate the user is asking a real-data question rather
# than a how-to/FAQ question.
_DATA_QUESTION_KEYWORDS = (
    "how many job", "how many migration", "how many run",
    "job count", "jobs migrated", "jobs ran", "jobs run",
    "jobs completed", "jobs failed", "jobs succeeded",
    "rows migrated", "rows were migrated", "rows have been migrated",
    "total rows", "how many rows",
    "last run", "latest run", "most recent", "last job", "recent job",
    "jobs today", "jobs this week", "runs today",
)


def _is_data_question(text: str) -> bool:
    return (
        any(kw in text for kw in _DATA_QUESTION_KEYWORDS)
        or _is_list_tables_question(text)
        or _is_list_jobs_question(text)
    )


def _is_list_tables_question(text: str) -> bool:
    return any(kw in text for kw in _LIST_TABLES_KEYWORDS)


def _is_list_jobs_question(text: str) -> bool:
    return any(kw in text for kw in _LIST_JOBS_KEYWORDS)


# ── Dynamic (token-based) fallback classifier ───────────────────────
# Recognizes intent from *word presence*, independent of exact phrasing
# or word order, so questions not on the fast-path keyword lists above
# still get a grounded answer instead of falling through to the FAQ.
_JOB_DOMAIN_WORDS = {"job", "jobs", "run", "runs", "migration", "migrations", "batch", "batches"}
_ROW_DOMAIN_WORDS = {"row", "rows", "record", "records"}
_TABLE_DOMAIN_WORDS = {"table", "tables"}
_COUNT_TRIGGER_RE = re.compile(r"how many|count of|number of|total(?: of)?\b")
_LIST_TRIGGER_WORDS = {"list", "show", "which", "display", "give", "see", "view"}
_LAST_TRIGGER_WORDS = {"last", "latest", "recent", "recently"}


def _tokenize(text: str) -> set:
    return set(re.findall(r"[a-z]+", text))


def _dynamic_classify(text: str) -> Optional[str]:
    """Return one of ``list_tables``/``list_jobs``/``last_run``/``rows``/
    ``job_count``, or ``None`` if no data-agent intent can be confidently
    inferred from the message (in which case the caller must defer to the
    FAQ assistant rather than guess).
    """
    words = _tokenize(text)
    has_job = bool(words & _JOB_DOMAIN_WORDS)
    has_row = bool(words & _ROW_DOMAIN_WORDS)
    has_table = bool(words & _TABLE_DOMAIN_WORDS)
    has_count = bool(_COUNT_TRIGGER_RE.search(text))
    has_list = bool(words & _LIST_TRIGGER_WORDS)
    has_last = bool(words & _LAST_TRIGGER_WORDS)
    has_status = _parse_status_filter(text) is not None

    if has_table and (has_list or "exist" in words or "lh_control" in text or "control" in words):
        return "list_tables"
    if has_job and has_list and not has_count:
        return "list_jobs"
    # An explicit status word (success/failed/running) only implies a
    # data question when paired with an explicit count or time trigger —
    # otherwise "why did my job fail?" (a troubleshooting FAQ question,
    # not a data question) would be wrongly captured here.
    if has_job and has_status and (has_count or has_last):
        return "job_count"
    if has_row and (has_count or has_list or has_status or "migrated" in words or "written" in words):
        return "rows"
    if has_job and has_count:
        return "job_count"
    if has_job and has_last:
        return "last_run"
    return None


def _parse_days_window(text: str) -> Optional[int]:
    m = re.search(r"(?:last|past)\s+(\d+)\s+day", text)
    if m:
        return int(m.group(1))
    if "yesterday" in text:
        return 1
    if "today" in text:
        return 1
    if "this week" in text or "last week" in text or "past week" in text:
        return 7
    if "this month" in text or "last month" in text or "past month" in text:
        return 30
    if "this year" in text or "last year" in text or "past year" in text:
        return 365
    return None


def _parse_status_filter(text: str) -> Optional[tuple[str, ...]]:
    for words, statuses in _STATUS_WORDS:
        if any(w in text for w in words):
            return statuses
    return None


def _parse_iso(ts: str) -> Optional[datetime]:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except Exception:  # noqa: BLE001
        return None


def _window_label(days: Optional[int]) -> str:
    if days is None:
        return ""
    if days == 1:
        return " today"
    if days == 7:
        return " in the last 7 days"
    if days == 30:
        return " in the last 30 days"
    return f" in the last {days} days"


class DataAgentService:
    """Answers grounded data questions about migration job runs."""

    def __init__(self, metadata_service: Optional[MetadataService] = None,
                 control_store: Optional[ControlStore] = None):
        self._metadata = metadata_service or MetadataService()
        self._control = control_store or ControlStore()

    def answer(self, message: str, client_id: str = DEFAULT_CLIENT_ID) -> Optional[str]:
        """Return a grounded answer for ``message``, or ``None`` if the
        message isn't recognized as a data question.

        Tries the fast-path fixed keyword lists first (exact suggested-chip
        phrasing); if none match, falls back to :func:`_dynamic_classify`
        so differently-worded questions in the same domain still get a
        grounded answer instead of the generic FAQ fallback.
        """
        text = (message or "").strip().lower()
        if not text:
            return None

        if _is_list_tables_question(text):
            return self._answer_list_tables(client_id)

        if _is_list_jobs_question(text):
            return self._answer_list_jobs(client_id)

        if any(kw in text for kw in ("last run", "latest run", "most recent", "last job", "recent job")):
            return self._answer_last_run(client_id)

        if _is_data_question(text):
            if "row" in text:
                return self._answer_rows(client_id, _parse_days_window(text))
            return self._answer_job_count(client_id, _parse_days_window(text), _parse_status_filter(text))

        # Dynamic fallback: no fast-path phrase matched, but the message
        # may still express a recognizable data-agent intent in different
        # words (see module docstring). Returns None (defer to FAQ) if it
        # can't be confidently classified.
        intent = _dynamic_classify(text)
        if intent == "list_tables":
            return self._answer_list_tables(client_id)
        if intent == "list_jobs":
            return self._answer_list_jobs(client_id)
        if intent == "last_run":
            return self._answer_last_run(client_id)
        if intent == "rows":
            return self._answer_rows(client_id, _parse_days_window(text))
        if intent == "job_count":
            return self._answer_job_count(client_id, _parse_days_window(text), _parse_status_filter(text))
        return None

    # ── internals ────────────────────────────────────────
    def _filter_by_window(self, runs: list[dict], days: Optional[int]) -> list[dict]:
        if days is None:
            return runs
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        return [r for r in runs if (dt := _parse_iso(r.get("started_at") or "")) is not None and dt >= cutoff]

    def _answer_job_count(self, client_id: str, days: Optional[int], statuses: Optional[tuple[str, ...]]) -> str:
        runs = self._metadata.get_recent_run_ids(client_id, limit=2000)
        filtered = self._filter_by_window(runs, days)
        window_label = _window_label(days)

        if statuses:
            filtered = [r for r in filtered if (r.get("status") or "").upper() in statuses]

        count = len(filtered)
        if count == 0:
            if statuses and "SUCCESS" in statuses:
                return f"No jobs have been migrated or completed successfully{window_label}."
            if statuses and "FAILED" in statuses:
                return f"No jobs have failed{window_label}."
            if statuses and "RUNNING" in statuses:
                return f"No jobs are currently running{window_label}."
            return f"No migration jobs were found{window_label}."

        plural = "job" if count == 1 else "jobs"
        verb = "was" if count == 1 else "were"
        if statuses and "SUCCESS" in statuses:
            return f"{count} {plural} {verb} migrated successfully{window_label}."
        if statuses and "FAILED" in statuses:
            return f"{count} {plural} failed{window_label}."
        if statuses and "RUNNING" in statuses:
            return f"{count} {plural} currently running{window_label}."

        succeeded = sum(1 for r in filtered if (r.get("status") or "").upper() == "SUCCESS")
        failed = sum(1 for r in filtered if (r.get("status") or "").upper() in ("FAILED", "PARTIAL_FAILED"))
        return f"{count} migration {plural} ran{window_label}: {succeeded} succeeded, {failed} failed."

    def _answer_rows(self, client_id: str, days: Optional[int]) -> str:
        runs = self._metadata.get_recent_run_ids(client_id, limit=2000)
        filtered = self._filter_by_window(runs, days)
        window_label = _window_label(days)

        if not filtered:
            return f"No rows have been migrated{window_label}."

        total_rows = 0
        for r in filtered:
            for t in self._metadata.get_run_tables(client_id, r.get("run_id")):
                total_rows += int(t.get("rows_written") or 0)

        if total_rows == 0:
            return f"No rows have been migrated{window_label}."
        run_word = "job run" if len(filtered) == 1 else "job runs"
        return f"{total_rows:,} rows were migrated{window_label} across {len(filtered)} {run_word}."

    def _answer_last_run(self, client_id: str) -> str:
        runs = self._metadata.get_recent_run_ids(client_id, limit=1)
        if not runs:
            return "No migration jobs have been run yet."

        r = runs[0]
        status = (r.get("status") or "UNKNOWN").title()
        started = r.get("started_at") or "an unknown time"
        total = int(r.get("total_tables") or 0)
        succeeded = int(r.get("success_count") or 0)
        failed = int(r.get("failed_count") or 0)
        summary = f"{succeeded}/{total} table(s) succeeded"
        if failed:
            summary += f", {failed} failed"
        return (
            f"The most recent migration run (`{r.get('run_id')}`) started at {started} "
            f"with status **{status}** — {summary}."
        )

    def _answer_list_tables(self, client_id: str) -> str:
        """List LH_Control's tables, mirroring the Fabric Data Agent's
        response to "show me the list of tables in lh_control".

        Prefers the tables that are actually created (via
        ``ControlStore.status``); if LH_Control isn't configured/reachable
        yet, falls back to the full set of known table names so the
        question is still answered rather than met with a data error.
        """
        known = sorted(ALL_TABLES)
        try:
            st = self._control.status(client_id)
        except Exception:  # noqa: BLE001
            st = {"configured": False, "tables": {}}

        if st.get("configured"):
            existing = sorted(t for t, present in st.get("tables", {}).items() if present)
            if existing:
                bullets = "\n".join(f"- {t}" for t in existing)
                return f"LH_Control contains the following tables:\n\n{bullets}"
            return "LH_Control is configured but no tables have been created there yet."

        bullets = "\n".join(f"- {t}" for t in known)
        return (
            "LH_Control isn't reachable right now, so here are the known LH_Control "
            f"tables from the app's schema instead:\n\n{bullets}"
        )

    def _answer_list_jobs(self, client_id: str, limit: int = 10) -> str:
        """List recent job runs with run_id/status/summary, mirroring the
        Fabric Data Agent's response to "list of jobs" — a bullet list of
        recent ``metadata_job_run`` records instead of just a count."""
        runs = self._metadata.get_recent_run_ids(client_id, limit=limit)
        if not runs:
            return "No migration jobs have been run yet."

        lines = []
        for r in runs:
            status = (r.get("status") or "UNKNOWN").title()
            total = int(r.get("total_tables") or 0)
            succeeded = int(r.get("success_count") or 0)
            failed = int(r.get("failed_count") or 0)
            started = r.get("started_at") or "unknown time"
            summary = f"{succeeded}/{total} table(s) succeeded"
            if failed:
                summary += f", {failed} failed"
            lines.append(f"- `{r.get('run_id')}`: Status - **{status}**, {summary}, started {started}")

        bullets = "\n".join(lines)
        return f"Here is a list of recent jobs in the system (from the LH_Control data):\n\n{bullets}"
