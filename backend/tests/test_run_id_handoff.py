"""The Data Migration page names a run up front so it can poll live progress."""

from app.services.fabric_migration_service import _RUN_ID_RE
from app.services.metadata_service import MetadataService


def test_generated_run_ids_match_accepted_format():
    for _ in range(20):
        assert _RUN_ID_RE.match(MetadataService.generate_run_id())


def test_rejects_malformed_client_run_ids():
    for bad in ("", "RUN_1", "RUN_20261222_154822_E5766AF3", "x' OR 1=1 --",
                "RUN_20261222_154822_e5766af3/../x"):
        assert not _RUN_ID_RE.match(bad)
