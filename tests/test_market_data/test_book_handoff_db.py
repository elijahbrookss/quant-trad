"""An isolated clean first handoff retains both formats in one logical series."""
from datetime import timedelta

import pytest
from sqlalchemy import text

from market_data.contracts import DatasetSeriesRequest
from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
from portal.backend.db.cold_retirement_schema import prepare_cold_dependency_bindings
from portal.backend.service.storage.repos import market_structure, market_data, book_segments, market_lifecycle
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_storage_tiers_db import _placement
from portal.backend.service.market import continuous_stream_collector as collector
from portal.backend.service.storage.repos.market_structure import MarketStructureOwnershipError
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_source_only_book_db import _make_book, _capture, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


def test_closed_legacy_source_fenced_once(storage, tmp_path, monkeypatch):
    f = _make_book(storage, tmp_path, monkeypatch, segmented=False)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store,
                                                     read_cache_factory=lambda: None)
    for module in (market_structure, market_data):
        monkeypatch.setattr(module, "canonical_fact_storage_repository", reader)
    prior = f.claim
    _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
    def read(**options):
        return storage.repo.read_facts(series_id=prior.series_id, start=BASE,
                                       end=BASE + timedelta(minutes=1), **options)
    original = read()
    assert len(original) == 2
    def freeze(ids):
        return storage.repo.freeze_dataset([
            DatasetSeriesRequest(series, BASE, BASE+timedelta(minutes=1)) for series in ids])
    def reopen(dataset, ids):
        return [storage.repo.read_dataset_fact_revisions(dataset_id=dataset.dataset_id,
                                                        series_id=series) for series in ids]
    old_ids = [prior.config["bbo_series_id"], prior.config["depth_series_id"]]
    old_frozen = freeze(old_ids)
    old_rows = reopen(old_frozen, old_ids)
    assert all(old_rows)
    with storage.database.session() as session:
        closing = session.scalar(text("SELECT id FROM market.stream_session_events "
                                      "WHERE event_type='book_segment_canonicalized'"))
    def switch(eid):
        return f.repo.handoff_closed_book(prior, completion_id=eid, spool_root=tmp_path/"spool",
                                          lease_seconds=600)
    with pytest.raises(RuntimeError, match="terminal_mismatch"):
        switch("wrong")
    # An unacknowledged predecessor cannot be made invisible by a new owner.
    spool = tmp_path/"spool"/prior.definition_id
    spool.mkdir(exist_ok=True, parents=True)
    pending = spool/"unacknowledged.sealed"
    pending.write_bytes(b"fixture")
    with pytest.raises(RuntimeError, match="pending_spool"):
        switch(closing)
    pending.rename(tmp_path/"withheld-fixture")
    f.claim = switch(closing)
    assert f.claim.segmented_book and prior.session_id != f.claim.session_id
    assert f.claim.lease_generation == prior.lease_generation + 1
    with pytest.raises(MarketStructureOwnershipError):
        switch(closing)
    f.writer = collector._SessionEventWriter(f.repo, f.claim)
    f.states = {}
    _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
    # The earlier session shares this definition but has no managed binding.
    monkeypatch.setattr(market_lifecycle, "db", storage.database)
    candidates = market_lifecycle.market_storage_lifecycle_repository.list_compaction_manifests(
        older_than=BASE + timedelta(days=1))
    assert [row["session_id"] for row in candidates] == [prior.session_id]
    assert read(as_of_commit_seq=max(x.market_commit_seq for x in original)) == original
    result = read()
    assert len({r.fact_version_id for r in result}) == 4
    assert len([r for r in result if r.fact_version_id.startswith("l2p1_")]) == 2
    with storage.database.session() as session:
        assert session.scalar(text("SELECT legacy_completion_id FROM market.book_segment_sessions")) == closing

        identity = session.scalar(text("""
            SELECT (pg_control_system()).system_identifier::text || '/' || oid::text
            FROM pg_database WHERE datname=current_database()
        """))
        _configure_fixture_catalog(session.connection(), identity, f.store.root)
        prepare_cold_dependency_bindings(session.connection())
        session.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                        {"layout": COLD_HISTORY_LAYOUT_VERSION})
    def old_tape():
        return f.service.replay_book_session(definition_id=prior.definition_id, session_id=prior.session_id,
                                             storage_root=tmp_path, execution_instrument_id="storage-fixture")
    tape = old_tape()
    assert reopen(old_frozen, old_ids) == old_rows
    archive = PostgresCanonicalFactArchiveRepository(database=storage.database, object_store=f.store,
                                                      temporary_directory=tmp_path / "staging")
    assert _archive_day(archive, day)["status"] == "partition_verified"
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    for _ in range(5):
        step = reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"]
        if step != "cold_page_admitted":
            break
    assert step == "partition_reclaimed"
    assert read() == result
    assert reopen(old_frozen, old_ids) == old_rows
    assert freeze(old_ids).dataset_hash == old_frozen.dataset_hash
    assert old_tape() == tape
