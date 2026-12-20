"""An isolated clean first handoff retains both formats in one logical series."""
from datetime import timedelta

import pytest
from sqlalchemy import text

from portal.backend.service.market import continuous_stream_collector as collector
from portal.backend.service.storage.repos.market_structure import MarketStructureOwnershipError
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_source_only_book_db import _make_book, _capture, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


def test_closed_legacy_source_fenced_once(storage, tmp_path, monkeypatch):
    f = _make_book(storage, tmp_path, monkeypatch, segmented=False)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    prior = f.claim
    _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
    def read(**options):
        return storage.repo.read_facts(series_id=prior.series_id, start=BASE,
                                       end=BASE + timedelta(minutes=1), **options)
    original = read()
    assert len(original) == 2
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
    assert read(as_of_commit_seq=max(x.market_commit_seq for x in original)) == original
    result = read()
    assert len({r.fact_version_id for r in result}) == 4
    assert len([r for r in result if r.fact_version_id.startswith("l2p1_")]) == 2
    with storage.database.session() as session:
        assert session.scalar(text("SELECT legacy_completion_id FROM market.book_segment_sessions")) == closing
