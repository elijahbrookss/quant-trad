"""Managed L2 acquisition commits exact source history without optional projections."""

from types import SimpleNamespace

import pytest
from sqlalchemy import text

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.contracts import SourceIdentity
from portal.backend.service.market import continuous_stream_collector as collector
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.service.storage.repos import market_structure
from tests.test_market_data.test_continuous_l2_prefix_recovery_db import _segment
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage

pytestmark = pytest.mark.db


@pytest.fixture
def managed(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(market_structure, "db", storage.database)
    repo = market_structure.market_structure_repository
    source = SourceIdentity(provider="COINBASE", venue="COINBASE_DIRECT",
                            source_kind="stream", adapter_version="segments.fixture.v1")
    source_id = storage.repo.register_source(source)
    series_id = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type="market.l2_book",
        contract_version="market.l2_book.v1", timeframe_seconds=None,
    )
    repo.register_product_definition(
        definition_version_id="segments.product.v1", source_id=source_id,
        instrument_id="storage-fixture", provider_product_id="BTC-USD", product_type="spot",
        venue=source.venue, status="fixture", base_currency="BTC", quote_currency="USD",
        provider_size_unit="base", contract_size=None, price_increment=None, base_increment=None,
        effective_at=BASE, received_at=BASE, provenance={"fixture": "segments"},
    )
    repo.upsert_stream_definition(
        definition_id="book-admission", source_id=source_id, series_id=series_id,
        provider=source.provider, venue=source.venue, provider_product_id="BTC-USD",
        channels=("level2",), auth_mode="public", contract_version="market.l2_book.v1",
        max_spool_bytes=1024**3, max_segment_bytes=1024**2,
        config={"product_definition_version_id": "segments.product.v1",
                "provider_size_unit": "base", "base_currency": "BTC", "quote_currency": "USD"},
    )
    claim = repo.claim_stream(definition_id="book-admission", owner_id="book-fixture",
                              lease_seconds=600, bounded=True, segment_source_only=True)
    return SimpleNamespace(
        source=source, claim=claim, repo=repo,
        runtime=collector.ContinuousMarketStructureCollector(repository=repo),
        projection=collector.CoinbaseLevel2BookProjectionAdapter(), states={},
        writer=collector._SessionEventWriter(repo, claim),
        store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        service=MarketStructureService(repository=repo),
    )


def _capture(f, tmp_path, entries, ordinal=0, terminal=False):
    segment, analysis, records = _segment(
        f, claim=f.claim, root=tmp_path / "spool", segment_ordinal=ordinal, entries=entries)
    checkpoint = collector._SegmentCheckpoint(
        segment, analysis, terminal=terminal, terminal_reason=None, closing_session_event_id=None)
    f.runtime._finalize_level2_segment(
        claim=f.claim, checkpoint=checkpoint, object_store=f.store,
        temporary_root=tmp_path / "stage", event_writer=f.writer, states=f.states,
        counters={"manifests": 0, "quality_events": 0, **f.projection.counters()},
    )
    assert not segment.sealed_path.exists()
    return records


SNAPSHOT = (1, "l2_data", 0, "snapshot", [("bid", "99", "10"), ("offer", "101", "11")])
UPDATE = (2, "l2_data", 1, "update", [("bid", "99", "12")])


def test_segment_admission_and_source_replay(storage, managed, tmp_path):
    f = managed
    _capture(f, tmp_path, [SNAPSHOT, UPDATE])
    _capture(f, tmp_path, [(3, "heartbeats", 2, None, [])], ordinal=1, terminal=True)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.book_segments")) == 2
        assert session.scalar(text("SELECT count(*) FROM market.fact_identities")) == 0
        assert session.scalar(text("""
            SELECT count(*) FROM market.stream_session_events WHERE event_type='book_segment_canonicalized'
        """)) == 2
        assert tuple(session.execute(text("""
            SELECT snapshot_count,batch_count,mutation_count,checkpoint_count FROM market.book_operational_rollups
        """)).one()) == (1, 1, 1, 1)
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    spans = list(f.service.certified_book_spans(**scope))
    assert [len(span.states) for span in spans] == [2, 0]
    assert spans[0].max_commit_seq == spans[1].max_commit_seq > 0
    assert len(spans[1].closures) == 1
    replay = f.service.replay_book_session(**scope)
    assert replay["checkpoint_delta_equal"] is True
    assert replay["features"]["persisted_equal"] is None
    assert replay["mutation_batch_count"] == 1

    from portal.backend.service.market.book_projection import certify_next_book_segment
    with storage.database.session() as session:
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        first = certify_next_book_segment(session, store=f.store, day=day)
        assert first
        session.rollback()
    for expected in (first, True, None):
        with storage.database.session() as session:
            result = certify_next_book_segment(session, store=f.store, day=day)
            if expected is True:
                assert result and result != first
            else:
                assert result == expected
    with storage.database.session() as session:
        receipts = session.scalars(text("""
            SELECT c.receipt FROM market.book_segment_certificates c
            JOIN market.book_segments s USING(manifest_id) ORDER BY s.first_receive_ordinal
        """)).all()
        assert len(receipts) == 2
        assert receipts[0]["digest"] == receipts[1]["predecessor_digest"]
        assert receipts[0]["checkpoint_ids"] == [receipts[1]["checkpoint_id"]]
