"""Managed L2 acquisition commits exact source history without optional projections."""

from types import SimpleNamespace
from unittest.mock import Mock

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
    return _make_book(storage, tmp_path, monkeypatch, segmented=True)


def _make_book(storage, tmp_path, monkeypatch, *, segmented):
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
    features = {}
    if not segmented:
        from market_data.market_state import BBO_FACT_TYPE, BBO_FACT_VERSION, DEPTH_FACT_TYPE, DEPTH_FACT_VERSION
        for key, family, version in (("bbo_series_id", BBO_FACT_TYPE, BBO_FACT_VERSION),
                                     ("depth_series_id", DEPTH_FACT_TYPE, DEPTH_FACT_VERSION)):
            features[key] = storage.repo.register_series(instrument_id="storage-fixture", fact_type=family,
                                                          contract_version=version, timeframe_seconds=1)
    repo.upsert_stream_definition(
        definition_id="book-admission", source_id=source_id, series_id=series_id,
        provider=source.provider, venue=source.venue, provider_product_id="BTC-USD",
        channels=("level2", "heartbeats"), auth_mode="public", contract_version="market.l2_book.v1",
        max_spool_bytes=1024**3, max_segment_bytes=1024**2,
        config={**features, "product_definition_version_id": "segments.product.v1",
                "provider_size_unit": "base", "base_currency": "BTC", "quote_currency": "USD"},
    )
    claim = repo.claim_stream(definition_id="book-admission", owner_id="book-fixture",
                              lease_seconds=600, bounded=True, segment_source_only=segmented)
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
    _finish(f, tmp_path, checkpoint)
    assert not segment.sealed_path.exists()
    return records


def _finish(f, tmp_path, checkpoint):
    f.runtime._finalize_level2_segment(
        claim=f.claim, checkpoint=checkpoint, object_store=f.store,
        temporary_root=tmp_path / "stage", event_writer=f.writer, states=f.states,
        counters={"manifests": 0, "quality_events": 0, **f.projection.counters()},
    )


SNAPSHOT = (1, "l2_data", 0, "snapshot", [("bid", "99", "10"), ("offer", "101", "11")])
UPDATE = (2, "l2_data", 1, "update", [("bid", "99", "12")])


def test_owned_sessions_leave_unmanaged_compaction_slots(storage, managed, tmp_path, monkeypatch):
    from datetime import timedelta

    from core.market_storage_lifecycle import MarketStorageLifecyclePolicy
    from portal.backend.service.market.market_storage_lifecycle import MarketStorageLifecycleService
    from portal.backend.service.storage.repos import market_lifecycle
    from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository
    from tests.test_market_data.test_fact_raw_lineage_db import _raw_trade_fixture

    monkeypatch.setattr(market_lifecycle, "db", storage.database)
    f = managed
    _capture(f, tmp_path, [SNAPSHOT])
    _capture(f, tmp_path, [UPDATE], ordinal=1, terminal=True)
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id)
    originals = f.repo.list_session_manifests(**scope)
    assert len(originals) == 2
    lifecycle = market_lifecycle.market_storage_lifecycle_repository
    with storage.database.session() as session:
        for manifest in originals:
            assert lifecycle.canonical_book_session_held(
                session, target_kind="raw_manifest", target_id=manifest["id"])

    # Both protected manifests sort ahead of both eligible trade manifests.
    trade = _raw_trade_fixture(storage, tmp_path, monkeypatch, definition_id="trade-after-book")
    cutoff = BASE + timedelta(days=2)
    rows = lifecycle.list_compaction_manifests(older_than=cutoff, limit=2)
    assert [row["id"] for row in rows] == list(trade.manifests)
    service = MarketStorageLifecycleService(
        canonical_repository=PostgresCanonicalFactRetentionRepository(database=storage.database))
    outcome = service.run(policy=MarketStorageLifecyclePolicy(
        execution_enabled=True, archive_expiration_enabled=False),
        execute=True, storage_root=tmp_path, now=cutoff)
    assert [(x["action"], x["status"]) for x in outcome["outcomes"]] == [("archive_compact", "completed")]
    assert f.repo.list_session_manifests(**scope) == originals
    assert f.service.replay_book_session(**scope, storage_root=tmp_path)["checkpoint_delta_equal"]
    with storage.database.session() as session:
        assert dict(session.execute(text("""
            SELECT session_id,count(*) FROM market.raw_archive_record_mappings GROUP BY session_id
        """)).all()) == {f.claim.session_id: 2, trade.claim.session_id: 4}


def test_source_reconciliation_detects_equal_valued_changes(managed, tmp_path):
    from dataclasses import replace

    from portal.backend.service.market.book_projection import certified_projections, reconcile_accepted_rows

    f = managed
    _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
    (segment, project, *_), = certified_projections(
        f.repo, definition_id=f.claim.definition_id, session_id=f.claim.session_id, store=f.store,
    )
    snapshot, update = segment.records
    # Frozen records can still contain mutable JSON. Python considers 1 and 1.0 equal.
    evidence = update.fact.provenance["_qt_l2_evidence"]
    assert type(evidence["provider_sequence_num"]) is int and evidence["provider_sequence_num"] == 1
    evidence["provider_sequence_num"] = 1.0
    assert update.fact.row_hash != update.row_hash
    # Neither keeping the old receipt nor rehashing the altered record may hide the change.
    for candidate in (update, replace(update, row_hash=update.fact.row_hash)):
        altered = replace(segment, records=(snapshot, candidate))
        with pytest.raises(RuntimeError, match="market_book_segment_row_mismatch"):
            reconcile_accepted_rows(altered, project)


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
    tape = f.service.replay_book_session(**scope, execution_instrument_id="storage-fixture")
    assert tape["execution_book_tape"]["instrument_id"] == "storage-fixture"

    from portal.backend.service.market.book_projection import certify_next_book_segment
    with storage.database.session() as session:
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        first = certify_next_book_segment(session, store=f.store, day=day)
        assert first
        session.rollback()
    for expected in (first[:2], True, None):
        with storage.database.session() as session:
            result = certify_next_book_segment(session, store=f.store, day=day)
            if expected is True:
                assert result and result[0] != first[0]
            else:
                assert (result[:2] if result else None) == expected
    with storage.database.session() as session:
        receipts = session.scalars(text("""
            SELECT c.receipt FROM market.book_segment_certificates c
            JOIN market.book_segments s USING(manifest_id) ORDER BY s.first_receive_ordinal
        """)).all()
        assert len(receipts) == 2
        assert receipts[0]["digest"] == receipts[1]["predecessor_digest"]
        assert receipts[0]["checkpoint_ids"] == [receipts[1]["checkpoint_id"]]


def test_managed_receipt_atomic_and_committed_retry(storage, managed, tmp_path, monkeypatch):
    f = managed
    lookup = Mock(wraps=f.repo.committed_book_segment)
    monkeypatch.setattr(f.repo, "committed_book_segment", lookup)
    segment, analysis, _ = _segment(f, claim=f.claim, root=tmp_path / "spool", segment_ordinal=0,
                                    entries=[SNAPSHOT, UPDATE])
    checkpoint = collector._SegmentCheckpoint(
        segment, analysis, terminal=True, terminal_reason=None, closing_session_event_id=None)

    def interrupt(*args, **kwargs):
        raise RuntimeError("injected_interrupt")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "append_session_event", interrupt)
        with pytest.raises(RuntimeError, match="injected_interrupt"):
            _finish(f, tmp_path, checkpoint)
    lookup.assert_not_called()
    assert segment.sealed_path.exists()
    with storage.database.session() as session:
        manifest_id = session.execute(text("SELECT id FROM market.raw_archive_manifests")).scalar_one()
        assert session.scalar(text("SELECT count(*) FROM market.book_segments")) == 0
        assert session.scalar(text("SELECT count(*) FROM market.book_checkpoint_manifests")) == 0
        assert session.scalar(text("SELECT count(*) FROM market.book_validity_interval_versions")) == 0

    f.states.clear()
    with monkeypatch.context() as patch:
        patch.setattr(type(segment), "mark_database_acknowledged", interrupt)
        with pytest.raises(RuntimeError, match="injected_interrupt"):
            _finish(f, tmp_path, checkpoint)
    lookup.assert_called_once_with(manifest_id=manifest_id)
    lookup.reset_mock()
    assert segment.sealed_path.exists()
    with storage.database.session() as session:
        first = session.execute(text("SELECT digest,max_commit_seq FROM market.book_segments")).one()
    f.states.clear()
    _finish(f, tmp_path, checkpoint)
    lookup.assert_called_once_with(manifest_id=manifest_id)
    assert not segment.sealed_path.exists()
    with storage.database.session() as session:
        assert first == session.execute(text("SELECT digest,max_commit_seq FROM market.book_segments")).one()
        assert session.scalar(text("SELECT count(*) FROM market.book_checkpoint_manifests")) == 1
        assert session.scalar(text("SELECT count(*) FROM market.book_validity_interval_versions")) == 2
        assert session.scalar(text("SELECT count(*) FROM market.stream_session_events")) == 1

    params = dict(definition_id=f.claim.definition_id, owner_id="fixture", bounded=True, lease_seconds=30)
    f.repo.release(f.claim)
    with pytest.raises(market_structure.MarketStructureOwnershipError, match="cannot_revert"):
        f.repo.claim_stream(**params)
    with pytest.raises(RuntimeError, match="book_binding_predecessor_open"):
        f.repo.claim_stream(**params, segment_source_only=True)
    new = f.repo.claim_stream(**params, segment_source_only=True, predecessor=f.claim.session_id)
    assert new.session_id != f.claim.session_id and new.segmented_book


@pytest.mark.parametrize("terminal", [False, True], ids=["open", "closed"])
def test_managed_orphan_recovers_original_publication_after_ack(storage, managed, tmp_path, monkeypatch, terminal):
    f = managed
    root = tmp_path / "spool"
    segment, analysis, _ = _segment(f, claim=f.claim, root=root, segment_ordinal=0,
                                    entries=[SNAPSHOT, UPDATE])
    checkpoint = collector._SegmentCheckpoint(
        segment, analysis, terminal=terminal, terminal_reason=None, closing_session_event_id=None)

    def interrupt(self):
        assert self.sealed_path.exists() and self.ack_path.exists()
        raise RuntimeError("interrupt_after_ack")

    def publication():
        with storage.database.session() as session:
            admitted = session.execute(text("SELECT manifest_id,digest,max_commit_seq FROM market.book_segments")).one()
            receipt = session.execute(text("""
                SELECT id,evidence_hash,evidence FROM market.stream_session_events
                WHERE event_type='book_segment_canonicalized'
            """)).one()
            assert receipt.evidence["manifest_id"] == admitted.manifest_id
            assert receipt.evidence["terminal"] is terminal
            return admitted, receipt

    with monkeypatch.context() as patch:
        patch.setattr(type(segment), "discard_acknowledged_spool", interrupt)
        with pytest.raises(RuntimeError, match="interrupt_after_ack"):
            _finish(f, tmp_path, checkpoint)
    original = publication()
    f.repo.release(f.claim)

    from portal.backend.service.market import book_projection

    checked = []
    reconcile = book_projection.reconcile_accepted_rows

    def observe(saved, project):
        assert segment.sealed_path.exists() and segment.ack_path.exists()
        assert project.evidence["terminal"] is terminal
        reconcile(saved, project)
        checked.append(saved.manifest_id)

    monkeypatch.setattr(book_projection, "reconcile_accepted_rows", observe)
    # Startup discovers the final file as a tail even if the owner committed
    # it mid-session. Only the stored decision can determine how it ended.
    collector.ContinuousStreamRuntime(repository=f.repo)._recover_orphaned_spools_sync(
        definition={"id": f.claim.definition_id}, owner_id="restart-worker", lease_seconds=600,
        spool_root=root, object_store=f.store, temporary_root=tmp_path / "stage", projection=f.projection,
    )
    assert not segment.sealed_path.exists() and not segment.ack_path.exists()
    assert checked == [original[0].manifest_id]
    assert publication() == original


def test_managed_pre_checkpoint_redelivery_invalidates_without_extra_identity(storage, managed, tmp_path):
    from portal.backend.service.market.book_projection import certify_next_book_segment
    f = managed
    _capture(f, tmp_path, [SNAPSHOT, UPDATE])
    _capture(f, tmp_path, [(3, "l2_data", 2, "snapshot", SNAPSHOT[-1])], ordinal=1)
    _capture(f, tmp_path, [(4, "l2_data", 1, "update", [("bid", "99", "18")])],
             ordinal=2, terminal=True)
    with storage.database.session() as session:
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        for _ in range(3):
            assert certify_next_book_segment(session, store=f.store, day=day)
        assert certify_next_book_segment(session, store=f.store, day=day) is None
        assert session.scalar(text("SELECT sum(cardinality(members)) FROM market.book_segments")) == 3
    result = f.service.replay_book_session(definition_id=f.claim.definition_id,
                                           session_id=f.claim.session_id, storage_root=tmp_path)
    assert result["transport_invalidation_count"] == 1


def test_interrupt_closes_only_drained_committed_tail(storage, managed, tmp_path):
    f = managed
    _capture(f, tmp_path, [SNAPSHOT, UPDATE])
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    before, = f.service.certified_book_spans(**scope)
    assert before.interruption is None
    f.repo.release(f.claim)

    def interrupt():
        return f.runtime._close_interrupted_book(
            definition_id=f.claim.definition_id, owner_id="resume",
            spool_root=tmp_path / "spool", object_store=f.store,
        )

    assert interrupt() == f.claim.session_id
    assert interrupt() == f.claim.session_id
    after, = f.service.certified_book_spans(**scope)
    assert before.source_hash == after.source_hash
    assert before.known_at == after.known_at < after.interrupted_at
    assert after.interruption.known_at == after.interrupted_at
    assert after.interruption.status.value == "closed_invalidated"
    assert after.interruption_hash
    result = f.service.replay_book_session(**scope, execution_instrument_id="storage-fixture")
    assert result["transport_invalidation_count"] == 1
    assert result["final_state_hash"] is None
    with storage.database.session() as session:
        assert session.scalar(text("""
            SELECT count(*) FROM market.stream_session_events WHERE event_type='book_session_interrupted'
        """)) == 1
        assert session.scalar(text("SELECT count(*) FROM market.book_validity_interval_versions")) == 2
        assert session.scalar(text("SELECT count(*) FROM market.book_quality_event_links")) == 1
    with pytest.raises(market_structure.MarketStructureOwnershipError, match="already_interrupted"):
        f.repo.claim_stream(definition_id=f.claim.definition_id, owner_id="resume", lease_seconds=30,
                            bounded=True, resume_session_id=f.claim.session_id)
    with pytest.raises(market_structure.MarketStructureOwnershipError, match="ownership_lost"):
        f.repo.next_session_event_ordinal(f.claim)
    successor = f.repo.claim_stream(
        definition_id=f.claim.definition_id, owner_id="resume", lease_seconds=30,
        bounded=True, segment_source_only=True, predecessor=f.claim.session_id,
    )
    assert successor.segmented_book and successor.session_id != f.claim.session_id


@pytest.mark.parametrize("operation", ["close", "spool", "takeover"])
def test_managed_recovery_renews_only_while_owned(storage, managed, tmp_path, monkeypatch, operation):
    """Advance both lease age and collector time without sleeping or changing production limits."""
    f = managed
    _capture(f, tmp_path, [SNAPSHOT])
    _capture(f, tmp_path, [UPDATE], ordinal=1)
    _capture(f, tmp_path, [(3, "heartbeats", 2, None, [])], ordinal=2)
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id)
    if operation != "spool":
        f.repo.release(f.claim)

    elapsed = 0
    takeover = None
    segments = f.repo.iter_book_segments

    def slow_segments(**options):
        nonlocal elapsed, takeover
        for segment in segments(**options):
            # Three spans take longer than the entire recovery lease. The
            # competing owner case stalls past expiry during just one span.
            seconds = 601 if operation == "takeover" else 225
            elapsed += seconds
            with storage.database._engine.begin() as conn:
                assert conn.execute(text("""
                    UPDATE market.stream_lease_state SET expires_at=expires_at-(:seconds*interval '1 second')
                    WHERE definition_id=:definition_id
                """), {"seconds": seconds, "definition_id": scope["definition_id"]}).rowcount == 1
            if operation == "takeover":
                takeover = f.repo.claim_stream(
                    definition_id=scope["definition_id"], owner_id="new-owner", lease_seconds=600,
                    bounded=True, resume_session_id=scope["session_id"],
                )
            yield segment

    monkeypatch.setattr(collector, "time", SimpleNamespace(monotonic=lambda: elapsed))
    monkeypatch.setattr(f.repo, "iter_book_segments", slow_segments)

    def close():
        return f.runtime._close_interrupted_book(
            definition_id=scope["definition_id"], owner_id="resume",
            spool_root=tmp_path / "spool", object_store=f.store,
        )

    if operation == "takeover":
        with pytest.raises(market_structure.MarketStructureOwnershipError, match="ownership_lost"):
            close()
        assert f.repo.book_interruption(session_id=scope["session_id"]) is None
        assert elapsed == 601
        f.repo.release(takeover)  # the stale worker did not release the new owner's lease
        return
    if operation == "close":
        assert close() == scope["session_id"]
        assert f.repo.book_interruption(session_id=scope["session_id"])
    else:
        state, _, _ = f.runtime._restore_level2_projection(
            claim=f.claim, connection_epoch=1, object_store=f.store,
            excluded_spool_segment_ids=set(), recovery_start_receive_ordinal=4,
        )
        assert state.book_reducer.current_state_hash == f.states[1].book_reducer.current_state_hash
        f.repo.release(f.claim)
    assert elapsed == 675


def test_empty_interruption_requires_a_working_mount_before_commit(managed, tmp_path, monkeypatch):
    from datetime import UTC, datetime
    from core.storage_mounts import StorageMountError
    from portal.backend.service.market.book_projection import interrupted_book_boundary

    f = managed
    root = tmp_path / "working" / "spool"
    at = datetime.now(UTC)
    evidence, result = interrupted_book_boundary(None, None, None, at)
    with monkeypatch.context() as m:
        m.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(root.parent))
        m.setenv("QT_MARKET_DATA_WORKING_EXPECTED_UUID", "absent-device")
        with pytest.raises(StorageMountError, match="storage_mount_unavailable"):
            f.repo.interrupt_book_session(f.claim, at=at, evidence=evidence, result=result, spool_root=root)
    assert f.repo.book_interruption(session_id=f.claim.session_id) is None
    assert not root.parent.exists()

    # A first session can stop before creating any spool files.
    root.parent.mkdir()
    f.repo.interrupt_book_session(f.claim, at=at, evidence=evidence, result=result, spool_root=root)
    marker = f.repo.book_interruption(session_id=f.claim.session_id)
    assert marker and not root.exists()
    assert f.runtime._close_interrupted_book(
        definition_id=f.claim.definition_id, owner_id="resume", spool_root=root, object_store=f.store,
    ) == f.claim.session_id
    assert f.repo.book_interruption(session_id=f.claim.session_id) == marker


def test_interrupt_rejects_unacknowledged_spool(storage, managed, tmp_path):
    f = managed
    _capture(f, tmp_path, [SNAPSHOT])
    _segment(f, claim=f.claim, root=tmp_path / "spool", segment_ordinal=1, entries=[UPDATE])
    f.repo.release(f.claim)
    with pytest.raises(RuntimeError, match="pending_spool"):
        f.runtime._close_interrupted_book(
            definition_id=f.claim.definition_id, owner_id="resume", spool_root=tmp_path / "spool",
            object_store=f.store,
        )
    assert f.repo.book_interruption(session_id=f.claim.session_id) is None


def test_managed_runtime_reconnect_after_empty_epoch(storage, managed, tmp_path, monkeypatch):
    """Drive the real lease, spool, queue, source projection, replay and certificate."""
    import asyncio
    from datetime import datetime, UTC
    from data_providers.streams.contracts import ProviderRawMessage
    from portal.backend.service.market.book_projection import certify_next_book_segment
    from tests.test_market_data.test_continuous_stream_collector import _captured_l2_frames

    f = managed
    f.repo.release(f.claim)
    monkeypatch.setattr(collector, "configured_working_root", lambda root: root)
    monkeypatch.setattr(collector, "require_configured_working_mount", lambda _: None)
    transport = collector.CoinbaseContinuousTransportAdapter()

    class TransportFixture:
        epoch = -1
        stopped = False

        async def connect(self):
            self.epoch += 1
            return self.epoch

        async def subscribe(self, subscriptions):
            assert subscriptions

        async def close(self):
            pass

        async def raw_messages(self):
            if self.epoch != 1:
                for i, frame in enumerate(_captured_l2_frames(), 1):
                    yield ProviderRawMessage.build(
                        provider="COINBASE", venue="COINBASE_DIRECT",
                        stream_session_id=self.claim.session_id, connection_epoch=self.epoch,
                        receive_ordinal=i, received_at=datetime.now(UTC), raw_frame=frame,
                    )
            if self.epoch >= 2:
                self.stopped = True

    stream = TransportFixture()

    def connect_fixture(claim):
        stream.claim = claim
        return stream

    monkeypatch.setattr(transport, "create_stream", connect_fixture)
    result = asyncio.run(asyncio.wait_for(f.runtime.run(
        definition_id=f.claim.definition_id, owner_id="fake-provider",
        stop_requested=lambda: stream.stopped, bounded_validation=True,
        storage_root=tmp_path, projection=f.projection, transport=transport,
        segment_source_only=True,
    ), timeout=45))
    assert result["raw_records"] == 4
    assert result["reconnects"] == 2
    assert result["book_features"] == result["spool_backlog_bytes"] == 0
    assert result["book_snapshots"] == result["book_batches"] == 2
    assert f.repo.book_interruption(session_id=f.claim.session_id)["evidence"]["digest"] is None
    segments = list(f.repo.iter_book_segments(session_id=result["session_id"]))
    epochs = {segment.connection_epoch for segment in segments}
    assert epochs == {0, 2}
    replay = f.service.replay_book_session(
        definition_id=f.claim.definition_id, session_id=result["session_id"], storage_root=tmp_path)
    assert replay["transport_invalidation_count"] == 1
    assert replay["raw_record_count"] == 4
    with storage.database.session() as session:
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        for segment in segments:
            assert certify_next_book_segment(session, store=f.store, day=day)[0] == segment.manifest_id
        assert certify_next_book_segment(session, store=f.store, day=day) is None
    with pytest.raises(RuntimeError, match="unproven_empty_epoch"):
        f.repo.require_empty_book_epochs(session_id=result["session_id"], previous_epoch=0, current_epoch=3)


def test_delivery_hashes_end_at_span_boundary_without_losing_first_decisions(
    storage, managed, tmp_path, monkeypatch,
):
    from datetime import timedelta
    import json
    from data_providers.streams.contracts import ProviderRawMessage
    from market_data.archive import DurableRawSpoolSegment
    from market_data.structure import RawStreamRecord
    from portal.backend.service.market.book_projection import certify_next_book_segment

    f = managed
    lookups = []
    original = f.repo.prior_book_deliveries

    def count(**scope):
        lookups.append(scope["sequence"])
        yield from original(**scope)

    monkeypatch.setattr(f.repo, "prior_book_deliveries", count)

    def publish(ordinal, seq, *, quantity="12"):
        # A redelivery changes local receipt position and clock only.
        frame = json.dumps({
            "channel": "l2_data", "timestamp": BASE.isoformat(), "sequence_num": seq,
            "events": [{"type": "update", "product_id": "BTC-USD", "updates": [
                {"side": "bid", "price_level": "99", "new_quantity": quantity,
                 "event_time": BASE.isoformat()}
            ]}],
        })
        spool = DurableRawSpoolSegment(
            root=tmp_path / "spool", definition_id=f.claim.definition_id,
            session_id=f.claim.session_id, connection_epoch=1, segment_ordinal=ordinal-1,
        )
        record = RawStreamRecord.from_provider_message(
            ProviderRawMessage.build(
                provider=f.source.provider, venue=f.source.venue, stream_session_id=f.claim.session_id,
                connection_epoch=1, receive_ordinal=ordinal, received_at=BASE+timedelta(seconds=ordinal),
                raw_frame=frame,
            ), definition_id=f.claim.definition_id, spool_segment_id=spool.spool_segment_id,
            provider_product_id=f.claim.provider_product_id, requested_channel="level2",
            observed_channel="level2",
        )
        spool.append(record)
        spool.seal()
        _finish(f, tmp_path, collector._SegmentCheckpoint(
            spool, SimpleNamespace(quality_events=(), last_sequence_num=int(seq)),
            terminal=False, terminal_reason=None, closing_session_event_id=None,
        ))
        assert not f.states[1].book_reducer._seen_events

    publish(1, "8")  # rejected, still the first delivery
    _capture(f, tmp_path, [(2, "l2_data", 9, "snapshot", SNAPSHOT[-1])], ordinal=1)
    publish(3, 10)
    assert lookups == []
    publish(4, 8)
    publish(5, 10)
    assert lookups == [8, 10]
    assert f.states[1].book_reducer.lifecycle.value == "valid"

    f.states[1], _, _ = f.runtime._restore_level2_projection(
        claim=f.claim, connection_epoch=1, object_store=f.store,
        excluded_spool_segment_ids=set(), recovery_start_receive_ordinal=6,
    )
    assert not f.states[1].book_reducer._seen_events
    assert f.states[1].book_reducer.delivery_highwater == 10
    assert lookups == [8, 10, 8, 10]
    publish(6, 10, quantity="18")
    publish(7, 8, quantity="19")
    assert lookups == [8, 10, 8, 10, 10, 8]
    assert f.states[1].book_reducer.lifecycle.value == "invalid"
    with storage.database.session() as session:
        assert session.scalar(text("SELECT sum(cardinality(members)) FROM market.book_segments")) == 2
        quality = session.scalars(text("""
            SELECT classification FROM market.stream_quality_events WHERE receive_ordinal>=4
            ORDER BY receive_ordinal
        """)).all()
        assert quality == ["duplicate", "duplicate", "divergent_duplicate", "divergent_duplicate"]
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        for _ in range(7):
            assert certify_next_book_segment(session, store=f.store, day=day)
        assert certify_next_book_segment(session, store=f.store, day=day) is None


def test_delivery_lookup_requires_immutable_complete_ranges(storage, managed, tmp_path, monkeypatch):
    from contextlib import nullcontext

    f = managed
    record, = _capture(f, tmp_path, [SNAPSHOT])
    next_record = SimpleNamespace(
        definition_id=record.definition_id, session_id=record.session_id,
        provider_product_id=record.provider_product_id,
        connection_epoch=record.connection_epoch, receive_ordinal=2,
    )

    def candidates(seq):
        return list(f.repo.prior_book_deliveries(record=next_record, sequence=seq, store=f.store))

    assert not candidates(7)
    assert len(candidates(0)) == 1
    next_record.connection_epoch += 1
    assert not candidates(0)
    next_record.connection_epoch -= 1
    with storage.database.session() as session:
        # Rollback-only fault injection on the disposable fixture's raw range.
        monkeypatch.setattr(market_structure, "db", SimpleNamespace(session=lambda: nullcontext(session)))
        with session.begin_nested() as trial:
            session.execute(text("""
                ALTER TABLE market.raw_archive_ranges DISABLE TRIGGER trg_reject_mutation_raw_archive_ranges
            """))
            assert len(candidates(7)) == 1
            session.execute(text("""
                UPDATE market.raw_archive_ranges SET record_count=2
            """))
            session.execute(text("""
                ALTER TABLE market.raw_archive_ranges ENABLE TRIGGER trg_reject_mutation_raw_archive_ranges
            """))
            assert len(candidates(7)) == 1
            trial.rollback()
        assert not candidates(7)


def test_book_telemetry_counts_only_accepted_positions_across_time_windows(storage, managed, tmp_path, monkeypatch):
    from datetime import datetime, timedelta
    from portal.backend.service.market import book_projection
    from portal.backend.service.storage.repos import book_segments, collector_operations as ops

    f = managed
    monkeypatch.setattr(ops, "db", storage.database)
    operations = ops.PostgresCollectorOperationsRepository()
    ids = [f.claim.series_id]
    assert not operations.fact_series_telemetry(series_ids=ids)
    with storage.database.session() as session:
        now = session.scalar(text("SELECT transaction_timestamp()"))
    # One span crosses both cutoffs. Later source progress can have an
    # earlier acceptance clock. The final heartbeat has no event identity.
    ticks = iter(now - timedelta(seconds=s) for s in (360, 15, 120))
    class AcceptanceClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(ticks)

    with monkeypatch.context() as patch:
        patch.setattr(book_projection, "datetime", AcceptanceClock)
        _capture(f, tmp_path, [SNAPSHOT, UPDATE])
        _capture(f, tmp_path, [(3, "l2_data", 2, "update", [("bid", "99", "13")])], ordinal=1)
    _capture(f, tmp_path, [(4, "heartbeats", 3, None, [])], ordinal=2, terminal=True)

    with storage.database.session() as session:
        ordered = list(book_segments.session_records(session, session_id=f.claim.session_id))
        assert len(ordered) == 3
        row = session.execute(text(book_segments._SELECT + " WHERE s.first_receive_ordinal=1")).mappings().one()
        with pytest.raises(RuntimeError, match="book_directory_mismatch"):
            book_segments._read(dict(row, first_accepted_at=now))

    seen = []
    decode = book_segments._read
    def trace(row, store=None):
        seen.append(row["first_receive_ordinal"])
        return decode(row, store)
    monkeypatch.setattr(book_segments, "_read", trace)
    result = operations.fact_series_telemetry(series_ids=ids)[ids[0]]
    assert result["last_observation_time"] == ordered[2].fact.observation_time.isoformat()
    assert result["last_accepted_at"] == ordered[1].fact.accepted_at.isoformat()
    assert (result["accepted_last_minute"], result["accepted_last_five_minutes"]) == (1, 2)
    assert seen == [1]
    assert [row["id"] for row in operations.recent_facts(series_ids=ids, limit=2)] == [
        ordered[1].fact_version_id, ordered[2].fact_version_id]
    assert seen == [1, 1, 3]
    monkeypatch.setattr(ops, "_COLD_COLLECTOR_MAX_BYTES", 1)
    with pytest.raises(RuntimeError, match="collector_cold_fact_budget_exceeded"):
        operations.fact_series_telemetry(series_ids=ids)
