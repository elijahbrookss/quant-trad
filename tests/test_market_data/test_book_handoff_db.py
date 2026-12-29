"""An isolated clean first handoff retains both formats in one logical series."""
import os
from datetime import timedelta
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from core.settings import StorageSettings
from market_data.contracts import DatasetSeriesRequest
from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.stream_enrollment import BookDeliveryRelease, load_stream_enrollment_manifest
from portal.backend.service.market import market_structure_service
from portal.backend.workers import storage_maintenance as worker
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
from tests.test_market_data.test_source_only_book_db import _capture, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


def _enroll(storage, monkeypatch, *, tiny=False):
    monkeypatch.setattr(market_structure, "db", storage.database)
    monkeypatch.setattr(market_structure_service, "market_data_repo", storage.repo)
    repo = market_structure.market_structure_repository
    service = market_structure_service.MarketStructureService(repository=repo)
    template = load_stream_enrollment_manifest("config/market_data/coinbase_perpetual_l2_fleet.v1.json")
    row = replace(template.enrollments[0], instrument_id="storage-fixture")
    rows = (row,)
    if tiny:
        from portal.backend.db import InstrumentRecord
        sibling = replace(template.enrollments[1], instrument_id="fixture-sibling")
        with storage.database.session() as session:
            session.add(InstrumentRecord(
                id=sibling.instrument_id, datasource="TEST", exchange="ISOLATED",
                symbol=sibling.product_contract.provider_product_id, instrument_type="spot", can_short=False,
                short_requires_borrow=False, has_funding=False, extra_metadata={},
            ))
        rows = (replace(row, max_segment_bytes=1024), sibling)
        # Run the normal safety checks with limits sized for a disposable RAM filesystem.
        policy = replace(template.safety_policy, warning_free_bytes=2 * 1024**3,
                         critical_free_bytes=1024**3, warning_projected_exhaustion_hours=4,
                         critical_projected_exhaustion_hours=2, policy_hash="")
        template = replace(template, safety_policy=policy, manifest_hash="")
    manifest = replace(template, manifest_hash="", enrollments=rows)
    symbols = {r.instrument_id: r.product_contract.provider_product_id for r in rows}
    monkeypatch.setattr(market_structure_service, "get_instrument_record", lambda i: {
        "symbol": symbols[i],
        "metadata": {"instrument_fields": {"tick_size": "0.01", "qty_step": "1"}},
    })
    definition = service.apply_stream_enrollment_manifest(manifest=manifest)["definitions"][0]
    return SimpleNamespace(repo=repo, service=service, manifest=manifest, definition=definition,
                           source=row, projection=collector.CoinbaseLevel2BookProjectionAdapter(),
                           runtime=collector.ContinuousStreamRuntime(repository=repo), states={})


def _cold(storage, store):
    with storage.database.session() as session:
        identity = session.scalar(text("""
            SELECT (pg_control_system()).system_identifier::text || '/' || oid::text
            FROM pg_database WHERE datname=current_database()
        """))
        _configure_fixture_catalog(session.connection(), identity, store.root)
        prepare_cold_dependency_bindings(session.connection())
        session.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                        {"layout": COLD_HISTORY_LAYOUT_VERSION})


def _review(claim, generation):
    return BookDeliveryRelease(
        review_id="isolated-review", manifest_hash=claim.config["manifest_hash"],
        definition_id=claim.definition_id, definition_generation=claim.definition_generation,
        control_generation=generation, session_id=claim.session_id, lease_generation=claim.lease_generation,
        series_id=claim.series_id, bbo_series_id=claim.config["bbo_series_id"],
        depth_series_id=claim.config["depth_series_id"],
        response_feature_series_id=claim.config["response_feature_series_id"],
    )


@pytest.mark.parametrize("delivery", ["source_only", "retained"])
def test_operator_cannot_target_recovery_even_when_the_previous_lease_number_repeats(storage, monkeypatch, delivery):
    from datetime import UTC, datetime

    f = _enroll(storage, monkeypatch)
    options = dict(definition_id=f.definition["id"], owner_id="fixture", lease_seconds=600)
    prior = f.repo.claim_stream(**options, bounded=False)
    release = replace(_review(prior, f.definition["control_generation"]), delivery=delivery)
    f.repo.append_session_event(prior, event_ordinal=0, connection_epoch=0,
                                event_type="subscription_sent", occurred_at=datetime.now(UTC))
    with pytest.raises(RuntimeError, match="requires_authoritative_cold"):
        f.repo.check_book_handoff(release, prior.config, current_owner=prior.owner_id)
    f.repo.release(prior)
    resumed = f.repo.claim_stream(**options, bounded=True, resume_session_id=prior.session_id)
    assert resumed.lease_generation == prior.lease_generation
    f.repo.append_session_event(resumed, event_ordinal=1, connection_epoch=0,
                                event_type="collector_restart_recovery_started", occurred_at=datetime.now(UTC))
    with pytest.raises(RuntimeError, match="book_handoff_session_mismatch"):
        f.repo.check_book_handoff(release, resumed.config, current_owner=resumed.owner_id)


def test_retained_delivery_preserves_outputs_and_requires_legacy_fence(storage, tmp_path, monkeypatch):
    from market_data.book_certification import book_contract, unpack_book_contract
    from portal.backend.service.market.collector_supervisor import CoinbaseLevel2CollectorAdapter

    f = _enroll(storage, monkeypatch)
    claim = f.repo.claim_stream(definition_id=f.definition["id"], owner_id="book-fixture",
                                lease_seconds=600, bounded=False)
    old = _review(claim, f.definition["control_generation"])
    legacy = old.successor_config(claim.config)
    # Preserve the exact declaration frozen into existing source-only segments.
    assert legacy["book_delivery_release"] == {k: v for k, v in asdict(old).items() if k != "delivery"}
    assert BookDeliveryRelease.active_for(legacy) == old
    with pytest.raises(ValueError, match="book_delivery_release_invalid"):
        replace(old, delivery="automatic")
    review = replace(old, delivery="retained")
    assert review.releases(claim)
    assert not review.releases(replace(claim, segmented_book=True))
    assert not review.releases(replace(claim, session_id="mss_" + "b"*32))
    candidate = review.successor_config(claim.config)
    assert candidate == {**claim.config, "book_delivery_release": asdict(review)}
    assert len(candidate["output_series"]) == 4
    assert review.successor_config(candidate, installed=True) == candidate
    with pytest.raises(ValueError, match="commitments_unresolved"):
        review.successor_config(legacy, installed=True)
    with pytest.raises(ValueError, match="commitments_unresolved"):
        old.successor_config(candidate, installed=True)
    with pytest.raises(ValueError, match="commitments_unresolved"):
        review.successor_config(dict(candidate, output_series=candidate["output_series"][:1]), installed=True)

    successor = replace(claim, segmented_book=True, session_id="mss_" + "a" * 32,
                        definition_generation=claim.definition_generation + 1, config=candidate)
    contract = book_contract(successor)
    assert contract["delivery"] == "retained"
    assert contract["config"]["book_delivery_release"] == asdict(review)
    assert contract["config"]["trade_series_id"] == claim.config["trade_series_id"]
    assert contract["config"]["flow_feature_series_ids"] == {"1": claim.config["flow_feature_series_ids"]["1"]}
    assert unpack_book_contract(contract) == unpack_book_contract(book_contract(replace(successor, config=legacy)))
    for changed in (dict(contract, delivery="source_only"), dict(contract, series_id=999999),
                    dict(contract, definition_generation=old.definition_generation)):
        with pytest.raises(ValueError, match="delivery_mismatch"):
            unpack_book_contract(changed)
    with pytest.raises(ValueError, match="response_inputs_missing"):
        book_contract(replace(successor, config=dict(candidate, flow_feature_series_ids={})))

    with pytest.raises(RuntimeError, match="requires_authoritative_cold"):
        f.repo.check_book_handoff(review, claim.config)
    with pytest.raises(ValueError, match="predecessor_required"):
        f.repo.handoff_closed_book(claim, completion_id="none", release=replace(review, lease_generation=99),
                                   spool_root=tmp_path, lease_seconds=600)
    with storage.database.session() as session:
        with pytest.raises(RuntimeError, match="requires_reconciliation"):
            book_segments.bind_session(session, claim=successor, contract=contract)
        assert not session.scalar(text("SELECT count(*) FROM market.book_segment_sessions"))
    current, = f.repo.list_stream_definitions(definition_id=claim.definition_id)
    assert current["config"] == claim.config and current["generation"] == claim.definition_generation
    assert current["lease_current"] and current["lease_generation"] == claim.lease_generation

    adapter = CoinbaseLevel2CollectorAdapter(f.runtime)
    assert not adapter.registration_errors(dict(current, config=candidate))
    changed = dict(candidate, output_series=candidate["output_series"][:1])
    assert "config_invalid:book_delivery_release" in adapter.registration_errors(dict(current, config=changed))


def _closed_legacy(storage, tmp_path, monkeypatch):
    f = _enroll(storage, monkeypatch)
    assert f.repo.retained_book_definitions() == ()
    prior = f.claim = f.repo.claim_stream(definition_id=f.definition["id"], owner_id="book-fixture",
                                          lease_seconds=600, bounded=False)
    f.writer = collector._SessionEventWriter(f.repo, prior)
    f.store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
    with storage.database.session() as tx:
        closing = tx.scalar(text("SELECT id FROM market.stream_session_events "
                                 "WHERE event_type='book_segment_canonicalized'"))
    (tmp_path/"spool").mkdir(exist_ok=True)
    _cold(storage, f.store)
    assert f.repo.retained_book_definitions() == ()
    return f, closing


@pytest.mark.parametrize("delivery", ["source_only", "retained"])
def test_halt_fences_fresh_managed_ownership(storage, tmp_path, monkeypatch, delivery):
    from sqlalchemy.exc import DBAPIError
    from tests.test_market_data.test_retained_step_db import _policy

    f, closing = _closed_legacy(storage, tmp_path, monkeypatch)
    prior = f.claim
    review = replace(_review(prior, f.definition["control_generation"]), delivery=delivery)
    if delivery == "retained":
        settings, _ = _policy(storage, tmp_path, monkeypatch)
        settings.storage = StorageSettings(maintenance_owner="dedicated", archive_shared_group_id=70)

    def switch():
        return f.repo.handoff_closed_book(prior, completion_id=closing, spool_root=tmp_path/"spool",
                                          lease_seconds=600, release=review)

    def latch(key, scope, target, event="halted", **evidence):
        return f.repo.record_safety_event(
            request_id=key, scope_type=scope, scope_id=target, event_type=event,
            severity="operator", actor_id="fixture", reason=key, policy_hash="a"*64, evidence=evidence,
        )

    # A committed unrelated halt must not exclude this stream.
    latch("other-stream", "stream", "other")
    latch("other-fleet", "fleet", "other")
    f.repo.check_book_handoff(review, prior.config)
    for scope, target in (("global", "*"), ("fleet", prior.config["fleet_id"]), ("stream", prior.definition_id)):
        halted = latch(scope, scope, target)
        with pytest.raises(MarketStructureOwnershipError, match="handoff_safety_halt"):
            switch()
        with pytest.raises(MarketStructureOwnershipError, match="handoff_safety_halt"):
            f.repo.check_book_handoff(review, prior.config)
        f.repo.heartbeat(prior, lease_seconds=600)
        assert f.repo.latest_book_session(definition_id=prior.definition_id) is None
        latch("ack-" + scope, scope, target, "acknowledged", halt_event_id=halted["id"])
        assert latch(scope, scope, target)["id"] == halted["id"]  # Replay cannot relatch.

    # A writer can be creating the first row for a scope. Never wait for
    # that transaction with the definition, lease and series already held.
    with storage.database.session() as writer:
        writer.execute(text("LOCK TABLE market.collector_safety_state IN ROW EXCLUSIVE MODE"))
        with pytest.raises(DBAPIError) as busy:
            switch()
        assert busy.value.orig.pgcode == "55P03"
    f.repo.heartbeat(prior, lease_seconds=600)
    successor = switch()
    assert successor.segmented_book and successor.lease_generation == prior.lease_generation + 1

    # Recovery may still finish the old spool, but no later session may start.
    from tests.test_market_data.test_continuous_l2_prefix_recovery_db import _segment
    spool = tmp_path / "spool"
    segment, _, _ = _segment(f, claim=successor, root=spool, segment_ordinal=0, entries=[SNAPSHOT, UPDATE])
    f.repo.release(successor)
    latch("restart", "stream", prior.definition_id)
    current, = f.repo.list_stream_definitions(definition_id=prior.definition_id)
    f.runtime._recover_orphaned_spools_sync(
        definition=current, owner_id="restart", lease_seconds=600, spool_root=spool,
        object_store=f.store, temporary_root=tmp_path / "stage", projection=f.projection,
    )
    assert not segment.sealed_path.exists()
    with pytest.raises(MarketStructureOwnershipError, match="handoff_safety_halt"):
        f.repo.claim_stream(definition_id=prior.definition_id, owner_id="restart", lease_seconds=600,
                            bounded=False, segment_source_only=True, predecessor=successor.session_id)
    assert f.repo.latest_book_session(definition_id=prior.definition_id)["session_id"] == successor.session_id


def test_worker_scope_requires_a_committed_retained_handoff(storage, tmp_path, monkeypatch):
    f, closing = _closed_legacy(storage, tmp_path, monkeypatch)
    prior = f.claim
    review = replace(_review(prior, f.definition["control_generation"]), delivery="retained")
    from core import settings as runtime
    from portal.backend.db.storage_target_models import StoragePolicyRecord
    from tests.test_market_data.test_retained_step_db import _policy

    settings = SimpleNamespace(storage=StorageSettings(maintenance_owner="dedicated", archive_shared_group_id=70))
    with monkeypatch.context() as patch:
        patch.setattr(runtime, "get_settings", lambda: settings)
        with pytest.raises(ValueError, match="retained_movement_required"):
            f.repo.check_book_handoff(review, prior.config)
    settings, saved = _policy(storage, tmp_path, monkeypatch)
    settings.storage = StorageSettings(maintenance_owner="dedicated", archive_shared_group_id=70)
    f.repo.check_book_handoff(review, prior.config)
    with storage.database.session() as tx:
        tx.get(StoragePolicyRecord, 1).policy = replace(saved, movement_enabled=False).to_dict()
    with pytest.raises(ValueError, match="retained_movement_required"):
        f.repo.handoff_closed_book(prior, completion_id=closing, spool_root=tmp_path/"spool",
                                   lease_seconds=600, release=review)
    f.repo.heartbeat(prior, lease_seconds=600)
    with storage.database.session() as tx:
        tx.get(StoragePolicyRecord, 1).policy = saved.to_dict()
    with pytest.raises(ValueError, match="series_scope_mismatch"):
        f.repo.check_book_handoff(review, dict(prior.config, trade_series_id=prior.series_id))
    with pytest.raises(ValueError, match="response_inputs_missing"):
        f.repo.check_book_handoff(review, dict(prior.config, flow_feature_series_ids={}))
    # Even if the storage layout changes after preflight, nothing can switch.
    with storage.database.session() as tx:
        tx.execute(text("ALTER TABLE market.book_quote_decisions RENAME TO withheld_decisions"))
    with pytest.raises(RuntimeError, match="quote_placement_required"):
        f.repo.check_book_handoff(review, prior.config)
    with pytest.raises(RuntimeError, match="quote_placement_required"):
        f.repo.handoff_closed_book(prior, completion_id=closing, spool_root=tmp_path/"spool",
                                   lease_seconds=600, release=review)
    f.repo.heartbeat(prior, lease_seconds=600)
    assert f.repo.retained_book_definitions() == ()
    with storage.database.session() as tx:
        tx.execute(text("ALTER TABLE market.withheld_decisions RENAME TO book_quote_decisions"))
    f.repo.handoff_closed_book(prior, completion_id=closing, spool_root=tmp_path/"spool",
                               lease_seconds=600, release=review)
    assert f.repo.retained_book_definitions() == (prior.definition_id,)
    with storage.database.session() as tx:
        tx.execute(text("UPDATE market.stream_definitions SET desired_state='paused', "
                        "control_generation=control_generation+1 WHERE id=:d"), {"d": prior.definition_id})
    assert f.repo.retained_book_definitions() == (prior.definition_id,)


def test_closed_legacy_source_fenced_once(storage, tmp_path, monkeypatch):
    f = _enroll(storage, monkeypatch)
    f.claim = f.repo.claim_stream(definition_id=f.definition["id"], owner_id="book-fixture",
                                  lease_seconds=600, bounded=False)
    f.writer = collector._SessionEventWriter(f.repo, f.claim)
    f.store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    release = _review(f.claim, f.definition["control_generation"])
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
    (tmp_path/"spool").mkdir(exist_ok=True)
    _cold(storage, f.store)
    with pytest.raises(MarketStructureOwnershipError, match="control_changed"):
        f.repo.handoff_closed_book(prior, completion_id=closing, spool_root=tmp_path/"spool", lease_seconds=600,
                                   release=replace(release, control_generation=release.control_generation + 1))
    with pytest.raises(ValueError, match="commitments_unresolved"):
        release.successor_config(dict(prior.config, output_series=prior.config["output_series"][:2]))
    with pytest.raises(ValueError, match="commitments_unresolved"):
        release.successor_config(dict(prior.config, output_series=[]))

    def switch(eid):
        return f.repo.handoff_closed_book(prior, completion_id=eid, release=release, spool_root=tmp_path/"spool",
                                          lease_seconds=600)
    with pytest.raises(RuntimeError, match="terminal_mismatch"):
        switch("wrong")
    # An unacknowledged predecessor cannot be made invisible by a new owner.
    spool = tmp_path/"spool"/prior.definition_id
    spool.mkdir(exist_ok=True, parents=True)
    hidden = spool / "prior-session" / "epoch=0"
    hidden.mkdir(parents=True)
    pending = hidden / "unacknowledged.sealed"
    pending.write_bytes(b"fixture")
    scandir = os.scandir

    def deny_epoch(path):
        if str(path) == str(hidden):
            raise PermissionError(str(hidden))
        return scandir(path)

    with monkeypatch.context() as m:
        m.setattr(os, "scandir", deny_epoch)
        with pytest.raises(PermissionError, match="epoch=0"):
            switch(closing)
    f.repo.heartbeat(prior, lease_seconds=600)
    assert pending.read_bytes() == b"fixture"
    with pytest.raises(RuntimeError, match="pending_spool"):
        switch(closing)
    pending.rename(tmp_path/"withheld-fixture")
    f.claim = switch(closing)
    assert f.claim.segmented_book and prior.session_id != f.claim.session_id
    assert f.repo.retained_book_definitions() == ()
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
    from portal.backend.service.storage.repos import collector_operations as ops
    from portal.backend.service.market.collector_operations_service import CollectorOperationsService
    from market_data.collector_operations import CollectorKind
    monkeypatch.setattr(ops, "db", storage.database)
    monkeypatch.setattr(ops, "canonical_fact_storage_repository", reader)
    operations = ops.PostgresCollectorOperationsRepository()
    assert len({r.fact_version_id for r in result}) == 4
    assert len([r for r in result if r.fact_version_id.startswith("l2p1_")]) == 2
    with storage.database.session() as session:
        assert session.scalar(text("SELECT legacy_completion_id FROM market.book_segment_sessions")) == closing

    def old_tape():
        return f.service.replay_book_session(definition_id=prior.definition_id, session_id=prior.session_id,
                                             storage_root=tmp_path, execution_instrument_id="storage-fixture")
    tape = old_tape()

    def operational_projection():
        ids = [f.claim.series_id, f.claim.series_id]
        ordered = sorted(result, key=lambda r: (r.fact.accepted_at, r.market_commit_seq), reverse=True)
        latest = operations.recent_facts(series_ids=ids, limit=4)
        assert [row["id"] for row in latest] == [r.fact_version_id for r in ordered]
        assert operations.recent_facts(series_ids=ids, limit=1) == latest[:1]
        assert all(row["instrument_id"] == "storage-fixture" for row in latest)
        telemetry = operations.fact_series_telemetry(series_ids=ids)[f.claim.series_id]
        assert telemetry["last_accepted_at"] == ordered[0].fact.accepted_at.isoformat()
        assert telemetry["last_observation_time"] == max(r.fact.observation_time for r in result).isoformat()
        assert telemetry["accepted_last_minute"] == telemetry["accepted_last_five_minutes"] == 4
        definition = f.repo.list_stream_definitions(definition_id=prior.definition_id)[0]
        service = CollectorOperationsService()
        assert not service._continuous_registration(definition)[1]
        assert service._fact_schemas(definition, CollectorKind.CONTINUOUS_STREAM) == prior.config["output_series"][:1]
        assert not service._continuous_registration(f.definition)[1]
        missing = dict(definition["config"])
        missing.pop("book_delivery_release")
        assert "config_mismatch:output_series" in service._continuous_registration(
            dict(definition, config=missing))[1]
        malformed = dict(definition["config"], output_series=prior.config["output_series"])
        assert "config_invalid:book_delivery_release" in service._continuous_registration(
            dict(definition, config=malformed))[1]
        return latest, telemetry

    def combined_windows():
        from portal.backend.service.storage.repos.fact_dependencies import (
            CanonicalSourceByteBudgetExceeded, resolve_causal_window_revisions,
        )
        common = dict(root_id="full", fact_type="market.l2_book", instrument_id="storage-fixture",
                      series_id=prior.series_id, source_id=None, include_end=True,
                      range_start=min(r.fact.observation_time for r in result),
                      range_end=max(r.fact.observation_time for r in result),
                      root_commit=max(r.market_commit_seq for r in result),
                      known_at=max(r.fact.known_at for r in result))
        old = dict(common, root_id="prior", root_commit=max(r.market_commit_seq for r in original))
        options = dict(requests=[common, old], reader=reader, max_logical_bytes=64*1024**2)
        with storage.database.session() as session:
            found, selected = resolve_causal_window_revisions(session, **options, max_rows=6)
            assert set(found) == {r.fact_version_id for r in result}
            assert selected["full"] == sorted(found, key=lambda key: found[key]["observation_key"])
            assert set(selected["prior"]) == {r.fact_version_id for r in original}
            with pytest.raises(RuntimeError, match="canonical_window_.*budget"):
                resolve_causal_window_revisions(session, **options, max_rows=5)
            managed_bytes = session.scalar(text("SELECT sum(logical_byte_count) FROM market.book_segments"))
            with pytest.raises(CanonicalSourceByteBudgetExceeded):
                resolve_causal_window_revisions(
                    session, **dict(options, max_logical_bytes=managed_bytes), max_rows=6)
            return selected

    before_windows = combined_windows()
    before_retirement = operational_projection()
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
    assert operational_projection() == before_retirement
    assert combined_windows() == before_windows
    with monkeypatch.context() as patch:
        # The one managed segment and legacy page share a single allowance.
        patch.setattr(ops, "_COLD_COLLECTOR_MAX_PAGES", 1)
        with pytest.raises(RuntimeError, match="collector_cold_fact_budget_exceeded"):
            operations.recent_facts(series_ids=[prior.series_id], limit=4)
    assert reopen(old_frozen, old_ids) == old_rows
    assert freeze(old_ids).dataset_hash == old_frozen.dataset_hash
    assert old_tape() == tape


@pytest.mark.parametrize("delivery", ["source_only", "retained"])
@pytest.mark.parametrize("fail_close", [False, True])
def test_live_supervisor_handoff_resync_and_restart(storage, tmp_path, monkeypatch, fail_close, delivery):
    """Real scheduler, spool and release on fixture storage with a synthetic transport."""
    import asyncio
    from datetime import UTC, datetime
    import json
    from data_providers.streams.contracts import ProviderRawMessage
    from portal.backend.service.market import collector_supervisor as svc
    from portal.backend.service.storage.repos import collector_operations

    f = _enroll(storage, monkeypatch, tiny=True)
    monkeypatch.setattr(collector_operations, "db", storage.database)
    monkeypatch.setattr(svc, "DEFAULT_STORAGE_ROOT", tmp_path)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: store,
                                                     read_cache_factory=lambda: None)
    for module in (market_structure, market_data):
        monkeypatch.setattr(module, "canonical_fact_storage_repository", reader)
    _cold(storage, store)
    if delivery == "retained":
        from tests.test_market_data.test_retained_step_db import _policy
        settings, _ = _policy(storage, tmp_path, monkeypatch)
        settings.storage = StorageSettings(maintenance_owner="dedicated", archive_shared_group_id=70)

    claims = []
    siblings = []
    primary_active = asyncio.Event()
    sibling_active = asyncio.Event()
    switched = asyncio.Event()
    connects = []
    released = asyncio.Event()
    finished = asyncio.Event()

    class Socket:
        epoch = -1
        def __init__(self, claim):
            self.claim = claim
            self.primary = claim.definition_id == f.definition["id"]
            if self.primary:
                claims.append(claim)
                if claim.segmented_book:
                    switched.set()
            else:
                siblings.append(claim)

        async def connect(self):
            self.epoch += 1
            if self.primary:
                connects.append((self.claim.session_id, self.epoch))
            return self.epoch

        async def subscribe(self, _subscriptions):
            pass

        async def close(self):
            if fail_close and self.primary:
                finished.set()
                raise OSError("fixture_transport_close_failed")

        async def raw_messages(self):
            if self.primary:
                primary_active.set()
            first_managed = self.claim.segmented_book and len(claims) == 2 and self.epoch == 0
            plan = ("heartbeat", "heartbeat", "snapshot", "erase", "heartbeat", "heartbeat",
                    "heartbeat") if first_managed else ("snapshot", "update")
            opened = datetime.now(UTC) - timedelta(seconds=3)
            for ordinal, kind in enumerate(plan, 1):
                if not self.claim.segmented_book and ordinal == 2:
                    if self.primary:
                        await released.wait()
                    else:
                        sibling_active.set()
                        await switched.wait()
                if first_managed and ordinal > 2:
                    # The fake socket waits for durable decisions on earlier
                    # rotated spans while leaving one receive in flight.
                    while True:
                        with storage.database.session() as session:
                            count = session.scalar(text(
                                "SELECT count(*) FROM market.book_segments WHERE session_id=:sid"
                            ), {"sid": self.claim.session_id})
                        if count >= ordinal - 2:
                            break
                        await asyncio.sleep(0.02)
                    await asyncio.sleep(0.1)
                ts = (opened + timedelta(milliseconds=ordinal * 100)).isoformat()
                if kind == "heartbeat":
                    frame = dict(channel="heartbeats", sequence_num=ordinal-1,
                                 events=[dict(current_time=ts, heartbeat_counter=str(ordinal))])
                else:
                    frame = dict(channel="l2_data", sequence_num=ordinal-1, events=[dict(
                        type="snapshot" if kind == "snapshot" else "update",
                        product_id=self.claim.provider_product_id,
                        updates=[dict(side=side, price_level=price, event_time=ts,
                                      new_quantity="0" if kind == "erase" else str(ordinal))
                                 for side, price in (("bid", "100"), ("offer", "101"))],
                    )])
                frame["timestamp"] = ts
                yield ProviderRawMessage.build(
                    provider=self.claim.provider, venue=self.claim.venue, stream_session_id=self.claim.session_id,
                    connection_epoch=self.epoch, receive_ordinal=ordinal, received_at=ts,
                    raw_frame=json.dumps(frame))
            if self.claim.segmented_book and not first_managed:
                finished.set()
            await asyncio.Event().wait()

    class Runtime(collector.ContinuousStreamRuntime):
        async def run(self, **kwargs):
            return await super().run(**kwargs, storage_root=tmp_path)

    async def run(restart=False):
        adapter = svc.CoinbaseLevel2CollectorAdapter(Runtime(repository=f.repo))
        monkeypatch.setattr(adapter.transport, "create_stream", Socket)
        supervisor = svc.ContinuousCollectorSupervisor(
            owner_id="fixture", repository=f.repo, registry=svc.CollectorAdapterRegistry([adapter]),
            poll_seconds=0.25)
        task = asyncio.create_task(supervisor._run())
        try:
            if not restart:
                await primary_active.wait()
                while not claims or not supervisor.snapshot()["tasks"] or not sibling_active.is_set():
                    await asyncio.sleep(0.02)
                approval = replace(_review(claims[0], f.definition["control_generation"]), delivery=delivery)
                for key in ("definition_generation", "control_generation", "lease_generation"):
                    with pytest.raises(RuntimeError, match="inactive_or_stale"):
                        supervisor.request_book_handoff(replace(approval, **{key: getattr(approval, key) + 1}))
                with pytest.raises(ValueError, match="commitments_unresolved"):
                    supervisor.request_book_handoff(replace(approval, bbo_series_id=999999))
                if delivery == "retained":
                    dedicated = settings.storage
                    for unsupported in (StorageSettings(), StorageSettings(maintenance_owner="dedicated")):
                        settings.storage = unsupported
                        with pytest.raises(ValueError, match="retained_dedicated_worker_required"):
                            supervisor.request_book_handoff(approval)
                        assert adapter._take_book_release(claims[0]) is None
                    settings.storage = dedicated
                from tests.test_market_data.test_retained_book_handoff import _local_input, _packet, _publish

                requests = _local_input(tmp_path, monkeypatch)

                def submit(review=approval, *, changed=None):
                    requests.poll(supervisor, stopping=lambda: False, max_age=30)
                    assert requests.challenge is not None
                    config = claims[0].config
                    packet = _packet(requests, supervisor, review,
                        config["trade_series_id"], config["flow_feature_series_ids"]["1"])
                    _publish(requests, packet | (changed or {}))
                    requests.poll(supervisor, stopping=lambda: False, max_age=30)

                submit(replace(approval, session_id="mss_" + "c"*32))
                assert requests.pending is None and adapter._pending_release is None
                assert len(claims) == 1 and not switched.is_set()
                for key in ("trade_series_id", "flow_1s_series_id"):
                    submit(changed={key: 999999})
                    assert requests.pending is None and adapter._pending_release is None
                submit()
                assert requests.pending == approval
                released.set()
            await finished.wait()
            if not restart and not fail_close:
                while supervisor.active_book_deliveries().get(approval.definition_id) != approval.declaration():
                    await asyncio.sleep(0.02)
                requests.poll(supervisor, stopping=lambda: False, max_age=30)
                assert requests.pending is None and requests.challenge is not None  # The sibling remains legacy.
        finally:
            supervisor._request_stop(30)
            await task
        if fail_close:
            assert supervisor.snapshot()["state"] == "failed", supervisor.snapshot()
            assert "fixture_transport_close_failed" in supervisor.snapshot()["errors"][f.definition["id"]]
        else:
            assert supervisor.snapshot()["state"] == "stopped", supervisor.snapshot()

    asyncio.run(asyncio.wait_for(run(), timeout=30))
    if fail_close:
        from market_data.archive import discover_spool_segments
        assert len(claims) == 1 and not claims[0].segmented_book
        assert discover_spool_segments(tmp_path / "spool", definition_id=f.definition["id"])
        assert f.repo.latest_book_session(definition_id=f.definition["id"]) is None
        assert f.repo.list_stream_definitions(definition_id=f.definition["id"])[0]["config"] == f.definition["config"]
        return
    assert len(siblings) == 1 and not siblings[0].segmented_book
    assert f.repo.list_session_manifests(definition_id=siblings[0].definition_id,
                                         session_id=siblings[0].session_id)[-1]["last_receive_ordinal"] == 2
    prior, current = claims
    assert not prior.segmented_book and current.segmented_book
    assert current.lease_generation == prior.lease_generation + 1
    assert current.definition_generation == prior.definition_generation + 1
    assert connects == [(prior.session_id, 0), (current.session_id, 0), (current.session_id, 1)]
    expected = prior.config["output_series"]
    assert current.config["output_series"] == (expected if delivery == "retained" else expected[:1])
    assert f.repo.retained_book_definitions() == ((prior.definition_id,) if delivery == "retained" else ())
    with storage.database.session() as session:
        old = session.scalar(text("""
            SELECT count(*) FROM market.fact_versions WHERE series_id IN (:bbo, :depth)
        """), {"bbo": prior.config["bbo_series_id"], "depth": prior.config["depth_series_id"]})
        assert old > 0
        assert session.scalar(text("""
            SELECT count(*) FROM market.stream_session_events
            WHERE session_id=:sid AND reason='projection_resync_required'
        """), {"sid": current.session_id}) == 1
        assert len(list(book_segments.session_records(session, session_id=current.session_id))) >= 3
    # Reapplying the same base manifest preserves either exact declaration.
    definition = f.service.apply_stream_enrollment_manifest(manifest=f.manifest)["definitions"][0]
    assert definition["config"] == current.config
    finished = asyncio.Event()
    asyncio.run(asyncio.wait_for(run(restart=True), timeout=30))
    assert len(claims) == 3 and claims[-1].segmented_book
    with storage.database.session() as session:
        assert session.scalar(text(
            "SELECT predecessor FROM market.book_segment_sessions WHERE session_id=:id"
        ), {"id": claims[-1].session_id}) == current.session_id
        assert not session.scalar(text("SELECT EXISTS (SELECT FROM market.stream_lease_state)"))
    if delivery == "retained":
        _start_dedicated_worker(storage, tmp_path, monkeypatch, f, current, claims[-1], settings)


def _start_dedicated_worker(storage, root, monkeypatch, f, current, successor, settings):
    """Cold startup discovers both owners. No release or delivery callback is substituted."""
    from concurrent.futures import ThreadPoolExecutor
    import json
    import os
    from threading import Event
    from time import monotonic, sleep
    from portal.backend.service.async_jobs import repository as jobs
    from portal.backend.service.storage.repos import market_collection
    from tests.test_market_data.test_retained_step_db import _counts
    from tests.test_storage_maintenance_runtime import configuration

    segments, certificates, pins, receipts = _counts(storage)
    assert segments > 1 and certificates == pins == receipts == 0
    policy = settings.market_data_lifecycle
    settings.market_data_lifecycle = replace(
        policy, interval_seconds=60, archive_compaction_enabled=False, archive_expiration_enabled=False,
        canonical_retention=replace(policy.canonical_retention, execution_statement_timeout_ms=60_000,
                                    max_run_seconds=600))
    config = configuration()
    config["schema_version"] = "qt.storage_maintenance_limits.v2"
    # Recovery is disabled by this disposable database's saved policy.
    config["recovery"]["incremental"] = {
        **{key: str(root/key) for key in ("pgbackrest", "restic", "pg_path", "pg_socket_path",
                                           "database_key_path", "archive_key_path")}, "max_chain_backups": 30}
    limits = root/"limits.json"
    limits.write_text(json.dumps(config))
    settings.storage = replace(settings.storage, maintenance_limits_path=str(limits))
    settings.workers = SimpleNamespace(collectors=SimpleNamespace(db_wait_timeout_seconds=1))
    for mod in (worker, market_collection, jobs, market_lifecycle):
        monkeypatch.setattr(mod, "db", storage.database)
    monkeypatch.setattr(worker, "DEFAULT_STORAGE_ROOT", root)
    monkeypatch.setattr(worker, "os", SimpleNamespace(geteuid=lambda: 70, getpid=os.getpid))
    monkeypatch.setattr(worker, "require_configured_archive_mount", lambda: None)
    monkeypatch.setattr(worker, "require_configured_working_mount", lambda: None)
    monkeypatch.setattr(worker, "_HEARTBEAT_SECONDS", 0.05)
    # Stop once the owner has begun delivering. A fresh worker must use the
    # existing pins, discover both sessions and finish every original spool.
    def completed_spools():
        with storage.database.session() as tx:
            return tx.scalar(text("SELECT count(DISTINCT manifest_id) "
                                  "FROM market.book_quote_decisions WHERE completed"))

    for minimum in (1, segments):
        stop = Event()
        with ThreadPoolExecutor(max_workers=1) as pool:
            task = pool.submit(worker.run, settings=settings, stop=stop)
            try:
                deadline = monotonic() + 15
                while not task.done() and monotonic() < deadline and completed_spools() < minimum:
                    sleep(0.05)
            finally:
                stop.set()
            assert task.result(timeout=5) == 0
            completed = completed_spools()
            if minimum == 1:
                assert 0 < completed < segments
            else:
                assert completed == segments
            print("retained worker stop", completed, "of", segments)
    with storage.database.session() as tx:
        records = tx.execute(text("""
            SELECT session_id, ordinal, r.evidence FROM market.book_quote_decisions p
            JOIN market.book_quote_decisions r USING (session_id, ordinal, manifest_id)
            WHERE NOT p.completed AND r.completed ORDER BY r.recorded_at
        """)).all()
        print("retained receipts", len(records), "output versions", sum(len(r.evidence["versions"]) for r in records))
        assert tx.scalar(text("SELECT state FROM market.collector_worker_state "
                              "WHERE worker_role='market_storage_maintenance'")) == "stopped"
    assert _counts(storage) == (segments, segments, len(records), len(records))
    assert {r.session_id for r in records if r.evidence["versions"]} == {current.session_id, successor.session_id}
    for row in records:
        assert f.service.retain_book_quotes(session_id=row.session_id, ordinal=row.ordinal,
                                             storage_root=root) == row.evidence
