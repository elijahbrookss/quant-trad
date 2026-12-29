from __future__ import annotations

import gzip
import json
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from threading import Barrier
from time import monotonic, sleep

import pytest
from sqlalchemy import text

from data_providers.streams.coinbase import CoinbaseMessageParser
from data_providers.streams.contracts import ProviderRawMessage
from market_data.archive import (
    DurableRawSpoolSegment,
    FilesystemRawArchiveObjectStore,
    publish_compacted_raw_archives,
    publish_spool_archive,
)
from market_data.book_archive import publish_book_checkpoint
from market_data.canonical_adapters import (
    canonicalize_l2_snapshot, canonicalize_market_trade, canonicalize_trade_flow,
)
from market_data.contracts import DatasetSeriesRequest, SourceIdentity
from market_data.market_state import (
    BBO_FACT_TYPE,
    BBO_FACT_VERSION,
    DEPTH_FACT_TYPE,
    DEPTH_FACT_VERSION,
    TRADE_FLOW_FEATURE_FACT_TYPE,
    TRADE_FLOW_FEATURE_FACT_VERSION,
    MarketStateValuationContract,
    derive_book_features,
    derive_trade_flow_feature,
)
from market_data.normalization import (
    NormalizationFormula,
    NormalizationSpec,
)
from market_data.order_book import (
    BookLifecycle,
    L2_BOOK_FACT_VERSION,
    L2ProductContract,
    Level2BookReconstructor,
    translate_coinbase_l2_event,
)
from market_data.structure import (
    ArchiveStatus,
    CoverageStatus,
    MARKET_TRADE_FACT_TYPE,
    MARKET_TRADE_FACT_VERSION,
    OrderingAssurance,
    ProductContract,
    RawStreamRecord,
    TradeCoverageIntervalVersion,
    aggregate_trade_bucket,
    bucket_start_for,
    build_trade_coverage_interval_id,
    translate_coinbase_market_trade,
)
from portal.backend.db import InstrumentRecord, db
from portal.backend.service.market.normalization_service import market_normalization_service
from portal.backend.service.storage.repos.collector_operations import collector_operations_repository
from portal.backend.service.storage.repos.market_data import market_data_repo
from portal.backend.service.storage.repos.normalization import (
    normalization_repository,
)
from portal.backend.service.storage.repos.market_structure import (
    MarketStructureOwnershipError,
    market_structure_repository,
)


pytestmark = pytest.mark.db

FIXTURE_PATH = (
    Path(__file__).parents[1]
    / "fixtures/providers/coinbase/market_structure_phase0/raw_frames.json.gz"
)

LEGACY_FACT_TABLES = (
    "market.candle_versions",
    "market.open_interest_versions",
    "market.funding_rate_versions",
    "market.numeric_fact_versions",
    "market.market_trade_versions",
    "market.trade_flow_aggregate_versions",
    "market.l2_snapshot_versions",
    "market.l2_snapshot_levels",
    "market.l2_mutation_batches",
    "market.l2_mutations",
    "market.bbo_feature_versions",
    "market.depth_feature_versions",
    "market.trade_flow_feature_versions",
    "market.futures_spot_relationship_versions",
    "market.derivative_state_versions",
    "market.market_response_feature_versions",
    "market.normalized_feature_versions",
)


def _assert_legacy_fact_tables_absent() -> None:
    with db.session() as session:
        present = [
            table_name
            for table_name in LEGACY_FACT_TABLES
            if session.execute(
                text("SELECT to_regclass(:table_name)"),
                {"table_name": table_name},
            ).scalar_one_or_none()
            is not None
        ]
    assert present == []


def _btc_update_frame() -> str:
    with gzip.open(FIXTURE_PATH, "rt", encoding="utf-8") as handle:
        frames = json.load(handle)["frames"]
    for row in frames:
        payload = json.loads(row["raw_frame"])
        if payload.get("channel") != "market_trades":
            continue
        events = payload.get("events") or []
        trades = events[0].get("trades") if events else []
        if (
            events
            and events[0].get("type") == "update"
            and trades
            and trades[0].get("product_id") == "BTC-USD"
        ):
            return row["raw_frame"]
    raise AssertionError("BTC update fixture missing")


def _btc_l2_frames() -> list[str]:
    with gzip.open(FIXTURE_PATH, "rt", encoding="utf-8") as handle:
        frames = json.load(handle)["frames"]
    selected: list[str] = []
    observed_types: set[str] = set()
    for row in frames:
        payload = json.loads(row["raw_frame"])
        if payload.get("channel") != "l2_data":
            continue
        for event in payload.get("events") or []:
            if event.get("product_id") != "BTC-USD":
                continue
            event_type = str(event.get("type") or "")
            if event_type in {"snapshot", "update"} and event_type not in observed_types:
                selected.append(row["raw_frame"])
                observed_types.add(event_type)
                break
        if observed_types == {"snapshot", "update"}:
            return selected
    raise AssertionError("BTC Level 2 snapshot/update fixtures missing")


def test_stream_storage_accepts_future_channels_and_preserves_lifecycle() -> None:
    token = uuid.uuid4().hex
    instrument_id = f"generic-stream-{token[:16]}"
    with db.session() as session:
        session.add(
            InstrumentRecord(
                id=instrument_id,
                datasource="FUTURE_PROVIDER",
                exchange="DIRECT",
                symbol=f"QUOTE-{token[:8].upper()}",
                instrument_type="spot",
                can_short=False,
                short_requires_borrow=False,
                has_funding=False,
                extra_metadata={},
            )
        )
    source_id = market_data_repo.register_source(
        SourceIdentity(
            provider="FUTURE_PROVIDER",
            venue="DIRECT",
            source_kind="stream",
            adapter_version=f"future-quotes-db-test.{token}",
        )
    )
    series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type=MARKET_TRADE_FACT_TYPE,
        timeframe_seconds=None,
        contract_version=MARKET_TRADE_FACT_VERSION,
    )
    with pytest.raises(
        ValueError,
        match="contract_version disagrees with series",
    ):
        market_structure_repository.upsert_stream_definition(
            definition_id=f"mismatched_stream_{token}",
            source_id=source_id,
            series_id=series_id,
            provider="FUTURE_PROVIDER",
            venue="DIRECT",
            provider_product_id="ABC-USD",
            channels=("level2",),
            auth_mode="public",
            contract_version=L2_BOOK_FACT_VERSION,
            max_spool_bytes=1024**3,
            max_segment_bytes=128 * 1024**2,
            enabled=False,
        )
    definition_id = f"generic_stream_{token}"
    market_structure_repository.upsert_stream_definition(
        definition_id=definition_id,
        source_id=source_id,
        series_id=series_id,
        provider="FUTURE_PROVIDER",
        venue="DIRECT",
        provider_product_id="ABC-USD",
        channels=("quotes", "heartbeats"),
        auth_mode="public",
        contract_version=MARKET_TRADE_FACT_VERSION,
        max_spool_bytes=1024**3,
        max_segment_bytes=128 * 1024**2,
        enabled=True,
        config={"revision": 1},
    )
    with db.session() as session:
        session.execute(
            text(
                """
                UPDATE market.stream_definitions
                SET enabled = false,
                    desired_state = 'stopped',
                    control_generation = 4
                WHERE id = :definition_id
                """
            ),
            {"definition_id": definition_id},
        )

    reinstalled = market_structure_repository.upsert_stream_definition(
        definition_id=definition_id,
        source_id=source_id,
        series_id=series_id,
        provider="FUTURE_PROVIDER",
        venue="DIRECT",
        provider_product_id="ABC-USD",
        channels=("quotes", "heartbeats"),
        auth_mode="public",
        contract_version=MARKET_TRADE_FACT_VERSION,
        max_spool_bytes=2 * 1024**3,
        max_segment_bytes=256 * 1024**2,
        enabled=True,
        config={"revision": 2},
    )

    assert tuple(reinstalled["channels"]) == ("quotes", "heartbeats")
    assert reinstalled["enabled"] is False
    assert reinstalled["desired_state"] == "stopped"
    assert int(reinstalled["control_generation"]) == 4
    assert int(reinstalled["max_spool_bytes"]) == 2 * 1024**3
    assert reinstalled["config"] == {"revision": 2}


def test_collector_safety_halt_is_persistent_idempotent_and_acknowledged() -> None:
    token = uuid.uuid4().hex
    request_id = f"safety-halt-{token}"
    halted = market_structure_repository.record_safety_event(
        request_id=request_id,
        scope_type="fleet",
        scope_id=f"fleet-{token}",
        event_type="halted",
        severity="operator",
        actor_id="test",
        reason="database safety latch proof",
        policy_hash="a" * 64,
        evidence={"token": token},
    )
    replayed = market_structure_repository.record_safety_event(
        request_id=request_id,
        scope_type="fleet",
        scope_id=f"fleet-{token}",
        event_type="halted",
        severity="operator",
        actor_id="test",
        reason="database safety latch proof",
        policy_hash="a" * 64,
        evidence={"token": token},
    )

    assert halted["id"] == replayed["id"]
    assert market_structure_repository.active_safety_halts(
        fleet_id=f"fleet-{token}"
    )

    market_structure_repository.record_safety_event(
        request_id=f"safety-ack-{token}",
        scope_type="fleet",
        scope_id=f"fleet-{token}",
        event_type="acknowledged",
        severity="operator",
        actor_id="test",
        reason="condition cleared",
        policy_hash="a" * 64,
        evidence={"halt_event_id": halted["id"]},
    )

    assert not market_structure_repository.active_safety_halts(
        fleet_id=f"fleet-{token}"
    )


@pytest.fixture
def stream_safety_events():
    token = uuid.uuid4().hex
    scope = f"stream-{token}"

    def record(name, event, **evidence):
        return market_structure_repository.record_safety_event(
            request_id=f"{token}-{name}", scope_type="stream", scope_id=scope,
            event_type=event, severity="operator", actor_id="test",
            reason=name, policy_hash="a" * 64, evidence=evidence,
        )

    return scope, record


def test_only_new_safety_events_change_the_current_halt(stream_safety_events) -> None:
    scope, record = stream_safety_events

    def latch():
        with db.session() as session:
            return session.execute(text("""
                SELECT active, halt_event_id, acknowledged_event_id, updated_at
                FROM market.collector_safety_state WHERE scope_type='stream' AND scope_id=:scope
            """), {"scope": scope}).one()

    with pytest.raises(ValueError, match="collector_safety_halt_mismatch"):
        record("missing", "acknowledged", halt_event_id="unknown")
    first = record("first", "halted")
    ack = record("ack", "acknowledged", halt_event_id=first["id"])
    released = latch()
    assert record("first", "halted")["id"] == first["id"]
    assert latch() == released and not released.active

    newer = record("newer", "halted")
    active = latch()
    assert record("ack", "acknowledged", halt_event_id=first["id"])["id"] == ack["id"]
    assert latch() == active and active.active and active.halt_event_id == newer["id"]
    with pytest.raises(ValueError, match="collector_safety_request_conflict"):
        record("ack", "acknowledged", halt_event_id=newer["id"])
    with pytest.raises(ValueError, match="collector_safety_halt_mismatch"):
        record("stale", "acknowledged", halt_event_id=first["id"])
    assert latch() == active
    with db.session() as session:
        assert session.scalar(text("""
            SELECT count(*) FROM market.collector_safety_events WHERE scope_id=:scope
        """), {"scope": scope}) == 3
    assert not record("operator", "acknowledged")["active"]  # Untargeted calls remain valid.


def test_targeted_acknowledgement_cannot_clear_a_concurrent_replacement_halt(stream_safety_events) -> None:
    scope, record = stream_safety_events

    first = record("first", "halted")
    ready = Barrier(2, timeout=5)

    def acknowledge():
        ready.wait()
        try:
            record("ack", "acknowledged", halt_event_id=first["id"])
        except ValueError as exc:
            # The new halt got the row lock first. The stale request must fail.
            assert "collector_safety_halt_mismatch" in str(exc)

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(acknowledge)
        ready.wait()
        newer = record("newer", "halted")
        pending.result(timeout=5)

    active = market_structure_repository.active_safety_halts(definition_id=scope)
    assert any(row["scope_id"] == scope and row["halt_event_id"] == newer["id"] for row in active)


@pytest.fixture
def evidence_stream_id() -> str:
    token = uuid.uuid4().hex
    instrument_id = f"ms-evidence-{token[:20]}"
    with db.session() as session:
        session.add(
            InstrumentRecord(
                id=instrument_id,
                datasource="COINBASE",
                exchange="COINBASE_DIRECT",
                symbol=f"EVIDENCE-{token[:8].upper()}",
                instrument_type="spot",
                can_short=False,
                short_requires_borrow=False,
                has_funding=False,
                extra_metadata={},
            )
        )
    source_id = market_data_repo.register_source(
        SourceIdentity(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            source_kind="stream",
            adapter_version=f"continuous-evidence-db-test.{token}",
        )
    )
    series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type="market.trade",
        timeframe_seconds=None,
        contract_version="market.trade.v1",
    )
    definition_id = f"msevidence_{token}"
    market_structure_repository.upsert_stream_definition(
        definition_id=definition_id,
        source_id=source_id,
        series_id=series_id,
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        provider_product_id="BTC-USD",
        channels=("market_trades", "heartbeats"),
        auth_mode="public",
        contract_version="market.trade.v1",
        max_spool_bytes=1024**3,
        max_segment_bytes=128 * 1024**2,
        config={},
    )
    return definition_id


def _lock_stream_lease(session, claim):
    return session.execute(text("""
        SELECT xmin::text AS version, heartbeat_at, expires_at
        FROM market.stream_lease_state WHERE definition_id=:id FOR UPDATE
    """), {"id": claim.definition_id}).one()


def test_receive_heartbeat_defers_only_for_current_locked_lease(evidence_stream_id):
    repo = market_structure_repository
    claim = repo.claim_stream(
        definition_id=evidence_stream_id, owner_id="receiver", lease_seconds=90, bounded=True,
    )
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            with db.session() as finalizer:
                before = _lock_stream_lease(finalizer, claim)

                def receive(owner):
                    return pool.submit(
                        repo.heartbeat, owner, lease_seconds=90, receive_interval_seconds=10,
                    ).result(timeout=5)

                assert receive(claim) is None
                for stale in (
                    replace(claim, lease_token="stale"),
                    replace(claim, owner_id="another"),
                    replace(claim, lease_generation=claim.lease_generation + 1),
                    replace(claim, definition_generation=claim.definition_generation + 1),
                    replace(claim, config={"changed": True}),
                ):
                    with pytest.raises(MarketStructureOwnershipError, match="ownership_lost"):
                        receive(stale)
        with db.session() as check:
            assert _lock_stream_lease(check, claim) == before  # Even the tuple version is unchanged.
        with pytest.raises(MarketStructureOwnershipError, match="claim_conflict"):
            repo.claim_stream(definition_id=evidence_stream_id, owner_id="another", lease_seconds=90, bounded=True)
        renewed = repo.heartbeat(claim, lease_seconds=90, receive_interval_seconds=10)
        with db.session() as check:
            after = _lock_stream_lease(check, claim)
            assert after.version != before.version
            assert after.expires_at == renewed > before.expires_at
    finally:
        repo.release(claim)


def _wait_for_lease_waiter(finalizer, pending):
    # Observe an actual PostgreSQL wait on this holder, independent of thread scheduling.
    deadline = monotonic() + 5
    while not finalizer.scalar(text("""
        SELECT EXISTS (SELECT FROM pg_locks
                       WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))
    """)):
        if pending.done():
            pytest.fail(f"heartbeat completed before lease release: {pending.result()}")
        assert monotonic() < deadline, "heartbeat did not reach the lease lock"
        sleep(0.01)


@pytest.mark.parametrize("ttl,interval", [(90, None), (45, 10), (60, 30)],
                         ids=["drain", "half-lease", "two-cadences"])
def test_heartbeat_waits_for_fenced_renewal(evidence_stream_id, ttl, interval):
    repo = market_structure_repository
    claim = repo.claim_stream(
        definition_id=evidence_stream_id, owner_id="receiver", lease_seconds=ttl, bounded=True,
    )
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            with db.session() as finalizer:
                _lock_stream_lease(finalizer, claim)
                options = {} if interval is None else {"receive_interval_seconds": interval}
                pending = pool.submit(repo.heartbeat, claim, lease_seconds=90, **options)
                _wait_for_lease_waiter(finalizer, pending)
                before_release = finalizer.scalar(text("SELECT clock_timestamp()"))
            renewed = pending.result(timeout=5)
        with db.session() as check:
            after = _lock_stream_lease(check, claim)
            assert after.heartbeat_at >= before_release
            assert after.expires_at == renewed == after.heartbeat_at + timedelta(seconds=90)
    finally:
        repo.release(claim)


def test_receive_heartbeat_cannot_resurrect_lease_expired_behind_fence(evidence_stream_id):
    repo = market_structure_repository
    claim = repo.claim_stream(
        definition_id=evidence_stream_id, owner_id="receiver", lease_seconds=2, bounded=True,
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        with db.session() as finalizer:
            before = _lock_stream_lease(finalizer, claim)
            pending = pool.submit(repo.heartbeat, claim, lease_seconds=90, receive_interval_seconds=10)
            _wait_for_lease_waiter(finalizer, pending)
            # Leave the locked tuple untouched. A write here would force PostgreSQL
            # to reevaluate the original SELECT and could hide a stale clock check.
            now = finalizer.scalar(text("SELECT clock_timestamp()"))
            assert now < before.expires_at
            sleep((before.expires_at - now).total_seconds())
            assert finalizer.scalar(text("SELECT clock_timestamp()")) >= before.expires_at
        with pytest.raises(MarketStructureOwnershipError, match="ownership_lost"):
            pending.result(timeout=5)
    with db.session() as check:
        assert _lock_stream_lease(check, claim) == before
    successor = repo.claim_stream(
        definition_id=evidence_stream_id, owner_id="successor", lease_seconds=90, bounded=True,
    )
    try:
        assert successor.lease_generation == claim.lease_generation + 1
    finally:
        repo.release(successor)


def test_continuous_validation_evidence_reports_active_elapsed_time(evidence_stream_id) -> None:
    definition_id = evidence_stream_id
    claim = market_structure_repository.claim_stream(
        definition_id=definition_id,
        owner_id="continuous-evidence-db-test",
        lease_seconds=120,
        bounded=True,
    )
    try:
        market_structure_repository.append_session_event(
            claim,
            event_ordinal=0,
            connection_epoch=0,
            event_type="connected",
            occurred_at=datetime.now(UTC) - timedelta(seconds=65),
        )
        evidence = market_structure_repository.continuous_validation_evidence(
            definition_id=definition_id,
            session_id=claim.session_id,
        )
        assert evidence["session_active"] is True
        assert 60 <= evidence["duration_seconds"] < 120
        assert "validation_session_still_active" in evidence["blockers"]
        assert (
            "graceful_terminal_event_missing_or_duplicated"
            not in evidence["blockers"]
        )
        assert "coverage_interval_still_open" not in evidence["blockers"]
    finally:
        market_structure_repository.release(claim)


def test_trade_archive_coverage_and_aggregate_are_fenced_and_idempotent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    token = uuid.uuid4().hex
    instrument_id = f"ms-db-{token[:24]}"
    with db.session() as session:
        session.add(
            InstrumentRecord(
                id=instrument_id,
                datasource="COINBASE",
                exchange="COINBASE_DIRECT",
                symbol=f"BTC-{token[:8].upper()}",
                instrument_type="spot",
                can_short=False,
                short_requires_borrow=False,
                has_funding=False,
                extra_metadata={},
            )
        )
    source_id = market_data_repo.register_source(
        SourceIdentity(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            source_kind="stream",
            adapter_version=f"market-structure-db-test.{token}",
        )
    )
    trade_series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type="market.trade",
        timeframe_seconds=None,
        contract_version="market.trade.v1",
    )
    aggregate_series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type="market.trade_flow",
        timeframe_seconds=1,
        contract_version="market.trade_flow.v1",
    )
    flow_feature_series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type=TRADE_FLOW_FEATURE_FACT_TYPE,
        timeframe_seconds=1,
        contract_version=TRADE_FLOW_FEATURE_FACT_VERSION,
    )
    product_definition_id = f"coinbase.BTC-USD.db-test.{token}"
    contract = ProductContract(
        provider_product_id="BTC-USD",
        provider_size_unit="base",
        base_currency="BTC",
        quote_currency="USD",
        product_definition_version_id=product_definition_id,
    )
    market_structure_repository.register_product_definition(
        definition_version_id=product_definition_id,
        source_id=source_id,
        instrument_id=instrument_id,
        provider_product_id="BTC-USD",
        product_type="spot",
        venue="COINBASE_DIRECT",
        status="test",
        base_currency="BTC",
        quote_currency="USD",
        provider_size_unit="base",
        contract_size=None,
        price_increment=None,
        base_increment=None,
        effective_at=datetime(2026, 8, 2, tzinfo=UTC),
        received_at=datetime.now(UTC),
        provenance={"fixture": "market_structure_repository_db"},
    )
    definition_id = f"msdb_{token}"
    market_structure_repository.upsert_stream_definition(
        definition_id=definition_id,
        source_id=source_id,
        series_id=trade_series_id,
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        provider_product_id="BTC-USD",
        channels=("market_trades", "heartbeats"),
        auth_mode="public",
        contract_version="market.trade.v1",
        max_spool_bytes=1024**3,
        max_segment_bytes=128 * 1024**2,
        config={"aggregate_series_ids": {"1": aggregate_series_id}},
    )
    claim = market_structure_repository.claim_stream(
        definition_id=definition_id,
        owner_id="market-structure-db-test",
        lease_seconds=120,
        bounded=True,
    )
    opening_event_id = market_structure_repository.append_session_event(
        claim,
        event_ordinal=0,
        connection_epoch=0,
        event_type="connected",
        occurred_at=datetime.now(UTC),
    )

    raw_frame = _btc_update_frame()
    received_at = datetime.now(UTC)
    provider_message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=claim.session_id,
        connection_epoch=0,
        receive_ordinal=1,
        received_at=received_at.isoformat(),
        raw_frame=raw_frame,
    )
    spool = DurableRawSpoolSegment(
        root=tmp_path / "spool",
        definition_id=definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
    )
    raw_record = RawStreamRecord.from_provider_message(
        provider_message,
        definition_id=definition_id,
        spool_segment_id=spool.spool_segment_id,
        provider_product_id="BTC-USD",
        requested_channel="market_trades",
        observed_channel="market_trades",
    )
    spool.append(raw_record)
    spool.seal()
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    encoded, acknowledgement, archived_records = publish_spool_archive(
        spool,
        object_store=object_store,
        temporary_directory=tmp_path / "tmp",
    )
    archive = market_structure_repository.commit_archive(
        claim,
        encoded=encoded,
        acknowledgement=acknowledgement,
        records=archived_records,
    )
    assert archive.mapped_record_count == 1

    parsed = CoinbaseMessageParser().parse_raw(
        raw_frame,
        received_at=received_at.isoformat(),
    )
    event = next(value for value in parsed if value.event_kind == "market_trade")
    telemetry = collector_operations_repository.continuous_stream_telemetry
    activity = telemetry(definition_ids=[definition_id])[definition_id]
    assert activity["last_provider_activity_at"] is not None
    assert activity["projection_lifecycle"] is None
    coverage_id = build_trade_coverage_interval_id(
        definition_id=definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        provider_product_id=claim.provider_product_id,
    )
    fact = translate_coinbase_market_trade(
        event,
        contract=contract,
        raw_record_id=raw_record.raw_record_id,
        connection_epoch=0,
        receive_ordinal=1,
        accepted_at=received_at + timedelta(milliseconds=1),
        coverage_interval_id=coverage_id,
    )
    first = market_structure_repository.ingest_trades(claim, facts=[fact, fact])
    repeated = market_structure_repository.ingest_trades(claim, facts=[fact])
    assert first.requested_count == 2
    assert first.inserted_count == 1
    assert first.noop_count == 1
    assert repeated.noop_count == 1
    assert market_structure_repository.read_trades(
        series_id=trade_series_id,
        start=fact.provider_event_time - timedelta(seconds=1),
        end=fact.provider_event_time + timedelta(seconds=1),
    )[0].fact.material_hash == fact.material_hash

    bucket = bucket_start_for(fact.provider_event_time, interval_seconds=1)
    coverage = TradeCoverageIntervalVersion(
        interval_id=coverage_id,
        revision=1,
        definition_id=definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        provider_product_id="BTC-USD",
        channel="market_trades",
        status=CoverageStatus.CLOSED_VALID,
        ordering_assurance=OrderingAssurance.PROVIDER_SEQUENCE_CONTIGUOUS,
        archive_status=ArchiveStatus.COMPLETE,
        opening_raw_record_id=raw_record.raw_record_id,
        opening_receive_ordinal=1,
        opening_effective_at=bucket - timedelta(seconds=1),
        last_raw_record_id=raw_record.raw_record_id,
        last_receive_ordinal=1,
        last_effective_at=bucket + timedelta(seconds=2),
        closing_raw_record_id=raw_record.raw_record_id,
        closing_receive_ordinal=1,
        closing_effective_at=bucket + timedelta(seconds=2),
        canonicalization_watermark_ordinal=1,
        archive_complete_through_ordinal=1,
        known_at=received_at + timedelta(seconds=1),
        first_provider_sequence_num=fact.provider_sequence_num,
        last_provider_sequence_num=fact.provider_sequence_num,
    )
    closing_event_id = market_structure_repository.append_session_event(
        claim,
        event_ordinal=1,
        connection_epoch=0,
        event_type="bounded_capture_stopped",
        occurred_at=datetime.now(UTC),
    )
    market_structure_repository.append_coverage_version(
        claim,
        coverage=coverage,
        opening_session_event_id=opening_event_id,
        closing_session_event_id=closing_event_id,
    )
    frozen_coverage = market_structure_repository.get_coverage_version(
        interval_id=coverage.interval_id,
        revision=coverage.revision,
    )
    assert telemetry(definition_ids=[definition_id])[definition_id] == {
        **activity,
        "projection_lifecycle": "closed_valid",
        "projection_updated_at": coverage.known_at.isoformat(),
    }
    assert frozen_coverage == coverage
    assert frozen_coverage.material_hash == coverage.material_hash
    with pytest.raises(ValueError, match="market_stream_coverage_unknown"):
        market_structure_repository.get_coverage_version(
            interval_id=coverage.interval_id,
            revision=coverage.revision + 1,
        )
    aggregate = aggregate_trade_bucket(
        [fact],
        interval_seconds=1,
        bucket_start=bucket,
        coverage=coverage,
        computed_at=max(datetime.now(UTC), bucket + timedelta(seconds=1)),
    )
    aggregate_outcome = market_structure_repository.ingest_aggregates(
        series_id=aggregate_series_id,
        facts=[aggregate],
    )
    assert aggregate_outcome.inserted_count == 1
    stored_aggregate = market_structure_repository.read_aggregates(
        series_id=aggregate_series_id,
        interval_seconds=1,
        start=bucket,
        end=bucket + timedelta(seconds=1),
    )
    assert stored_aggregate[0].fact.material_hash == aggregate.material_hash
    # Native dispatch must retain exact source scope and both visibility clocks.
    source_key = market_data_repo.get_source_identity(source_id).identity_key
    for series in (trade_series_id, aggregate_series_id):
        unfiltered = market_data_repo.read_series_records(
            series_id=series, start=bucket, end=bucket + timedelta(seconds=1),
        )
        assert len(unfiltered) == 1
        retained = unfiltered[0]
        arguments = dict(series_id=series, start=bucket,
            end=bucket + timedelta(seconds=1), source_identity_keys=(source_key,),
            as_of_commit_seq=retained.market_commit_seq,
            known_at_lte=retained.fact.known_at)
        assert market_data_repo.read_series_records(**arguments) == unfiltered
        assert market_data_repo.read_series_records(
            **{**arguments, 'source_identity_keys': ('f' * 64,)}) == []
        assert market_data_repo.read_series_records(
            **{**arguments, 'as_of_commit_seq': retained.market_commit_seq - 1}) == []
        assert market_data_repo.read_series_records(
            **{**arguments, 'known_at_lte': retained.fact.known_at - timedelta(microseconds=1)}) == []
    with db.session() as session:
        canonical_counts = dict(
            session.execute(
                text(
                    """
                    SELECT series_id, count(*)
                    FROM market.fact_versions
                    WHERE series_id IN (:trade_series_id, :flow_series_id)
                    GROUP BY series_id
                    """
                ),
                {
                    "trade_series_id": trade_series_id,
                    "flow_series_id": aggregate_series_id,
                },
            ).all()
        )
    assert canonical_counts == {trade_series_id: 1, aggregate_series_id: 1}
    _assert_legacy_fact_tables_absent()

    flow_feature = derive_trade_flow_feature(
        series_id=flow_feature_series_id,
        source_trade_flow_series_id=aggregate_series_id,
        aggregate=aggregate,
        trades=[fact],
        computed_at=max(datetime.now(UTC), aggregate.bucket_end),
    )
    assert flow_feature is not None
    first_feature = market_structure_repository.ingest_market_state_features(
        flow_facts=[flow_feature]
    )
    repeated_feature = market_structure_repository.ingest_market_state_features(
        flow_facts=[flow_feature]
    )
    assert first_feature.inserted_count == 1
    assert repeated_feature.noop_count == 1
    stored_flow = market_structure_repository.read_trade_flow_features(
        series_id=flow_feature_series_id,
        start=bucket,
        end=bucket + timedelta(seconds=1),
        known_at=flow_feature.known_at + timedelta(microseconds=1),
    )
    assert stored_flow[0].material_hash == flow_feature.material_hash
    with db.session() as session:
        canonical_flow_feature_count = session.execute(
            text(
                "SELECT count(*) FROM market.fact_versions "
                "WHERE series_id = :series_id "
                "  AND payload_schema_id = 'market.trade_flow_feature.v1'"
            ),
            {"series_id": flow_feature_series_id},
        ).scalar_one()
    assert canonical_flow_feature_count == 1

    aggressive_spec = NormalizationSpec(
        feature_name=f"aggressive_buy_share_db_{token[:8]}",
        semantic_version="1.0.0",
        input_fact_type=TRADE_FLOW_FEATURE_FACT_TYPE,
        output_fact_type=f"market.normalized.aggressive_buy_share_db_{token[:8]}",
        formula=NormalizationFormula.RATIO,
        units="unit_interval",
        window_seconds=None,
        minimum_observations=0,
        warmup_observations=0,
        parameters={
            "value_field": "aggressor_buy_notional",
            "denominator_field": "quote_notional",
            "input_step_seconds": 1,
        },
    )
    aggressive_spec = normalization_repository.register_spec(
        aggressive_spec,
        created_by="pytest",
        approved_by="pytest",
    )
    normalization = market_normalization_service.compare_persisted(
        spec_id=aggressive_spec.spec_id,
        source_series_id=flow_feature_series_id,
        start=bucket,
        end=bucket + timedelta(seconds=1),
        known_at=max(flow_feature.known_at, bucket + timedelta(seconds=1)),
    )
    assert normalization["persisted_equal"] is True
    assert normalization["provider_call_performed"] is False
    assert normalization["statuses"] == {"valid": 1}
    normalized_series_id = int(normalization["output_series_id"])
    normalized_before = normalization_repository.read_records(
        series_id=normalized_series_id,
        start=bucket,
        end=bucket + timedelta(seconds=1),
    )
    assert len(normalized_before) == 1
    assert normalized_before[0].fact.source_series_ids == (flow_feature_series_id,)
    with db.session() as session:
        canonical_normalized_count = session.execute(
            text(
                "SELECT count(*) FROM market.fact_versions "
                "WHERE series_id = :series_id "
                "  AND payload_schema_id = :payload_schema_id"
            ),
            {
                "series_id": normalized_series_id,
                "payload_schema_id": (
                    f"market.normalized_feature.v1/{aggressive_spec.spec_id}"
                ),
            },
        ).scalar_one()
    assert canonical_normalized_count == 1

    requests = [
        DatasetSeriesRequest(
            series_id=trade_series_id,
            start=fact.provider_event_time - timedelta(microseconds=1),
            end=fact.provider_event_time + timedelta(microseconds=1),
        ),
        DatasetSeriesRequest(
            series_id=aggregate_series_id,
            start=bucket,
            end=bucket + timedelta(seconds=1),
        ),
        DatasetSeriesRequest(
            series_id=flow_feature_series_id,
            start=bucket,
            end=bucket + timedelta(seconds=1),
        ),
        DatasetSeriesRequest(
            series_id=normalized_series_id,
            start=bucket,
            end=bucket + timedelta(seconds=1),
        ),
    ]
    frozen = market_data_repo.freeze_dataset(
        requests,
        name="provider-free-trade-db-test",
        purpose="test",
        created_by="pytest",
    )
    repeated_frozen = market_data_repo.freeze_dataset(
        requests,
        name="ignored-on-content-reuse",
        purpose="test",
        created_by="pytest",
    )
    assert repeated_frozen.dataset_id == frozen.dataset_id
    assert repeated_frozen.dataset_hash == frozen.dataset_hash
    assert repeated_frozen.reused_existing is True
    frozen_trades = market_data_repo.read_dataset_series(
        dataset_id=frozen.dataset_id,
        series_id=trade_series_id,
    )
    frozen_aggregates = market_data_repo.read_dataset_series(
        dataset_id=frozen.dataset_id,
        series_id=aggregate_series_id,
    )
    assert frozen_trades[0].fact.row_hash == fact.row_hash
    assert frozen_aggregates[0].fact.material_hash == aggregate.material_hash
    frozen_normalized = market_data_repo.read_dataset_series(
        dataset_id=frozen.dataset_id,
        series_id=normalized_series_id,
    )
    assert [row.fact.material_hash for row in frozen_normalized] == [
        row.fact.material_hash for row in normalized_before
    ]
    normalization_refs = frozen.metadata["normalization_refs"]
    assert len(normalization_refs) == 1
    normalization_ref = normalization_refs[0]
    assert normalization_ref["source_series_ids"] == [flow_feature_series_id]
    source_manifest = next(
        row for row in frozen.series if int(row["series_id"]) == flow_feature_series_id
    )
    assert normalization_ref["source_dataset_fingerprints"] == {

        str(flow_feature_series_id): source_manifest["material_hash"]
    }
    assert normalization_ref["input_fingerprint"]

    second_message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=claim.session_id,
        connection_epoch=0,
        receive_ordinal=2,
        received_at=(received_at + timedelta(microseconds=1)).isoformat(),
        raw_frame=raw_frame,
    )
    second_spool = DurableRawSpoolSegment(
        root=tmp_path / "spool",
        definition_id=definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        segment_ordinal=1,
    )
    second_record = RawStreamRecord.from_provider_message(
        second_message,
        definition_id=definition_id,
        spool_segment_id=second_spool.spool_segment_id,
        provider_product_id="BTC-USD",
        requested_channel="market_trades",
        observed_channel="market_trades",
    )
    second_spool.append(second_record)
    second_spool.seal()
    second_encoded, second_ack, second_records = publish_spool_archive(
        second_spool,
        object_store=object_store,
        temporary_directory=tmp_path / "tmp",
    )
    second_archive = market_structure_repository.commit_archive(
        claim,
        encoded=second_encoded,
        acknowledgement=second_ack,
        records=second_records,
    )

    compacted_encoded, compacted_ack, compacted_records = publish_compacted_raw_archives(
        [
            object_store.local_path(acknowledgement.object_key),
            object_store.local_path(second_ack.object_key),
        ],
        object_store=object_store,
        temporary_directory=tmp_path / "tmp",
    )
    compacted = market_structure_repository.commit_archive(
        claim,
        encoded=compacted_encoded,
        acknowledgement=compacted_ack,
        records=compacted_records,
        compaction_source_manifest_ids=[
            archive.manifest_id,
            second_archive.manifest_id,
        ],
    )
    assert compacted.manifest_id != archive.manifest_id
    after_compaction = market_data_repo.get_dataset(frozen.dataset_id)
    replayed_after_compaction = market_data_repo.read_dataset_series(
        dataset_id=frozen.dataset_id,
        series_id=normalized_series_id,
    )
    assert after_compaction.dataset_hash == frozen.dataset_hash
    assert [row.fact.material_hash for row in replayed_after_compaction] == [
        row.fact.material_hash for row in frozen_normalized
    ]

    with db.session() as session:
        archive_ref_count = session.execute(
            text(
                "SELECT count(*) FROM market.dataset_archive_refs WHERE dataset_id = :dataset_id"
            ),
            {"dataset_id": frozen.dataset_id},
        ).scalar_one()
    assert archive_ref_count == 1
    retention = market_structure_repository.archive_retention_status(
        target_kind="raw_manifest",
        target_id=archive.manifest_id,
    )
    assert retention["dataset_pin_count"] == 1
    assert retention["pinned"] is True
    assert retention["ordinary_retention_eligible"] is False

    # A later revision from another source must not hide the requested source.
    alternate_source = SourceIdentity(
        provider="COINBASE", venue="COINBASE_DIRECT", source_kind="stream",
        adapter_version=f"native-source-selection-alternate.{token}",
    )
    alternate_id = market_data_repo.register_source(alternate_source)
    for series, native_fact, canonicalize in (
        (trade_series_id, fact, canonicalize_market_trade),
        (aggregate_series_id, aggregate, canonicalize_trade_flow),
    ):
        bounds = dict(series_id=series, start=bucket, end=bucket + timedelta(seconds=1))
        original = market_data_repo.read_series_records(
            **bounds, source_identity_keys=(source_key,))
        market_data_repo.ingest_facts(
            series_id=series, source_id=alternate_id,
            facts=[canonicalize(
                replace(native_fact, known_at=native_fact.known_at + timedelta(microseconds=1)),
                source=alternate_source,
            )],
            request={"fixture": "native-source-before-latest"},
        )
        latest = market_data_repo.read_series_records(**bounds)
        assert len(latest) == 1 and latest[0].revision > original[0].revision
        assert market_data_repo.read_series_records(
            **bounds, source_identity_keys=(source_key,)) == original
        assert market_data_repo.read_series_records(
            **bounds, source_identity_keys=(alternate_source.identity_key,)) == latest
        assert market_data_repo.read_series_records(
            **bounds, source_identity_keys=(source_key,),
            as_of_commit_seq=original[0].market_commit_seq,
            known_at_lte=original[0].fact.known_at) == original
        # Existing frozen history remains pinned despite the later source revision.
        assert market_data_repo.read_dataset_series(
            dataset_id=frozen.dataset_id, series_id=series)[0].revision == original[0].revision

    market_structure_repository.release(claim)
    with pytest.raises(MarketStructureOwnershipError, match="ownership_lost"):
        market_structure_repository.heartbeat(claim, lease_seconds=120)
    _assert_native_episode_admission(instrument_id, trade_series_id, aggregate_series_id, source_key, bucket, frozen)


def _assert_native_episode_admission(instrument_id, trade_series_id, aggregate_series_id, source_key, bucket, frozen):
    """Real PG native selection/preparation plus the public requirements route.

    The archived fixture is sparse: API gaps remain explicit, never filled.
    Full five-alias positive admission is separately exercised over disposable
    canonical records by test_native_episode_admission.py.
    """
    from copy import deepcopy
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from portal.backend.controller.research import router
    from portal.backend.service.research import catalog
    from portal.backend.service.market.frozen_dataset_service import prepare_frozen_dataset_from_requirements
    from portal.backend.service.market.runtime_market_data import RuntimeMarketDataResolver
    from market_data.canonical import CanonicalFactRecord
    from portal.backend.service.market.frozen_dataset_service import resolve_frozen_dataset_read_binding

    start = bucket.replace(second=0, microsecond=0)
    end = start + timedelta(minutes=5)
    payload = deepcopy(catalog._EXAMPLES['event_fact_analysis@14'])
    payload['scope'].update(instrument_id=instrument_id, start=start.isoformat(), end=end.isoformat())
    payload['outcomes']['analysis_as_of'] = max(datetime.now(UTC), end+timedelta(days=1)).isoformat()
    for item in payload['inputs']:
        item['source_policy'] = {'mode':'exact', 'source_identity_key':source_key}
    app = FastAPI(); app.include_router(router, prefix='/api/research')
    response = TestClient(app).post('/api/research/checks/requirements', json=payload)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['provider_call_performed'] is False and result['preparation_authorized'] is False
    assert len(result['plan']['market_data_requirements'])==5
    assert result['plan']['warmup']['bars']==0 and result['plan']['outcome_tail']['seconds']==0
    assert all(datetime.fromisoformat(r['required_start'].replace('Z','+00:00'))==start
               and datetime.fromisoformat(r['required_end'].replace('Z','+00:00'))==end
               for r in result['plan']['market_data_requirements'])
    # Sparse/absent inputs remain acquisition requirements, not false readiness.
    assert result['plan']['missing_coverage']
    assert any(r['alias']=='flow' and r['reason']=='source_bound_interval_unrecorded'
               for r in result['plan']['missing_coverage'])
    requirements = [dict(r, required_start=bucket.isoformat(),
                         required_end=(bucket+timedelta(seconds=1)).isoformat())
                    for r in result['plan']['market_data_requirements'] if r['alias'] in {'flow','trades'}]
    assert {r['alias'] for r in requirements} == {'flow','trades'}
    prepared = prepare_frozen_dataset_from_requirements(requirements=requirements, freeze=False)
    assert prepared['status']=='ready_to_freeze', prepared
    assert not prepared['unresolved_requirements'] and prepared['dataset'] is None
    assert all(r['resolved_source_identity_keys']==[source_key] and r['record_count_at_watermark']==1
               for r in prepared['resolved_requirements'])
    watermark = prepared['as_of_commit_seq']
    resolver = RuntimeMarketDataResolver(store=market_data_repo, as_of_commit_seq=watermark)
    for requirement in requirements:
        sid = trade_series_id if requirement['alias']=='trades' else aggregate_series_id
        original = market_data_repo.read_facts(series_id=sid, start=bucket,
            end=bucket+timedelta(seconds=1), as_of_commit_seq=watermark,
            source_identity_keys=(source_key,))
        assert len(original)==1
        cutoff = original[0].fact.known_at
        arguments = dict(consumer_id='check', requirement=requirement, primary_instrument_id=instrument_id,
            start=bucket, end=bucket+timedelta(seconds=1), evaluation_time=cutoff)
        retained = resolver.causal_history(**arguments)
        assert len(retained)==1 and isinstance(retained[0], CanonicalFactRecord)
        assert retained[0].source_identity_key==source_key and retained[0].market_commit_seq<=watermark
        assert retained[0].fact.known_at==cutoff and retained[0].fact_version_id==original[0].fact_version_id
        assert resolver.causal_history(**{**arguments,'evaluation_time':cutoff-timedelta(microseconds=1)})==()
        older = RuntimeMarketDataResolver(store=market_data_repo, as_of_commit_seq=original[0].market_commit_seq-1)
        assert older.causal_history(**arguments)==()
        entry = next(row for row in frozen.series if int(row['series_id'])==sid)
        frozen_requirement = {**requirement, 'required_start':entry['range_start'], 'required_end':entry['range_end']}
        binding = resolve_frozen_dataset_read_binding(dataset_id=frozen.dataset_id, requirements=[frozen_requirement])
        frozen_resolver = RuntimeMarketDataResolver(store=market_data_repo, dataset_binding=binding)
        frozen_arguments = {**arguments, 'requirement':frozen_requirement,
            'start':datetime.fromisoformat(str(entry['range_start']).replace('Z','+00:00')),
            'end':datetime.fromisoformat(str(entry['range_end']).replace('Z','+00:00'))}
        frozen_records = frozen_resolver.causal_history(**frozen_arguments)
        assert len(frozen_records)==1 and isinstance(frozen_records[0], CanonicalFactRecord)
        assert frozen_records[0].fact_version_id==original[0].fact_version_id
        assert frozen_records[0].source_identity_key==source_key
        assert frozen_resolver.causal_history(**{**frozen_arguments,'evaluation_time':cutoff-timedelta(microseconds=1)})==()


def test_book_archive_validity_checkpoint_and_replay_are_atomic(
    tmp_path: Path,
) -> None:
    token = uuid.uuid4().hex
    instrument_id = f"ms-l2-db-{token[:21]}"
    with db.session() as session:
        session.add(
            InstrumentRecord(
                id=instrument_id,
                datasource="COINBASE",
                exchange="COINBASE_DIRECT",
                symbol=f"BTC-L2-{token[:8].upper()}",
                instrument_type="spot",
                can_short=False,
                short_requires_borrow=False,
                has_funding=False,
                extra_metadata={},
            )
        )
    source_id = market_data_repo.register_source(
        SourceIdentity(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            source_kind="stream",
            adapter_version=f"market-structure-l2-db-test.{token}",
        )
    )
    series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type="market.l2_book",
        timeframe_seconds=None,
        contract_version="market.l2_book.v1",
    )
    with db.session() as session:
        initial_rollup = session.execute(
            text(
                """
                SELECT snapshot_count, batch_count, mutation_count,
                       checkpoint_count, fact_high_water_commit_seq
                FROM market.book_operational_rollups
                WHERE series_id = :series_id
                """
            ),
            {"series_id": series_id},
        ).one()
    assert tuple(int(value) for value in initial_rollup) == (0, 0, 0, 0, 0)
    bbo_series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type=BBO_FACT_TYPE,
        timeframe_seconds=1,
        contract_version=BBO_FACT_VERSION,
    )
    depth_series_id = market_data_repo.register_series(
        instrument_id=instrument_id,
        fact_type=DEPTH_FACT_TYPE,
        timeframe_seconds=1,
        contract_version=DEPTH_FACT_VERSION,
    )
    product_definition_id = f"coinbase.BTC-USD.l2-db-test.{token}"
    market_structure_repository.register_product_definition(
        definition_version_id=product_definition_id,
        source_id=source_id,
        instrument_id=instrument_id,
        provider_product_id="BTC-USD",
        product_type="spot",
        venue="COINBASE_DIRECT",
        status="test",
        base_currency="BTC",
        quote_currency="USD",
        provider_size_unit="base",
        contract_size=None,
        price_increment=Decimal("0.01"),
        base_increment=Decimal("0.00000001"),
        effective_at=datetime(2026, 8, 2, tzinfo=UTC),
        received_at=datetime.now(UTC),
        provenance={"fixture": "market_structure_repository_db_l2"},
    )
    definition_id = f"msl2db_{token}"
    market_structure_repository.upsert_stream_definition(
        definition_id=definition_id,
        source_id=source_id,
        series_id=series_id,
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        provider_product_id="BTC-USD",
        channels=("level2", "heartbeats"),
        auth_mode="public",
        contract_version="market.l2_book.v1",
        max_spool_bytes=1024**3,
        max_segment_bytes=128 * 1024**2,
        config={"product_definition_version_id": product_definition_id},
    )
    claim = market_structure_repository.claim_stream(
        definition_id=definition_id,
        owner_id="market-structure-l2-db-test",
        lease_seconds=600,
        bounded=True,
    )

    parser = CoinbaseMessageParser()
    contract = L2ProductContract(
        provider_product_id="BTC-USD",
        product_definition_version_id=product_definition_id,
        provider_size_unit="base",
        price_increment=Decimal("0.01"),
        quantity_increment=Decimal("0.00000001"),
    )
    reducer = Level2BookReconstructor(series_id=series_id, contract=contract)
    raw_records = []
    snapshots = []
    batches = []
    validity_versions = []
    checkpoints = []
    states = []
    spools = []
    last_fact = None
    for ordinal, raw_frame in enumerate(_btc_l2_frames(), start=1):
        spool = DurableRawSpoolSegment(
            root=tmp_path / "spool",
            definition_id=definition_id,
            session_id=claim.session_id,
            connection_epoch=0,
            segment_ordinal=ordinal - 1,
        )
        received_at = datetime.now(UTC) + timedelta(milliseconds=ordinal)
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=0,
            receive_ordinal=ordinal,
            received_at=received_at.isoformat(),
            raw_frame=raw_frame,
        )
        raw = RawStreamRecord.from_provider_message(
            message,
            definition_id=definition_id,
            spool_segment_id=spool.spool_segment_id,
            provider_product_id="BTC-USD",
            requested_channel="level2",
            observed_channel="level2",
        )
        spool.append(raw)
        spool.seal()
        spools.append(spool)
        raw_records.append(raw)
        events = parser.parse_raw(raw_frame, received_at=received_at.isoformat())
        for event in events:
            if event.event_kind not in {"market_l2_snapshot", "market_l2_update"}:
                continue
            fact = translate_coinbase_l2_event(
                event,
                raw_record=raw,
                contract=contract,
                accepted_at=received_at + timedelta(milliseconds=1),
            )
            result = reducer.process(fact)
            if result.snapshot is not None:
                snapshots.append(result.snapshot)
            if result.batch is not None:
                batches.append(result.batch)
            if result.state is not None:
                states.append(result.state)
            validity_versions.extend(result.validity_versions)
            checkpoints.extend(result.checkpoints)
            last_fact = fact
    assert len(snapshots) == len(batches) == len(checkpoints) == 1
    assert last_fact is not None
    canonical_snapshot = canonicalize_l2_snapshot(
        snapshots[0],
        source=market_data_repo.get_source_identity(source_id),
    )
    with pytest.raises(
        ValueError,
        match="market.l2_book.v1 is owned by the fenced market-structure book writer",
    ):
        market_data_repo.ingest_facts(
            series_id=series_id,
            source_id=source_id,
            facts=(canonical_snapshot,),
            request={"fixture": "generic-l2-writer-must-fail"},
        )
    with db.session() as session:
        with pytest.raises(
            ValueError,
            match=(
                "market.l2_book.v1 is owned by the fenced "
                "market-structure book writer"
            ),
        ):
            market_data_repo.ingest_facts_in_session(
                session,
                series_id=series_id,
                source_id=source_id,
                facts=(canonical_snapshot,),
                request={"fixture": "generic-session-l2-writer-must-fail"},
            )
        with pytest.raises(
            ValueError,
            match="managed L2 book Facts require an explicit stream collection fence",
        ):
            market_data_repo.ingest_l2_book_facts_in_session(
                session,
                series_id=series_id,
                source_id=source_id,
                facts=(canonical_snapshot,),
                request={"fixture": "unfenced-l2-writer-must-fail"},
            )
    final_state_hash = reducer.current_state_hash
    final_interval_id = reducer.current_interval.interval_id
    validity_versions.extend(reducer.close_bounded(at_event=last_fact))
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    published_sources = [
        publish_spool_archive(
            spool,
            object_store=object_store,
            temporary_directory=tmp_path / "tmp",
        )
        for spool in spools
    ]

    with pytest.raises(ValueError, match="market_l2_archive_incomplete"):
        market_structure_repository.ingest_book_facts(
            claim,
            snapshots=snapshots,
            batches=batches,
            validity_versions=validity_versions,
            lifecycle=BookLifecycle.AWAITING_SNAPSHOT,
            final_validity_interval_id=final_interval_id,
            checkpoint_id=checkpoints[0].checkpoint_id,
            final_state_hash=final_state_hash,
            final_connection_epoch=last_fact.position.connection_epoch,
            final_receive_ordinal=last_fact.position.receive_ordinal,
            final_event_ordinal=last_fact.position.event_ordinal,
            final_sequence_num=last_fact.position.provider_sequence_num,
        )

    source_archives = [
        market_structure_repository.commit_archive(
            claim,
            encoded=encoded,
            acknowledgement=acknowledgement,
            records=archived_records,
        )
        for encoded, acknowledgement, archived_records in published_sources
    ]
    compacted_encoded, compacted_ack, compacted_records = (
        publish_compacted_raw_archives(
            [
                object_store.local_path(acknowledgement.object_key)
                for _encoded, acknowledgement, _records in published_sources
            ],
            object_store=object_store,
            temporary_directory=tmp_path / "tmp",
        )
    )
    compacted_archive = market_structure_repository.commit_archive(
        claim,
        encoded=compacted_encoded,
        acknowledgement=compacted_ack,
        records=compacted_records,
        compaction_source_manifest_ids=[
            archive.manifest_id for archive in source_archives
        ],
    )
    active_manifests = market_structure_repository.list_session_manifests(
        definition_id=definition_id,
        session_id=claim.session_id,
    )
    assert [row["id"] for row in active_manifests] == [
        compacted_archive.manifest_id
    ]
    source_retention = market_structure_repository.archive_retention_status(
        target_kind="raw_manifest",
        target_id=source_archives[0].manifest_id,
    )
    assert source_retention["replacement_manifest_ids"] == [
        compacted_archive.manifest_id
    ]
    assert source_retention["ordinary_retention_eligible"] is True
    active_pin = market_structure_repository.append_archive_retention_pin_version(
        target_kind="raw_manifest",
        target_id=source_archives[0].manifest_id,
        owner_kind="test",
        owner_id=token,
        active=True,
        reason="book compaction safety proof",
    )
    assert market_structure_repository.archive_retention_status(
        target_kind="raw_manifest",
        target_id=source_archives[0].manifest_id,
    )["pinned"] is True
    released_pin = market_structure_repository.append_archive_retention_pin_version(
        target_kind="raw_manifest",
        target_id=source_archives[0].manifest_id,
        owner_kind="test",
        owner_id=token,
        active=False,
        reason="book compaction safety proof",
    )
    assert released_pin != active_pin
    assert market_structure_repository.archive_retention_status(
        target_kind="raw_manifest",
        target_id=source_archives[0].manifest_id,
    )["ordinary_retention_eligible"] is True
    checkpoint_encoded, checkpoint_ack = publish_book_checkpoint(
        checkpoints[0],
        object_store=object_store,
        temporary_directory=tmp_path / "tmp",
    )
    with db.session() as session:
        checkpoint_source_bounds = session.execute(
            text(
                """
                SELECT first_receive_ordinal, last_receive_ordinal
                FROM market.raw_archive_manifests
                WHERE id = :manifest_id
                """
            ),
            {"manifest_id": compacted_archive.manifest_id},
        ).one()
    assert (
        int(checkpoint_source_bounds[0])
        <= checkpoints[0].source_position.receive_ordinal
        <= int(checkpoint_source_bounds[1])
    )
    with pytest.raises(
        ValueError,
        match="checkpoint scope disagrees with stream claim",
    ):
        market_structure_repository.commit_book_checkpoint(
            claim,
            checkpoint=replace(checkpoints[0], series_id=bbo_series_id),
            encoded=checkpoint_encoded,
            acknowledgement=checkpoint_ack,
            source_manifest_ids=[compacted_archive.manifest_id],
        )
    forged_claim = replace(claim, series_id=bbo_series_id)
    forged_checkpoint = replace(checkpoints[0], series_id=bbo_series_id)
    with pytest.raises(MarketStructureOwnershipError, match="ownership_lost"):
        market_structure_repository.commit_book_checkpoint(
            forged_claim,
            checkpoint=forged_checkpoint,
            encoded=checkpoint_encoded,
            acknowledgement=checkpoint_ack,
            source_manifest_ids=[compacted_archive.manifest_id],
        )
    assert market_structure_repository.commit_book_checkpoint(
        claim,
        checkpoint=checkpoints[0],
        encoded=checkpoint_encoded,
        acknowledgement=checkpoint_ack,
        source_manifest_ids=[compacted_archive.manifest_id],
    ) is True
    assert market_structure_repository.commit_book_checkpoint(
        claim,
        checkpoint=checkpoints[0],
        encoded=checkpoint_encoded,
        acknowledgement=checkpoint_ack,
        source_manifest_ids=[compacted_archive.manifest_id],
    ) is False
    checkpoint_retention = market_structure_repository.archive_retention_status(
        target_kind="book_checkpoint", target_id=checkpoints[0].checkpoint_id,
    )
    assert checkpoint_retention["canonical_backlog_present"] is False

    ingest_kwargs = {
        "snapshots": snapshots,
        "batches": batches,
        "validity_versions": validity_versions,
        "lifecycle": BookLifecycle.AWAITING_SNAPSHOT,
        "final_validity_interval_id": final_interval_id,
        "checkpoint_id": checkpoints[0].checkpoint_id,
        "final_state_hash": final_state_hash,
        "final_connection_epoch": last_fact.position.connection_epoch,
        "final_receive_ordinal": last_fact.position.receive_ordinal,
        "final_event_ordinal": last_fact.position.event_ordinal,
        "final_sequence_num": last_fact.position.provider_sequence_num,
    }
    first = market_structure_repository.ingest_book_facts(claim, **ingest_kwargs)
    repeated = market_structure_repository.ingest_book_facts(claim, **ingest_kwargs)
    checkpoint_retention = market_structure_repository.archive_retention_status(
        target_kind="book_checkpoint", target_id=checkpoints[0].checkpoint_id,
    )
    assert checkpoint_retention["canonical_backlog_present"] is True
    assert checkpoint_retention["pinned"] is True
    assert first.inserted_snapshot_count == first.inserted_batch_count == 1
    assert first.inserted_validity_count == 2
    assert repeated.noop_snapshot_count == repeated.noop_batch_count == 1
    assert repeated.inserted_validity_count == 0

    # A fresh provider frame can precede reconstruction on a new connection.
    # Vary only the disposable state and restore its original scope last.
    telemetry = collector_operations_repository.continuous_stream_telemetry
    epoch = last_fact.position.connection_epoch
    for session_id, connection_epoch, matches in (
        ("other-session", epoch, False),
        (claim.session_id, epoch + 1, False),
        (claim.session_id, epoch, True),
    ):
        with db.session() as session:
            session.execute(
                text(
                    "UPDATE market.book_reconstruction_state "
                    "SET session_id = :sid, connection_epoch = :epoch "
                    "WHERE series_id = :series"
                ),
                {"sid": session_id, "epoch": connection_epoch, "series": series_id},
            )
        activity = telemetry(definition_ids=[definition_id])[definition_id]
        assert activity["last_provider_activity_at"] is not None
        assert activity["projection_lifecycle"] == (
            BookLifecycle.AWAITING_SNAPSHOT.value if matches else None
        )
        assert (activity["projection_updated_at"] is not None) is matches

    assert market_structure_repository.get_book_fact_accepted_at(
        series_id=series_id,
        position=last_fact.position.material(),
    ) == last_fact.accepted_at
    valuation = MarketStateValuationContract(
        product_definition_version_id=product_definition_id,
        provider_size_unit="base",
        base_currency="BTC",
        quote_currency="USD",
        contract_size=None,
    )
    computed_at = max(
        datetime.now(UTC),
        max(state.effective_at for state in states) + timedelta(seconds=1),
    )
    bbo_facts, depth_facts = derive_book_features(
        states,
        contract=valuation,
        bbo_series_id=bbo_series_id,
        depth_series_id=depth_series_id,
        computed_at=computed_at,
    )
    assert bbo_facts
    assert len(depth_facts) == len(bbo_facts) * 3
    first_features = market_structure_repository.ingest_market_state_features(
        bbo_facts=bbo_facts,
        depth_facts=depth_facts,
    )
    repeated_features = market_structure_repository.ingest_market_state_features(
        bbo_facts=bbo_facts,
        depth_facts=depth_facts,
    )
    assert first_features.inserted_count == len(bbo_facts) + len(depth_facts)
    assert repeated_features.noop_count == len(bbo_facts) + len(depth_facts)
    with db.session() as session:
        canonical_feature_count = session.execute(
            text(
                "SELECT count(*) FROM market.fact_versions "
                "WHERE series_id = ANY(:series_ids) "
                "  AND payload_schema_id IN "
                "      ('market.bbo.v1', 'market.depth_band.v1')"
            ),
            {"series_ids": [bbo_series_id, depth_series_id]},
        ).scalar_one()
    assert canonical_feature_count == len(bbo_facts) + len(depth_facts)
    feature_start = bbo_facts[0].bucket_start
    feature_end = bbo_facts[-1].bucket_end
    stored_bbo = market_structure_repository.read_bbo_features(
        series_id=bbo_series_id,
        start=feature_start,
        end=feature_end,
        known_at=datetime.now(UTC),
    )
    stored_depth = market_structure_repository.read_depth_features(
        series_id=depth_series_id,
        start=feature_start,
        end=feature_end,
        known_at=datetime.now(UTC),
    )
    assert [row.material_hash for row in stored_bbo] == [
        row.material_hash for row in bbo_facts
    ]
    assert sorted(row.material_hash for row in stored_depth) == sorted(
        row.material_hash for row in depth_facts
    )
    input_watermark = market_structure_repository.cross_stream_input_commit_seq(
        futures_bbo_series_id=bbo_series_id,
        spot_bbo_series_id=bbo_series_id,
        oi_series_id=None,
        funding_series_id=None,
        start=feature_start,
        end=feature_end,
        known_at=datetime.now(UTC),
    )
    assert 0 < input_watermark <= first_features.max_commit_seq
    assert market_data_repo.current_commit_seq() >= first_features.max_commit_seq

    replay = market_structure_repository.reconcile_book_replay(
        definition_id=definition_id,
        session_id=claim.session_id,
        snapshot_ids=[snapshots[0].snapshot_id],
        batch_ids=[batches[0].batch_id],
        final_state_hash=final_state_hash,
    )
    assert replay["equal"] is True
    assert market_structure_repository.list_book_checkpoints(
        definition_id=definition_id,
        session_id=claim.session_id,
    )[0]["state_hash"] == checkpoints[0].state_hash
    with db.session() as session:
        canonical_book_rows = session.execute(
            text(
                "SELECT external_event_component_key, payload_schema_id, "
                "       payload ->> 'event_type' AS event_type, "
                "       CAST(payload ->> 'entry_count' AS bigint) AS entry_count, "
                "       jsonb_array_length(payload -> 'entries') AS stored_entry_count "
                "FROM market.fact_rows "
                "WHERE series_id = :series_id "
                "  AND external_event_component_key = ANY(:component_ids)"
            ),
            {
                "series_id": claim.series_id,
                "component_ids": [snapshots[0].snapshot_id, batches[0].batch_id],
            },
        ).mappings().all()
        reconstruction_epoch = session.execute(
            text(
                "SELECT connection_epoch FROM market.book_reconstruction_state "
                "WHERE series_id = :series_id"
            ),
            {"series_id": claim.series_id},
        ).scalar_one()
    canonical_by_type = {row["event_type"]: row for row in canonical_book_rows}
    assert set(canonical_by_type) == {"snapshot", "update"}
    assert all(
        row["payload_schema_id"] == "market.l2_book.v1"
        and row["entry_count"] == row["stored_entry_count"]
        for row in canonical_book_rows
    )
    assert canonical_by_type["snapshot"]["entry_count"] == (
        len(snapshots[0].bids) + len(snapshots[0].asks)
    )
    assert canonical_by_type["update"]["entry_count"] == len(
        batches[0].event.mutations
    )
    assert reconstruction_epoch == last_fact.position.connection_epoch
    quality_event_id = market_structure_repository.record_quality_event(
        claim,
        connection_epoch=0,
        receive_ordinal=last_fact.position.receive_ordinal,
        channel="level2",
        classification="unknown_zero_delete",
        reason="fixture proves typed non-invalidating quality evidence",
        detected_at=last_fact.known_at,
        raw_record_id=last_fact.raw_record_id,
        sequence_after=last_fact.position.provider_sequence_num,
        evidence={"unknown_level_count": 1},
    )
    market_structure_repository.link_book_quality_event(
        claim,
        quality_event_id=quality_event_id,
        validity_interval_id=final_interval_id,
        link_role="observed_within",
        known_at=last_fact.known_at,
    )
    status = market_structure_repository.archive_status(definition_id=definition_id)
    assert status["book_reconstruction"]["snapshot_count"] == 1
    assert status["book_reconstruction"]["batch_count"] == 1
    assert status["book_reconstruction"]["mutation_count"] == len(
        batches[0].event.mutations
    )
    assert status["book_reconstruction"]["checkpoint_count"] == 1
    assert (
        status["book_reconstruction"]["checkpoint_high_water_id"]
        == checkpoints[0].checkpoint_id
    )
    assert (
        status["book_reconstruction"][
            "checkpoint_high_water_acknowledged_at"
        ]
        is not None
    )
    assert (
        status["book_reconstruction"]["counter_fact_high_water_commit_seq"]
        == first.max_commit_seq
    )
    assert status["book_reconstruction"]["counter_updated_at"] is not None
    assert status["quality_counts"]["unknown_zero_delete"] == 1
    reader_barrier = Barrier(8)

    def read_status_concurrently(_index: int) -> dict:
        reader_barrier.wait(timeout=10)
        return market_structure_repository.archive_status(
            definition_id=definition_id
        )

    with ThreadPoolExecutor(max_workers=8) as executor:
        concurrent_statuses = list(
            executor.map(
                read_status_concurrently,
                range(8),
            )
        )
    assert {
        (
            item["book_reconstruction"]["snapshot_count"],
            item["book_reconstruction"]["batch_count"],
            item["book_reconstruction"]["mutation_count"],
            item["book_reconstruction"]["checkpoint_count"],
        )
        for item in concurrent_statuses
    } == {(1, 1, len(batches[0].event.mutations), 1)}
    with db.session() as session:
        session.execute(
            text(
                "UPDATE market.book_operational_rollups "
                "SET fact_high_water_commit_seq = 0 "
                "WHERE series_id = :series_id"
            ),
            {"series_id": claim.series_id},
        )
    with pytest.raises(RuntimeError, match="market_book_operational_rollup_stale"):
        market_structure_repository.ingest_book_facts(claim, **ingest_kwargs)
    with pytest.raises(RuntimeError, match="market_book_operational_rollup_stale"):
        market_structure_repository.archive_status(definition_id=definition_id)
    with db.session() as session:
        session.execute(
            text(
                "UPDATE market.book_operational_rollups "
                "SET fact_high_water_commit_seq = :high_water "
                "WHERE series_id = :series_id"
            ),
            {
                "series_id": claim.series_id,
                "high_water": first.max_commit_seq,
            },
        )
        session.execute(
            text(
                "UPDATE market.book_operational_rollups "
                "SET checkpoint_high_water_id = 'stale-checkpoint' "
                "WHERE series_id = :series_id"
            ),
            {"series_id": claim.series_id},
        )
    with pytest.raises(RuntimeError, match="market_book_operational_rollup_stale"):
        market_structure_repository.archive_status(definition_id=definition_id)
    with db.session() as session:
        session.execute(
            text(
                "UPDATE market.book_operational_rollups "
                "SET checkpoint_high_water_id = :checkpoint_id "
                "WHERE series_id = :series_id"
            ),
            {
                "series_id": claim.series_id,
                "checkpoint_id": checkpoints[0].checkpoint_id,
            },
        )

    market_structure_repository.release(claim)
    with pytest.raises(MarketStructureOwnershipError, match="ownership_lost"):
        market_structure_repository.ingest_book_facts(claim, **ingest_kwargs)

    next_claim = market_structure_repository.claim_stream(
        definition_id=definition_id,
        owner_id="market-structure-l2-db-test-next-session",
        lease_seconds=600,
        bounded=True,
    )
    next_session_checkpoint = replace(
        checkpoints[0],
        source_position=replace(
            checkpoints[0].source_position,
            session_id=next_claim.session_id,
        ),
    )
    with pytest.raises(
        ValueError,
        match="market_book_checkpoint_archive_incomplete",
    ):
        market_structure_repository.commit_book_checkpoint(
            next_claim,
            checkpoint=next_session_checkpoint,
            encoded=checkpoint_encoded,
            acknowledgement=checkpoint_ack,
            source_manifest_ids=[compacted_archive.manifest_id],
        )
    market_structure_repository.release(next_claim)
