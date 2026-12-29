from __future__ import annotations

import asyncio
import gzip
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from data_providers.streams.coinbase import CoinbaseMessageParser
from data_providers.streams.contracts import ProviderRawMessage
from market_data.archive import (
    DurableRawSpoolSegment,
    FilesystemRawArchiveObjectStore,
)
from market_data.structure import ProductContract, RawStreamRecord
from market_data.stream_quality import normalize_stream_quality_classification
from portal.backend.service.market.continuous_stream_collector import (
    CoinbaseContinuousTransportAdapter,
    CoinbaseLevel2BookProjectionAdapter,
    CoinbaseMarketTradeProjectionAdapter,
    ContinuousMarketStructureCollector,
    ContinuousStreamRuntime,
    _EpochProjectionState,
    _ProjectionResync,
    _SegmentCheckpoint,
    _SessionEventWriter,
    live_spool_tracker,
)
from portal.backend.service.market.market_structure_service import _CaptureAnalyzer
from portal.backend.service.storage.repos.market_structure import StreamClaim


def _claim(
    *,
    session_id: str,
    definition_id: str = "definition-a",
) -> StreamClaim:
    return StreamClaim(
        definition_id=definition_id,
        definition_generation=1,
        source_id=1,
        series_id=2,
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        provider_product_id="BTC-USD",
        channels=("market_trades", "heartbeats"),
        auth_mode="public",
        contract_version="market.market_trade.v1",
        max_spool_bytes=1024**3,
        max_segment_bytes=1024**2,
        config={
            "product_definition_version_id": (
                "coinbase.BTC-USD.product_contract.v1"
            )
        },
        owner_id="worker",
        lease_token="token",
        lease_generation=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=10),
        session_id=session_id,
    )


def test_coinbase_transport_normalizes_provider_level2_channel_alias() -> None:
    transport = CoinbaseContinuousTransportAdapter()

    assert transport.observed_channel(b'{"channel":"l2_data"}') == "level2"
    assert transport.observed_channel(b'{"channel":"market_trades"}') == (
        "market_trades"
    )


def _l2_claim(*, session_id: str) -> StreamClaim:
    return StreamClaim(
        definition_id="definition-l2",
        definition_generation=1,
        source_id=1,
        series_id=2,
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        provider_product_id="BTC-USD",
        channels=("level2", "heartbeats"),
        auth_mode="public",
        contract_version="market.l2_book.v1",
        max_spool_bytes=1024**3,
        max_segment_bytes=1024**2,
        config={
            "product_definition_version_id": "coinbase.BTC-USD.product_contract.v1",
            "provider_size_unit": "base",
            "bbo_series_id": 3,
            "depth_series_id": 4,
            "base_currency": "BTC",
            "quote_currency": "USD",
        },
        owner_id="worker",
        lease_token="token",
        lease_generation=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=10),
        session_id=session_id,
    )


class _RecoveryRepository:
    def __init__(self) -> None:
        self.events: list[dict] = []
        self.committed_records = 0
        self.closed_coverages = 0
        self.released = False
        self.quality: list[dict] = []
        self.trades = ()

    def claim_stream(self, **kwargs):
        assert kwargs["resume_session_id"] == "session-before-crash"
        assert kwargs["bounded"] is True
        return _claim(session_id=kwargs["resume_session_id"])

    def next_session_event_ordinal(self, _claim):
        return 4

    def append_session_event(self, _claim, **kwargs):
        self.events.append(dict(kwargs))
        return f"event-{kwargs['event_ordinal']}"

    def heartbeat(self, _claim, **_kwargs):
        return datetime.now(UTC)

    def commit_archive(self, _claim, *, records, **_kwargs):
        self.committed_records += len(records)
        return SimpleNamespace(manifest_id="manifest-recovered")

    def get_product_contract(self, _definition_version_id):
        return ProductContract(
            provider_product_id="BTC-USD",
            provider_size_unit="base",
            base_currency="BTC",
            quote_currency="USD",
            product_definition_version_id=(
                "coinbase.BTC-USD.product_contract.v1"
            ),
        )

    def record_quality_event(self, _claim, **kwargs):
        kwargs["classification"] = normalize_stream_quality_classification(
            kwargs["classification"]
        )
        self.quality.append(dict(kwargs))
        return f"quality-{len(self.quality)}"

    def ingest_trades(self, _claim, *, facts, **_kwargs):
        self.trades = tuple(facts)
        return SimpleNamespace(
            requested_count=len(self.trades),
            inserted_count=len(self.trades),
            noop_count=0,
            max_commit_seq=len(self.trades),
        )

    def close_open_session_coverages(self, _claim, **_kwargs):
        self.closed_coverages += 1
        return 1

    def release(self, _claim):
        self.released = True


class _DefinitionRecoveryRepository(_RecoveryRepository):
    def __init__(self, *, definition_id: str, session_id: str) -> None:
        super().__init__()
        self.definition_id = definition_id
        self.session_id = session_id

    def claim_stream(self, **kwargs):
        assert kwargs["definition_id"] == self.definition_id
        assert kwargs["resume_session_id"] == self.session_id
        assert kwargs["bounded"] is True
        return _claim(
            session_id=self.session_id,
            definition_id=self.definition_id,
        )


def _orphaned_heartbeat_segment(
    *,
    root: Path,
    definition_id: str,
    session_id: str,
) -> DurableRawSpoolSegment:
    segment = DurableRawSpoolSegment(
        root=root,
        definition_id=definition_id,
        session_id=session_id,
        connection_epoch=2,
        segment_ordinal=7,
    )
    message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=session_id,
        connection_epoch=2,
        receive_ordinal=1,
        received_at="2026-08-05T12:00:00Z",
        raw_frame=(
            '{"channel":"heartbeats","sequence_num":1,'
            '"events":[{"current_time":"2026-08-05T12:00:00Z"}]}'
        ),
    )
    segment.append(
        RawStreamRecord.from_provider_message(
            message,
            definition_id=definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id="BTC-USD",
            requested_channel="market_trades",
            observed_channel="heartbeats",
        )
    )
    segment.seal()
    return segment


def test_restart_recovery_repairs_archives_and_closes_prior_coverage(
    tmp_path: Path,
) -> None:
    spool_root = tmp_path / "spool"
    segment = DurableRawSpoolSegment(
        root=spool_root,
        definition_id="definition-a",
        session_id="session-before-crash",
        connection_epoch=2,
        segment_ordinal=7,
    )
    message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=segment.session_id,
        connection_epoch=2,
        receive_ordinal=1,
        received_at="2026-08-05T12:00:00Z",
        raw_frame=(
            '{"channel":"heartbeats","sequence_num":1,'
            '"events":[{"current_time":"2026-08-05T12:00:00Z"}]}'
        ),
    )
    segment.append(
        RawStreamRecord.from_provider_message(
            message,
            definition_id=segment.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id="BTC-USD",
            requested_channel="market_trades",
            observed_channel="heartbeats",
        )
    )
    segment.close()
    with segment.open_path.open("ab") as handle:
        handle.write(b'{"partial"')
        handle.flush()

    repository = _RecoveryRepository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    collector._recover_orphaned_spools_sync(
        definition={"id": "definition-a"},
        owner_id="worker",
        lease_seconds=90,
        spool_root=spool_root,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_root=tmp_path / "tmp",
        projection=CoinbaseMarketTradeProjectionAdapter(),
    )

    assert repository.committed_records == 1
    assert repository.closed_coverages == 1
    assert repository.released is True
    event_types = [item["event_type"] for item in repository.events]
    assert event_types == [
        "collector_restart_recovery_started",
        "spool_segment_recovered",
        "collector_restart_recovery_completed",
    ]
    truncated = repository.events[1]["evidence"]["truncated_tail_bytes"]
    assert truncated > 0
    assert repository.events[0]["evidence"]["incomplete_tail_bytes"] == {segment.spool_segment_id: truncated}
    assert not segment.open_path.exists()
    assert not segment.sealed_path.exists()


def test_concurrent_restart_recovery_opens_only_own_definition_spools(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spool_root = tmp_path / "spool"
    definitions = ("definition-a", "definition-b")
    segments = {
        definition_id: _orphaned_heartbeat_segment(
            root=spool_root,
            definition_id=definition_id,
            session_id=f"session-{definition_id}",
        )
        for definition_id in definitions
    }
    thread_scope = threading.local()
    observed_scopes: list[tuple[str, str]] = []
    observed_lock = threading.Lock()
    original_from_path = DurableRawSpoolSegment.from_path

    def _observed_from_path(path: Path, **kwargs) -> DurableRawSpoolSegment:
        probe = original_from_path(path, **kwargs)
        with observed_lock:
            observed_scopes.append(
                (str(thread_scope.definition_id), probe.definition_id)
            )
        return probe

    monkeypatch.setattr(
        DurableRawSpoolSegment,
        "from_path",
        staticmethod(_observed_from_path),
    )

    def _recover(definition_id: str) -> _DefinitionRecoveryRepository:
        thread_scope.definition_id = definition_id
        repository = _DefinitionRecoveryRepository(
            definition_id=definition_id,
            session_id=f"session-{definition_id}",
        )
        ContinuousMarketStructureCollector(
            repository=repository
        )._recover_orphaned_spools_sync(
            definition={"id": definition_id},
            owner_id=f"worker-{definition_id}",
            lease_seconds=90,
            spool_root=spool_root,
            object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
            temporary_root=tmp_path / "tmp",
            projection=CoinbaseMarketTradeProjectionAdapter(),
        )
        return repository

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(_recover, item) for item in definitions]
        repositories = [future.result(timeout=15) for future in futures]

    assert set(observed_scopes) == {
        ("definition-a", "definition-a"),
        ("definition-b", "definition-b"),
    }
    assert all(repository.committed_records == 1 for repository in repositories)
    assert all(repository.released is True for repository in repositories)
    assert all(not segment.sealed_path.exists() for segment in segments.values())


def test_restart_recovery_fails_when_scoped_spool_disappears_before_open(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    spool_root = tmp_path / "spool"
    segment = DurableRawSpoolSegment(
        root=spool_root,
        definition_id="definition-a",
        session_id="session-before-crash",
        connection_epoch=2,
    )
    segment.close()

    def _disappear(path: Path, **_kwargs) -> DurableRawSpoolSegment:
        Path(path).unlink()
        raise FileNotFoundError(path)

    monkeypatch.setattr(
        DurableRawSpoolSegment,
        "from_path",
        staticmethod(_disappear),
    )
    repository = _RecoveryRepository()
    with pytest.raises(RuntimeError) as exc_info:
        ContinuousMarketStructureCollector(
            repository=repository
        )._recover_orphaned_spools_sync(
            definition={"id": "definition-a"},
            owner_id="worker",
            lease_seconds=90,
            spool_root=spool_root,
            object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
            temporary_root=tmp_path / "tmp",
            projection=CoinbaseMarketTradeProjectionAdapter(),
        )

    assert repository.events == []
    assert repository.released is False
    assert str(exc_info.value) == (
        "continuous_collector_spool_disappeared_during_recovery: "
        f"definition_id=definition-a path={segment.open_path} "
        "phase=discovery_open"
    )
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)


def test_restart_recovery_quarantines_unknown_side_and_releases_spool(
    tmp_path: Path,
) -> None:
    spool_root = tmp_path / "spool"
    segment = DurableRawSpoolSegment(
        root=spool_root,
        definition_id="definition-a",
        session_id="session-before-crash",
        connection_epoch=2,
        segment_ordinal=7,
    )
    payload = {
        "channel": "market_trades",
        "timestamp": "2026-08-05T12:00:00Z",
        "sequence_num": 9,
        "events": [
            {
                "type": "update",
                "trades": [
                    {
                        "product_id": "BTC-USD",
                        "trade_id": "valid-1",
                        "price": "60000",
                        "size": "0.01",
                        "side": "BUY",
                        "time": "2026-08-05T12:00:00Z",
                    },
                    {
                        "product_id": "BTC-USD",
                        "trade_id": "unknown-1",
                        "price": "60000",
                        "size": "0.02",
                        "side": "UNKNOWN_ORDER_SIDE",
                        "time": "2026-08-05T12:00:00Z",
                    },
                ],
            }
        ],
    }
    message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=segment.session_id,
        connection_epoch=2,
        receive_ordinal=1,
        received_at="2026-08-05T12:00:01Z",
        raw_frame=json.dumps(payload, separators=(",", ":")),
    )
    segment.append(
        RawStreamRecord.from_provider_message(
            message,
            definition_id=segment.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id="BTC-USD",
            requested_channel="market_trades",
            observed_channel="market_trades",
        )
    )
    segment.seal()

    repository = _RecoveryRepository()
    ContinuousMarketStructureCollector(
        repository=repository
    )._recover_orphaned_spools_sync(
        definition={"id": "definition-a"},
        owner_id="worker",
        lease_seconds=90,
        spool_root=spool_root,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_root=tmp_path / "tmp",
        projection=CoinbaseMarketTradeProjectionAdapter(),
    )

    assert [fact.provider_trade_id for fact in repository.trades] == ["valid-1"]
    assert len(repository.quality) == 1
    assert repository.quality[0]["classification"] == (
        "provider_trade_side_unknown"
    )
    assert repository.quality[0]["evidence"]["quarantined_trade_count"] == 1
    assert repository.quality[0].get("coverage_interval_id") is None
    assert not segment.sealed_path.exists()


class _TradeFinalizationRepository(_RecoveryRepository):
    def __init__(self) -> None:
        super().__init__()
        self.coverages = []

    def append_coverage_version(self, _claim, *, coverage, **_kwargs):
        self.coverages.append(coverage)
        return f"coverage-{len(self.coverages)}"


@pytest.mark.parametrize("terminal", [False, True])
def test_continuous_trade_finalizer_quarantines_one_batch_and_invalidates_coverage(
    tmp_path: Path, terminal: bool,
) -> None:
    repository = _TradeFinalizationRepository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    claim = _claim(session_id="trade-quality-session")
    segment = DurableRawSpoolSegment(
        root=tmp_path / "spool",
        definition_id=claim.definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        segment_ordinal=0,
    )
    base = datetime.now(UTC) - timedelta(seconds=30)
    payloads = (
        {
            "channel": "subscriptions",
            "timestamp": base.isoformat(),
            "sequence_num": 0,
            "events": [
                {"subscriptions": {"market_trades": ["BTC-USD"]}}
            ],
        },
        {
            "channel": "heartbeats",
            "timestamp": (base + timedelta(milliseconds=1)).isoformat(),
            "sequence_num": 1,
            "events": [
                {"current_time": base.isoformat(), "heartbeat_counter": "1"}
            ],
        },
        {
            "channel": "market_trades",
            "timestamp": (base + timedelta(milliseconds=2)).isoformat(),
            "sequence_num": 2,
            "events": [
                {
                    "type": "snapshot",
                    "trades": [
                        {
                            "product_id": "BTC-USD",
                            "trade_id": "snapshot-1",
                            "price": "60000",
                            "size": "0.01",
                            "side": "BUY",
                            "time": (base - timedelta(seconds=1)).isoformat(),
                        }
                    ],
                }
            ],
        },
        {
            "channel": "market_trades",
            "timestamp": (base + timedelta(milliseconds=3)).isoformat(),
            "sequence_num": 3,
            "events": [
                {
                    "type": "update",
                    "trades": [
                        {
                            "product_id": "BTC-USD",
                            "trade_id": "valid-update",
                            "price": "60001",
                            "size": "0.01",
                            "side": "SELL",
                            "time": base.isoformat(),
                        },
                        {
                            "product_id": "BTC-USD",
                            "trade_id": "unknown-1",
                            "price": "60001",
                            "size": "0.02",
                            "side": "UNKNOWN_ORDER_SIDE",
                            "time": base.isoformat(),
                        },
                        {
                            "product_id": "BTC-USD",
                            "trade_id": "unknown-2",
                            "price": "60001",
                            "size": "0.03",
                            "side": "UNKNOWN_ORDER_SIDE",
                            "time": base.isoformat(),
                        },
                    ],
                }
            ],
        },
    )
    parser = CoinbaseMessageParser()
    analyzer = _CaptureAnalyzer(claim, primary_channel="market_trades")
    for ordinal, payload in enumerate(payloads, start=1):
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=0,
            receive_ordinal=ordinal,
            received_at=(base + timedelta(seconds=ordinal)).isoformat(),
            raw_frame=json.dumps(payload, separators=(",", ":")),
        )
        record = RawStreamRecord.from_provider_message(
            message,
            definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id=claim.provider_product_id,
            requested_channel="market_trades",
            observed_channel=str(payload["channel"]),
        )
        segment.append(record)
        analyzer.observe(
            record,
            parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={"raw_record_id": record.raw_record_id},
            ),
        )
    segment.seal()
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "trade_inserted": 0,
        "trade_noop": 0,
        "trade_rejected": 0,
    }
    states: dict[int, _EpochProjectionState] = {}

    collector._finalize_trade_segment(
        claim=claim,
        checkpoint=_SegmentCheckpoint(
            segment=segment,
            analysis=analyzer.finalize(),
            terminal=terminal,
            terminal_reason="test_stop",
            closing_session_event_id="stop-event" if terminal else None,
        ),
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_root=tmp_path / "tmp",
        event_writer=_SessionEventWriter(repository, claim),
        states=states,
        counters=counters,
    )

    assert [fact.provider_trade_id for fact in repository.trades] == [
        "snapshot-1",
        "valid-update",
    ]
    assert len(repository.quality) == 1
    rejection = repository.quality[0]
    assert rejection["classification"] == "provider_trade_side_unknown"
    assert rejection["evidence"]["quarantined_trade_count"] == 2
    assert rejection["coverage_interval_id"] == repository.coverages[-1].interval_id
    assert repository.coverages[-1].status.value == "invalid"
    assert repository.coverages[-1].gap_quality_event_ids == ("quality-1",)
    assert counters["trade_rejected"] == 2
    assert counters["trade_inserted"] == 2
    assert repository.coverages[-1].closing_effective_at == (
        repository.coverages[-1].last_effective_at
    )
    assert repository.coverages[-1].closing_evidence["reason"] == (
        "test_stop" if terminal else "projection_invalidated"
    )
    assert (states == {}) is terminal
    assert not segment.sealed_path.exists()


@pytest.mark.parametrize("outcome", ["disconnect", "stop", "lease_lost", "cancel"])
def test_live_event_renews_only_while_waiting_for_a_book_ordinal(outcome):
    from threading import Event
    from data_providers.streams.runtime import ContinuousStreamPolicy
    from portal.backend.service.storage.repos.market_structure import MarketStructureOwnershipError

    claim = replace(_l2_claim(session_id="managed"), segmented_book=True)
    policy = ContinuousStreamPolicy(heartbeat_seconds=0.01)
    publishing, release, renewed = Event(), Event(), Event()
    ordinals, beats = [], []

    class Repository:
        def ingest_book_facts(self, owner, *, source_segment):
            assert owner is claim
            publishing.set()
            assert release.wait(3)
            ordinals.append(source_segment["event_ordinal"])

        def heartbeat(self, owner, *, lease_seconds):
            assert owner is claim and lease_seconds == 90
            beats.append(lease_seconds)
            if outcome == "lease_lost":
                raise MarketStructureOwnershipError("lost")
            if outcome == "cancel":
                renewed.set()
                assert release.wait(3)
            else:
                release.set()

        def append_session_event(self, owner, **event):
            assert owner is claim
            ordinals.append(event["event_ordinal"])
            return "closed"

    async def scenario():
        writer = _SessionEventWriter(Repository(), claim, initial_ordinal=7)
        finalizer = asyncio.create_task(asyncio.to_thread(
            writer.commit_book_segment, source_segment={}, ingest_options={},
        ))
        try:
            assert await asyncio.to_thread(publishing.wait, 2)
            event = asyncio.create_task(writer.append_live(
                policy, connection_epoch=0, occurred_at=datetime.now(UTC),
                event_type="provider_disconnected" if outcome == "disconnect" else "continuous_capture_stopped",
            ))
            if outcome == "lease_lost":
                with pytest.raises(MarketStructureOwnershipError, match="lost"):
                    await event
            elif outcome == "cancel":
                assert await asyncio.to_thread(renewed.wait, 2)
                event.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await event
            else:
                assert await event == "closed"
        finally:
            release.set()
            await finalizer

    asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    assert beats
    if outcome in {"lease_lost", "cancel"}:
        assert len(beats) == 1 and ordinals == [7]
    else:
        assert ordinals == [7, 8]


@pytest.mark.parametrize("finish", ["released", "timed_out"])
def test_live_event_settles_the_waiter_before_interruption(finish):
    from threading import Event
    from data_providers.streams.runtime import ContinuousStreamPolicy

    entered, resume = Event(), Event()
    events = []

    class Repository:
        def append_session_event(self, owner, **event):
            events.append((event["event_ordinal"], event["event_type"]))
            return "ok"

    class Writer(_SessionEventWriter):
        def append(self, **event):
            if event["event_type"] == "provider_disconnected":
                entered.set()
                assert resume.wait(3)
            return super().append(**event)

    async def scenario():
        writer = Writer(Repository(), _l2_claim(session_id="managed"))
        policy = ContinuousStreamPolicy(heartbeat_seconds=0.02)
        details = dict(connection_epoch=0, occurred_at=datetime.now(UTC))
        task = asyncio.create_task(writer.append_live(
            policy, event_type="provider_disconnected", **details,
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            with pytest.raises(asyncio.CancelledError):
                if finish == "timed_out":
                    with writer._lock:
                        resume.set()
                        await task
                else:
                    resume.set()
                    await task
        finally:
            resume.set()
        writer.append(event_type="interrupted", **details)

    asyncio.run(asyncio.wait_for(scenario(), timeout=5))
    assert events == ([(0, "interrupted")] if finish == "timed_out" else [
        (0, "provider_disconnected"), (1, "interrupted"),
    ])


def test_terminal_finalizer_drain_renews_fencing_lease() -> None:
    class _Repository:
        def __init__(self) -> None:
            self.heartbeat_count = 0

        def heartbeat(self, _claim, *, lease_seconds):
            assert lease_seconds == 90.0
            self.heartbeat_count += 1
            return datetime.now(UTC) + timedelta(seconds=lease_seconds)

    async def scenario() -> int:
        repository = _Repository()
        collector = ContinuousMarketStructureCollector(repository=repository)
        queue: asyncio.Queue[object | None] = asyncio.Queue()
        await queue.put(object())

        async def slow_finalizer() -> None:
            checkpoint = await queue.get()
            assert checkpoint is not None
            await asyncio.sleep(0.05)
            queue.task_done()
            sentinel = await queue.get()
            assert sentinel is None
            queue.task_done()

        finalizer = asyncio.create_task(slow_finalizer())
        await collector._drain_finalizer(
            queue,
            finalizer,
            claim=_claim(session_id="session-drain"),
            heartbeat_seconds=0.01,
            lease_seconds=90.0,
        )
        return repository.heartbeat_count

    assert asyncio.run(scenario()) >= 1


def test_terminal_checkpoint_retires_only_its_connection_epoch_state() -> None:
    collector = ContinuousMarketStructureCollector(repository=object())
    claim = _claim(session_id="session-a")
    first = object()
    second = object()
    states = {1: first, 2: second}

    collector._retire_epoch_state(
        states=states,
        connection_epoch=1,
        claim=claim,
    )

    assert states == {2: second}
    with pytest.raises(RuntimeError, match="epoch_retirement_invalid"):
        collector._retire_epoch_state(states=states, connection_epoch=1, claim=claim)


class _Level2Repository:
    def __init__(self) -> None:
        self.archive_count = 0
        self.checkpoint_ids: list[str] = []
        self.book_ingests: list[dict] = []
        self.feature_count = 0
        self.quality: list[dict] = []
        self.events: list[dict] = []
        self.manifests: list[dict] = []
        self.checkpoint_rows: list[dict] = []
        self.validity_openings: dict[str, dict] = {}
        self.reconstruction: dict | None = None

    def commit_archive(self, _claim, *, encoded, acknowledgement, records):
        self.archive_count += 1
        manifest_id = f"manifest-{self.archive_count}"
        self.manifests.append(
            {
                "id": manifest_id,
                "connection_epoch": records[0].connection_epoch,
                "spool_segment_id": encoded.spool_segment_id,
                "object_key": acknowledgement.object_key,
                "object_sha256": acknowledgement.sha256,
            }
        )
        return SimpleNamespace(manifest_id=manifest_id)

    def commit_book_checkpoint(
        self, _claim, *, checkpoint, encoded, acknowledgement, **_kwargs
    ):
        self.checkpoint_ids.append(checkpoint.checkpoint_id)
        self.checkpoint_rows.append(
            {
                "id": checkpoint.checkpoint_id,
                "series_id": checkpoint.series_id,
                "validity_interval_id": checkpoint.validity_interval_id,
                "reconstruction_version": "coinbase_advanced_trade_l2_absolute.v1",
                "product_definition_version_id": (
                    checkpoint.product_definition_version_id
                ),
                "provider_size_unit": checkpoint.provider_size_unit.value,
                "session_id": checkpoint.source_position.session_id,
                "connection_epoch": checkpoint.source_position.connection_epoch,
                "provider_sequence_num": (
                    checkpoint.source_position.provider_sequence_num
                ),
                "receive_ordinal": checkpoint.source_position.receive_ordinal,
                "event_ordinal": checkpoint.source_position.event_ordinal,
                "effective_at": checkpoint.effective_at,
                "known_at": checkpoint.known_at,
                "state_hash": checkpoint.state_hash,
                "object_key": acknowledgement.object_key,
                "object_sha256": acknowledgement.sha256,
                "content_fingerprint": checkpoint.content_fingerprint,
                "byte_count": encoded.byte_count,
                "format": "parquet",
                "compression": "zstd",
                "schema_version": "market.book_checkpoint_levels.v1",
                "level_count": encoded.level_count,
                "bid_level_count": len(checkpoint.bids),
                "ask_level_count": len(checkpoint.asks),
                "mutation_count_since_prior": (
                    checkpoint.mutation_count_since_prior
                ),
            }
        )
        return True

    def ingest_book_facts(self, _claim, **kwargs):
        captured = {
            **kwargs,
            "snapshots": tuple(kwargs["snapshots"]),
            "batches": tuple(kwargs["batches"]),
            "validity_versions": tuple(kwargs["validity_versions"]),
        }
        self.book_ingests.append(captured)
        for validity in captured["validity_versions"]:
            if validity.revision != 1:
                continue
            self.validity_openings[validity.interval_id] = {
                "id": validity.version_id,
                "interval_id": validity.interval_id,
                "revision": validity.revision,
                "series_id": validity.series_id,
                "reconstruction_version": "coinbase_advanced_trade_l2_absolute.v1",
                "status": validity.status.value,
                "ordering_assurance": validity.ordering_assurance.value,
                "opening_snapshot_id": validity.opening_snapshot_id,
                "opening_session_id": validity.opening_position.session_id,
                "opening_connection_epoch": (
                    validity.opening_position.connection_epoch
                ),
                "opening_sequence_num": (
                    validity.opening_position.provider_sequence_num
                ),
                "opening_receive_ordinal": (
                    validity.opening_position.receive_ordinal
                ),
                "opening_event_ordinal": validity.opening_position.event_ordinal,
                "opening_effective_at": validity.opening_effective_at,
                "opening_known_at": validity.opening_known_at,
                "last_session_id": validity.last_valid_position.session_id,
                "last_connection_epoch": (
                    validity.last_valid_position.connection_epoch
                ),
                "last_sequence_num": (
                    validity.last_valid_position.provider_sequence_num
                ),
                "last_receive_ordinal": (
                    validity.last_valid_position.receive_ordinal
                ),
                "last_event_ordinal": validity.last_valid_position.event_ordinal,
                "last_valid_effective_at": validity.last_valid_effective_at,
                "last_state_hash": validity.last_state_hash,
                "known_at": validity.known_at,
            }
        self.reconstruction = {
            "definition_id": _claim.definition_id,
            "session_id": _claim.session_id,
            "connection_epoch": kwargs["final_connection_epoch"],
            "lifecycle": kwargs["lifecycle"].value,
            "validity_interval_id": kwargs["final_validity_interval_id"],
            "checkpoint_id": kwargs["checkpoint_id"],
            "provider_sequence_num": kwargs["final_sequence_num"],
            "receive_ordinal": kwargs["final_receive_ordinal"],
            "event_ordinal": kwargs["final_event_ordinal"],
            "state_hash": kwargs["final_state_hash"],
        }
        return SimpleNamespace(
            inserted_snapshot_count=len(captured["snapshots"]),
            noop_snapshot_count=0,
            inserted_batch_count=len(captured["batches"]),
            noop_batch_count=0,
            inserted_validity_count=len(captured["validity_versions"]),
            max_commit_seq=len(self.book_ingests),
        )

    def ingest_market_state_features(self, **kwargs):
        count = sum(len(tuple(values)) for values in kwargs.values())
        self.feature_count += count
        return SimpleNamespace(inserted_count=count, noop_count=0)

    def record_quality_event(self, _claim, **kwargs):
        kwargs["classification"] = normalize_stream_quality_classification(
            kwargs["classification"]
        )
        self.quality.append(dict(kwargs))
        return f"quality-{len(self.quality)}"

    def link_book_quality_event(self, _claim, **_kwargs):
        return None

    def append_session_event(self, _claim, **kwargs):
        self.events.append(dict(kwargs))
        return f"event-{kwargs['event_ordinal']}"

    def book_segment_publication(self, *, connection_epoch, spool_segment_id, **_kwargs):
        return next((
            e for e in self.events if e["event_type"] == "book_segment_canonicalized"
            and e["connection_epoch"] == connection_epoch
            and e["evidence"]["spool_segment_id"] == spool_segment_id
        ), None)

    def get_book_reconstruction_state(self, **kwargs):
        if self.reconstruction is None:
            return None
        if (
            self.reconstruction["definition_id"] != kwargs["definition_id"]
            or self.reconstruction["session_id"] != kwargs["session_id"]
            or self.reconstruction["connection_epoch"]
            != kwargs["connection_epoch"]
        ):
            return None
        return dict(self.reconstruction)

    def get_book_fact_accepted_at(self, *, position, **_kwargs):
        expected = (
            int(position["connection_epoch"]),
            int(position["receive_ordinal"]),
            int(position["event_ordinal"]),
        )
        for ingest in reversed(self.book_ingests):
            for fact in (*ingest["snapshots"], *ingest["batches"]):
                actual = (
                    fact.event.position.connection_epoch,
                    fact.event.position.receive_ordinal,
                    fact.event.position.event_ordinal,
                )
                if actual == expected:
                    return fact.event.accepted_at
        return None

    def list_book_checkpoints(self, **_kwargs):
        return [dict(row) for row in self.checkpoint_rows]

    def get_book_validity_opening(self, *, interval_id, **_kwargs):
        row = self.validity_openings.get(interval_id)
        return dict(row) if row is not None else None

    def list_session_manifests(self, **_kwargs):
        return [dict(row) for row in self.manifests]


def _captured_l2_frames() -> tuple[bytes, bytes]:
    fixture = (
        Path(__file__).parents[1]
        / "fixtures/providers/coinbase/market_structure_phase0/raw_frames.json.gz"
    )
    with gzip.open(fixture, "rt", encoding="utf-8") as handle:
        rows = json.load(handle)["frames"]
    selected: list[bytes] = []
    for row in rows:
        payload = json.loads(row["raw_frame"])
        if payload.get("channel") != "l2_data":
            continue
        events = [
            event
            for event in payload.get("events", [])
            if event.get("product_id") == "BTC-USD"
        ]
        if not events:
            continue
        selected.append(row["raw_frame"].encode("utf-8"))
        if len(selected) == 2:
            return selected[0], selected[1]
    raise AssertionError("fixture does not contain two BTC-USD Level 2 frames")


def test_projection_resync_fences_old_epochs_and_throttles_empty_books() -> None:
    signal = _ProjectionResync(requested_epoch=8)
    assert not signal.take(9, 0.0)  # Old finalizer finished after reconnect.
    signal.requested_epoch = 9
    assert signal.take(9, 0.0)
    assert not signal.take(9, 301.0)  # Consumed exactly once.
    signal.requested_epoch = 10
    assert not signal.take(10, 299.99)
    assert signal.take(10, 300.0)


@pytest.mark.parametrize("scenario", ["restored", "disabled", "maintenance"])
def test_level2_mass_delete_requires_fresh_snapshot_with_continued_raw_capture(
    tmp_path: Path, scenario: str,
) -> None:
    # December 25 shape: an atomic update removes both sides, then an
    # ordinary update refills them while the connection remains healthy.
    reconnect_enabled = scenario != "disabled"
    policy = {
        "reconnect_policy": {
            "initial_backoff_seconds": 0,
            "reconnect_enabled": reconnect_enabled,
        },
        "max_inflight_segments": 12,
    }
    base = _l2_claim(session_id="l2-reset")
    claim = replace(
        base, max_segment_bytes=1024,
        config={**base.config, "runtime_policy": policy},
    )

    class Repository(_Level2Repository):
        def list_stream_definitions(self, **_kwargs):
            return [{"id": claim.definition_id, **vars(claim)}]

        def claim_stream(self, **_kwargs):
            return claim

        def heartbeat(self, *_args, **_kwargs):
            return datetime.now(UTC)

        def release(self, _claim):
            pass

    repository = Repository()

    class Stream:
        epoch = -1
        stopped = False

        async def connect(self):
            self.epoch += 1
            return self.epoch

        async def subscribe(self, _subscriptions):
            pass

        async def close(self):
            pass

        async def raw_messages(self):
            for ordinal in range(1, 8):
                if ordinal >= 4:
                    # Pace the fake socket behind the prior sealed segment.
                    # The next receive may already be in flight on invalidation.
                    while sum(
                        e["event_type"] == "book_segment_canonicalized"
                        and e["connection_epoch"] == self.epoch
                        for e in repository.events
                    ) < ordinal - 2:
                        await asyncio.sleep(0.001)
                timestamp = f"2026-12-25T22:0{5 + self.epoch}:0{ordinal}Z"
                erase = self.epoch == 0 and ordinal == 2
                frame = {
                    "channel": "l2_data",
                    "timestamp": timestamp,
                    "sequence_num": ordinal - 1,
                    "events": [{
                        "type": "snapshot" if ordinal == 1 else "update",
                        "product_id": claim.provider_product_id,
                        "updates": [
                            {
                                "side": side, "price_level": price,
                                "new_quantity": "0" if erase else str(ordinal),
                                "event_time": timestamp,
                            }
                            for side, price in (("bid", "100"), ("offer", "101"))
                        ],
                    }],
                }
                if scenario == "maintenance" and self.epoch == 1 and ordinal == 1:
                    frame["events"][0]["updates"] = []
                self.stopped = ordinal == 7 or (
                    scenario == "restored" and self.epoch == 1 and ordinal == 2
                )
                yield ProviderRawMessage.build(
                    provider=claim.provider, venue=claim.venue,
                    stream_session_id=claim.session_id,
                    connection_epoch=self.epoch, receive_ordinal=ordinal,
                    received_at=timestamp, raw_frame=json.dumps(frame),
                )

    stream = Stream()
    result = asyncio.run(asyncio.wait_for(
        ContinuousStreamRuntime(repository=repository).run(
            definition_id=claim.definition_id, owner_id=claim.owner_id,
            stop_requested=lambda: stream.stopped, bounded_validation=False,
            storage_root=tmp_path, projection=CoinbaseLevel2BookProjectionAdapter(),
            transport=CoinbaseContinuousTransportAdapter(stream_factory=lambda **_: stream),
        ),
        timeout=10,
    ))
    assert result["reconnects"] == int(reconnect_enabled)
    assert result["raw_records"] == repository.archive_count
    assert result["spool_backlog_bytes"] == 0
    assert result["book_snapshots"] == 1 + int(scenario == "restored")
    assert result["book_batches"] == int(scenario == "restored")
    assert any(q["classification"] == "update_before_snapshot" for q in repository.quality)
    invalid = repository.book_ingests[1]["validity_versions"][0]
    assert invalid.status.value == "closed_invalidated"
    assert invalid.closing_position.receive_ordinal == 2
    disconnects = [e for e in repository.events if e["event_type"] == "provider_disconnected"]
    if reconnect_enabled:
        assert [e["reason"] for e in disconnects] == ["projection_resync_required"]
        assert any(q["classification"] == "disconnect" for q in repository.quality)
    else:
        assert not disconnects
        assert result["raw_records"] == 7
    if scenario == "restored":
        snapshot = repository.book_ingests[-2]["snapshots"][0]
        assert snapshot.event.position.connection_epoch == 1
    else:
        assert repository.reconstruction["lifecycle"] == "invalid"


@pytest.mark.parametrize("during_close", [False, True])
def test_stop_during_failed_rollover_append_preserves_unconfirmed_frame(
    tmp_path, monkeypatch, during_close,
):
    import os

    claim = replace(_l2_claim(session_id="l2-fsync"), max_segment_bytes=1024)
    frames = _captured_l2_frames()
    stop = threading.Event()

    class Repository(_Level2Repository):
        def list_stream_definitions(self, **_kwargs):
            return [{"id": claim.definition_id, **vars(claim)}]

        def claim_stream(self, **_kwargs):
            return claim

        def heartbeat(self, *_args, **_kwargs):
            return datetime.now(UTC)

        def release(self, _claim):
            self.released = True

    class Stream:
        async def connect(self):
            return 0

        async def subscribe(self, _subscriptions):
            pass

        async def close(self):
            # Let an in-flight ledger scan finish after the failed write.
            # It can account for bytes without proving which records they hold.
            tracker = live_spool_tracker(asyncio.current_task())
            if during_close and stop.is_set() and tracker is not None:
                tracker.reconcile()

        async def raw_messages(self):
            for i, frame in enumerate(frames, start=1):
                yield ProviderRawMessage.build(
                    provider=claim.provider, venue=claim.venue, stream_session_id=claim.session_id,
                    connection_epoch=0, receive_ordinal=i, received_at=datetime.now(UTC), raw_frame=frame,
                )

    append = DurableRawSpoolSegment.append
    fsync = os.fsync

    def append_with_failed_flush(segment, record):
        if record.receive_ordinal != 2:
            return append(segment, record)

        def fail_flush(fd):
            if fd == segment._descriptor:
                stop.set()
                raise OSError("injected_spool_flush_failure")
            fsync(fd)

        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", fail_flush)
            append(segment, record)

    monkeypatch.setattr(DurableRawSpoolSegment, "append", append_with_failed_flush)
    repository = Repository()
    with pytest.raises(OSError, match="injected_spool_flush_failure"):
        asyncio.run(asyncio.wait_for(
            ContinuousStreamRuntime(repository=repository).run(
                definition_id=claim.definition_id, owner_id=claim.owner_id,
                stop_requested=stop.is_set, bounded_validation=False, storage_root=tmp_path,
                projection=CoinbaseLevel2BookProjectionAdapter(),
                transport=CoinbaseContinuousTransportAdapter(stream_factory=lambda **_: Stream()),
            ),
            timeout=10,
        ))
    assert repository.released and repository.archive_count == 1
    events = {e["event_type"] for e in repository.events}
    assert "failed" in events
    assert not events.intersection({"continuous_capture_stopped", "provider_disconnected"})
    assert not list(tmp_path.rglob("*.sealed"))
    assert sum(e["event_type"] == "book_segment_canonicalized" for e in repository.events) == 1
    path, = tmp_path.rglob("*.open")
    saved, = DurableRawSpoolSegment.from_path(path).records()
    assert saved.receive_ordinal == 2 and saved.raw_frame == frames[1]


def test_continuous_level2_empty_snapshot_advances_spool_without_book_facts(
    tmp_path: Path, monkeypatch,
) -> None:
    from portal.backend.service.market import continuous_stream_collector as capture

    computed = []
    derive = capture.derive_book_features

    def observe(*args, **kwargs):
        computed.append(kwargs["computed_at"].isoformat())
        return derive(*args, **kwargs)

    monkeypatch.setattr(capture, "derive_book_features", observe)
    repository = _Level2Repository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    claim = _l2_claim(session_id="l2-empty-snapshot-session")
    states: dict[int, _EpochProjectionState] = {}
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "book_snapshots": 0,
        "book_batches": 0,
        "book_mutations": 0,
        "book_checkpoints": 0,
        "book_features": 0,
    }
    event_writer = _SessionEventWriter(repository, claim)
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    segment_ordinal = 0

    def finalize(
        raw_frame: bytes,
        *,
        connection_epoch: int,
        receive_ordinal: int,
        received_at: str,
        terminal: bool = False,
        preserve_existing_fact_clocks: bool = False,
    ) -> tuple[RawStreamRecord, DurableRawSpoolSegment]:
        nonlocal segment_ordinal
        segment = DurableRawSpoolSegment(
            root=tmp_path / "spool",
            definition_id=claim.definition_id,
            session_id=claim.session_id,
            connection_epoch=connection_epoch,
            segment_ordinal=segment_ordinal,
        )
        segment_ordinal += 1
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=connection_epoch,
            receive_ordinal=receive_ordinal,
            received_at=received_at,
            raw_frame=raw_frame,
        )
        record = RawStreamRecord.from_provider_message(
            message,
            definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id=claim.provider_product_id,
            requested_channel="level2",
            observed_channel="l2_data",
        )
        segment.append(record)
        segment.seal()
        parser = CoinbaseMessageParser()
        analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
        analyzer.observe(
            record,
            parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={"raw_record_id": record.raw_record_id},
            ),
        )
        collector._finalize_level2_segment(
            claim=claim,
            checkpoint=_SegmentCheckpoint(
                segment=segment,
                analysis=analyzer.finalize(),
                terminal=terminal,
                terminal_reason=("provider_reconnect" if terminal else None),
                closing_session_event_id=None,
            ),
            object_store=object_store,
            temporary_root=tmp_path / "tmp",
            event_writer=event_writer,
            states=states,
            counters=counters,
            preserve_existing_fact_clocks=preserve_existing_fact_clocks,
        )
        return record, segment

    snapshot_frame = _captured_l2_frames()[0]
    finalize(
        snapshot_frame,
        connection_epoch=0,
        receive_ordinal=1,
        received_at="2026-10-24T11:46:24.912834Z",
    )
    assert states[0].book_reducer.lifecycle.value == "valid"
    features_before_empty = repository.feature_count
    empty_frame = json.dumps(
        {
            "channel": "l2_data",
            "timestamp": "2026-10-24T11:47:22.103800729Z",
            "sequence_num": 230,
            "events": [
                {
                    "type": "snapshot",
                    "product_id": "BTC-USD",
                    "updates": [],
                }
            ],
        },
        separators=(",", ":"),
    ).encode("utf-8")
    empty_record, empty_segment = finalize(
        empty_frame,
        connection_epoch=0,
        receive_ordinal=2,
        received_at="2026-10-24T11:47:22.263797Z",
        terminal=True,
        preserve_existing_fact_clocks=True,
    )

    empty_ingest = repository.book_ingests[-1]
    assert empty_ingest["lifecycle"].value == "invalid"
    assert empty_ingest["snapshots"] == ()
    assert empty_ingest["batches"] == ()
    assert empty_ingest["final_state_hash"] is None
    assert repository.feature_count == features_before_empty
    assert any(
        row.status.value == "closed_invalidated"
        for row in empty_ingest["validity_versions"]
    )
    empty_quality = repository.quality[-1]
    assert empty_quality["classification"] == "book_invalid"
    assert empty_quality["raw_record_id"] == empty_record.raw_record_id
    assert empty_quality["detected_at"] == empty_record.received_at
    assert empty_quality["evidence"]["cause"] == "provider_empty_l2_snapshot"
    assert empty_quality["evidence"]["update_count"] == 0
    assert empty_quality["evidence"]["projection_state"] == (
        "book_unavailable_awaiting_fresh_snapshot"
    )
    assert 0 not in states
    assert not empty_segment.sealed_path.exists()

    finalize(
        snapshot_frame,
        connection_epoch=1,
        receive_ordinal=1,
        received_at="2026-10-24T11:48:00Z",
    )
    assert states[1].book_reducer.lifecycle.value == "valid"
    assert repository.book_ingests[-1]["snapshots"]
    assert repository.feature_count > features_before_empty
    receipts = [e for e in repository.events if e["event_type"] == "book_segment_canonicalized"]
    assert computed and [e["evidence"]["book_features_computed_at"] for e in receipts
                         if "book_features_computed_at" in e["evidence"]] == computed
    assert "book_features_computed_at" not in receipts[1]["evidence"]


def test_continuous_level2_malformed_frame_records_decode_error(
    tmp_path: Path,
) -> None:
    repository = _Level2Repository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    claim = _l2_claim(session_id="l2-malformed-session")
    segment = DurableRawSpoolSegment(
        root=tmp_path / "spool",
        definition_id=claim.definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        segment_ordinal=0,
    )
    raw_frame = json.dumps(
        {
            "channel": "l2_data",
            "timestamp": "2026-10-24T11:47:22Z",
            "sequence_num": 230,
            "events": [
                {
                    "type": "snapshot",
                    "product_id": "BTC-USD",
                    "updates": {"not": "an-array"},
                }
            ],
        },
        separators=(",", ":"),
    ).encode("utf-8")
    message = ProviderRawMessage.build(
        provider="COINBASE",
        venue="COINBASE_DIRECT",
        stream_session_id=claim.session_id,
        connection_epoch=0,
        receive_ordinal=1,
        received_at="2026-10-24T11:47:22.263797Z",
        raw_frame=raw_frame,
    )
    record = RawStreamRecord.from_provider_message(
        message,
        definition_id=claim.definition_id,
        spool_segment_id=segment.spool_segment_id,
        provider_product_id=claim.provider_product_id,
        requested_channel="level2",
        observed_channel="l2_data",
    )
    segment.append(record)
    segment.seal()
    events = CoinbaseMessageParser().parse_raw(
        raw_frame,
        received_at=record.received_at.isoformat(),
        raw_ref={"raw_record_id": record.raw_record_id},
    )
    analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
    analyzer.observe(record, events)
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "book_snapshots": 0,
        "book_batches": 0,
        "book_mutations": 0,
        "book_checkpoints": 0,
        "book_features": 0,
    }
    collector._finalize_level2_segment(
        claim=claim,
        checkpoint=_SegmentCheckpoint(
            segment=segment,
            analysis=analyzer.finalize(),
            terminal=False,
            terminal_reason=None,
            closing_session_event_id=None,
        ),
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_root=tmp_path / "tmp",
        event_writer=_SessionEventWriter(repository, claim),
        states={},
        counters=counters,
    )

    assert events[0].event_kind == "provider_malformed_message"
    assert repository.book_ingests[-1]["lifecycle"].value == "invalid"
    assert repository.quality[-1]["classification"] == "decode_error"
    assert repository.quality[-1]["raw_record_id"] == record.raw_record_id
    assert not segment.sealed_path.exists()


def test_continuous_level2_segments_preserve_state_and_close_restart_gap(
    tmp_path: Path,
) -> None:
    repository = _Level2Repository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    claim = _l2_claim(session_id="l2-session")
    states: dict[int, _EpochProjectionState] = {}
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "book_snapshots": 0,
        "book_batches": 0,
        "book_mutations": 0,
        "book_checkpoints": 0,
        "book_features": 0,
    }
    event_writer = _SessionEventWriter(repository, claim)
    parser = CoinbaseMessageParser()
    analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
    frames = _captured_l2_frames()
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")

    for ordinal, frame in enumerate(frames, start=1):
        segment = DurableRawSpoolSegment(
            root=tmp_path / "spool",
            definition_id=claim.definition_id,
            session_id=claim.session_id,
            connection_epoch=0,
            segment_ordinal=ordinal - 1,
        )
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=0,
            receive_ordinal=ordinal,
            received_at=datetime.now(UTC) + timedelta(milliseconds=ordinal),
            raw_frame=frame,
        )
        record = RawStreamRecord.from_provider_message(
            message,
            definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id=claim.provider_product_id,
            requested_channel="level2",
            observed_channel="l2_data",
        )
        segment.append(record)
        segment.seal()
        events = parser.parse_raw(
            frame,
            received_at=message.received_at,
            raw_ref={"raw_record_id": record.raw_record_id},
        )
        analyzer.observe(record, events)
        terminal = ordinal == len(frames)
        external_quality = (
            (
                {
                    "connection_epoch": 0,
                    "receive_ordinal": ordinal,
                    "channel": "level2",
                    "classification": "collector_restart_gap",
                    "reason": "test restart boundary",
                    "detected_at": datetime.now(UTC),
                    "raw_record_id": record.raw_record_id,
                    "sequence_before": analyzer.last_sequence,
                    "sequence_after": None,
                    "invalidating": True,
                    "evidence": {"restart_recovery": True},
                },
            )
            if terminal
            else ()
        )
        collector._finalize_level2_segment(
            claim=claim,
            checkpoint=_SegmentCheckpoint(
                segment=segment,
                analysis=analyzer.finalize(),
                terminal=terminal,
                terminal_reason="test_restart",
                closing_session_event_id=None,
                external_quality=external_quality,
            ),
            object_store=object_store,
            temporary_root=tmp_path / "tmp",
            event_writer=event_writer,
            states=states,
            counters=counters,
        )
        analyzer.quality.clear()

    assert repository.archive_count == 2
    assert counters["book_snapshots"] >= 1
    assert counters["book_batches"] >= 1
    assert counters["book_checkpoints"] >= 1
    assert repository.feature_count > 0
    assert repository.book_ingests[0]["lifecycle"].value == "valid"
    assert repository.book_ingests[-1]["lifecycle"].value == "invalid"
    assert any(
        row.status.value == "closed_invalidated"
        for row in repository.book_ingests[-1]["validity_versions"]
    )
    assert any(
        row["classification"] == "collector_restart_gap"
        for row in repository.quality
    )
    assert states == {}
    assert not tuple((tmp_path / "spool").rglob("*.open"))
    assert not tuple((tmp_path / "spool").rglob("*.sealed"))


def test_continuous_level2_restart_restores_checkpoint_plus_raw_delta(
    tmp_path: Path,
) -> None:
    repository = _Level2Repository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    claim = _l2_claim(session_id="l2-restore-session")
    segment = DurableRawSpoolSegment(
        root=tmp_path / "spool",
        definition_id=claim.definition_id,
        session_id=claim.session_id,
        connection_epoch=0,
        segment_ordinal=0,
    )
    parser = CoinbaseMessageParser()
    analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
    for ordinal, frame in enumerate(_captured_l2_frames(), start=1):
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=0,
            receive_ordinal=ordinal,
            received_at=datetime.now(UTC) + timedelta(milliseconds=ordinal),
            raw_frame=frame,
        )
        record = RawStreamRecord.from_provider_message(
            message,
            definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id=claim.provider_product_id,
            requested_channel="level2",
            observed_channel="l2_data",
        )
        segment.append(record)
        events = parser.parse_raw(
            frame,
            received_at=message.received_at,
            raw_ref={"raw_record_id": record.raw_record_id},
        )
        analyzer.observe(record, events)
    segment.seal()
    states: dict[int, _EpochProjectionState] = {}
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "book_snapshots": 0,
        "book_batches": 0,
        "book_mutations": 0,
        "book_checkpoints": 0,
        "book_features": 0,
    }
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    collector._finalize_level2_segment(
        claim=claim,
        checkpoint=_SegmentCheckpoint(
            segment=segment,
            analysis=analyzer.finalize(),
            terminal=False,
            terminal_reason=None,
            closing_session_event_id=None,
        ),
        object_store=object_store,
        temporary_root=tmp_path / "tmp",
        event_writer=_SessionEventWriter(repository, claim),
        states=states,
        counters=counters,
    )
    expected_hash = states[0].book_reducer.current_state_hash

    restored, _parser, _analyzer = collector._restore_level2_projection(
        claim=claim,
        connection_epoch=0,
        object_store=object_store,
        excluded_spool_segment_ids=set(),
    )

    assert restored.book_reducer is not None
    assert restored.book_reducer.current_state_hash == expected_hash
    assert restored.book_last_position is not None
    assert restored.book_last_position.receive_ordinal == 2
    assert restored.book_checkpoint_id == repository.checkpoint_ids[-1]


@pytest.mark.parametrize("failure", ["before_receipt", "before_ack", "before_discard"])
def test_continuous_level2_recovery_rewinds_partially_committed_spool(
    tmp_path: Path, monkeypatch, failure,
) -> None:
    """A retained spool can already be present in the disposable DB watermark."""

    repository = _Level2Repository()
    collector = ContinuousMarketStructureCollector(repository=repository)
    projection = CoinbaseLevel2BookProjectionAdapter()
    claim = _l2_claim(session_id="l2-partial-commit-session")
    object_store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    states: dict[int, _EpochProjectionState] = {}
    counters = {
        "manifests": 0,
        "quality_events": 0,
        "book_snapshots": 0,
        "book_batches": 0,
        "book_mutations": 0,
        "book_checkpoints": 0,
        "book_features": 0,
    }
    parser = CoinbaseMessageParser()
    analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
    event_writer = _SessionEventWriter(repository, claim)
    retained: DurableRawSpoolSegment | None = None
    state_before_retained: str | None = None

    for ordinal, frame in enumerate(_captured_l2_frames(), start=1):
        segment = DurableRawSpoolSegment(
            root=tmp_path / "spool",
            definition_id=claim.definition_id,
            session_id=claim.session_id,
            connection_epoch=0,
            segment_ordinal=ordinal - 1,
        )
        message = ProviderRawMessage.build(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            stream_session_id=claim.session_id,
            connection_epoch=0,
            receive_ordinal=ordinal,
            received_at=datetime.now(UTC) + timedelta(milliseconds=ordinal),
            raw_frame=frame,
        )
        record = RawStreamRecord.from_provider_message(
            message,
            definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id,
            provider_product_id=claim.provider_product_id,
            requested_channel="level2",
            observed_channel="l2_data",
        )
        segment.append(record)
        segment.seal()
        analyzer.observe(
            record,
            parser.parse_raw(
                frame,
                received_at=message.received_at,
                raw_ref={"raw_record_id": record.raw_record_id},
            ),
        )
        def finalize():
            collector._finalize_level2_segment(
                claim=claim,
                checkpoint=_SegmentCheckpoint(
                    segment=segment,
                    analysis=analyzer.finalize(),
                    terminal=False,
                    terminal_reason=None,
                    closing_session_event_id=None,
                ),
                object_store=object_store,
                temporary_root=tmp_path / "tmp",
                event_writer=event_writer,
                states=states,
                counters=counters,
            )

        if ordinal == 2:
            retained = segment

            def interrupted(*_args, **_kwargs):
                raise OSError("injected interruption")

            with monkeypatch.context() as patch:
                target, method = {
                    "before_receipt": (event_writer, "append"),
                    "before_ack": (segment, "mark_database_acknowledged"),
                    "before_discard": (segment, "discard_acknowledged_spool"),
                }[failure]
                patch.setattr(target, method, interrupted)
                with pytest.raises(OSError, match="injected interruption"):
                    finalize()
        else:
            finalize()
        analyzer.quality.clear()
        if ordinal == 1:
            state_before_retained = states[0].book_reducer.current_state_hash

    assert retained is not None
    assert retained.sealed_path.exists()
    assert repository.reconstruction is not None
    assert repository.reconstruction["receive_ordinal"] == 2
    original_batch_accepted_at = repository.book_ingests[-1]["batches"][
        0
    ].event.accepted_at

    entries = [(retained.sealed_path, DurableRawSpoolSegment.from_path(retained.sealed_path))]
    if failure != "before_receipt":
        before = retained.sealed_path.read_bytes()
        assert retained.ack_path.exists() == (failure == "before_discard")
        with pytest.raises(RuntimeError, match="continuous_l2_recovery_receipt_overlap"):
            projection.begin_recovery(collector, claim=claim, entries=entries, object_store=object_store)
        assert retained.sealed_path.read_bytes() == before
        assert len(repository.events) == 2
        return
    context = projection.begin_recovery(
        collector,
        claim=claim,
        entries=entries,
        object_store=object_store,
    )
    restored = collector._restore_level2_projection(
        claim=claim,
        connection_epoch=0,
        object_store=object_store,
        excluded_spool_segment_ids=context["excluded_spool_ids"],
        recovery_start_receive_ordinal=context["recovery_start_by_epoch"][0],
    )[0]

    assert restored.book_reducer is not None
    assert restored.book_reducer.current_state_hash == state_before_retained
    assert restored.book_last_position is not None
    assert restored.book_last_position.receive_ordinal == 1

    projection.recover_segment(
        collector,
        context=context,
        claim=claim,
        segment=entries[0][1],
        terminal=True,
        truncated_tail_bytes=0,
        object_store=object_store,
        temporary_root=tmp_path / "tmp",
        event_writer=event_writer,
        recovery_event_id="restart-event",
    )

    assert repository.reconstruction["receive_ordinal"] == 2
    assert repository.reconstruction["lifecycle"] == "invalid"
    assert (
        repository.book_ingests[-1]["batches"][0].event.accepted_at
        == original_batch_accepted_at
    )
    assert not retained.sealed_path.exists()
    assert len(repository.events) == 2


@pytest.mark.parametrize("bounded_validation", [False, True])
@pytest.mark.parametrize("separate_working", [False, True])
def test_continuous_runtime_accepts_registered_non_coinbase_transport_and_projection(
    tmp_path: Path, monkeypatch, separate_working, bounded_validation,
) -> None:
    from portal.backend.service.market import continuous_stream_collector as capture

    # One heartbeat falls due with a completed receive. Only the live reader
    # may continue on an already verified, unextended lease.
    elapsed = 0.0
    monkeypatch.setattr(capture, "time", SimpleNamespace(monotonic=lambda: elapsed))
    checks = []
    working = tmp_path/"live" if separate_working else tmp_path
    if separate_working:
        monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(working))
    claim = StreamClaim(
        definition_id="future-provider-quotes",
        definition_generation=1,
        source_id=1,
        series_id=2,
        provider="FUTURE_PROVIDER",
        venue="DIRECT",
        provider_product_id="ABC-USD",
        channels=("quotes", "heartbeats"),
        auth_mode="public",
        contract_version="market.quote.v1",
        max_spool_bytes=1024**2,
        max_segment_bytes=1024,
        config={
            "runtime_policy": {
                "reconnect_policy": {
                    "initial_backoff_seconds": 0,
                    "max_backoff_seconds": 0.001,
                }
            }
        },
        owner_id="worker",
        lease_token="token",
        lease_generation=1,
        lease_expires_at=datetime.now(UTC) + timedelta(minutes=10),
        session_id="future-session",
    )

    class _Repository:
        def __init__(self):
            self.events = []
            self.released = False

        def list_stream_definitions(self, **_kwargs):
            return [
                {
                    "id": claim.definition_id,
                    "provider": claim.provider,
                    "venue": claim.venue,
                    "channels": claim.channels,
                    "config": claim.config,
                }
            ]

        def claim_stream(self, **_kwargs):
            return claim

        def append_session_event(self, _claim, **kwargs):
            self.events.append(dict(kwargs))
            return f"future-event-{len(self.events)}"

        def heartbeat(self, _claim, *, lease_seconds, receive_interval_seconds=None):
            checks.append((lease_seconds, receive_interval_seconds))
            if receive_interval_seconds is None:
                return datetime.now(UTC) + timedelta(seconds=lease_seconds)
            return None

        def release(self, _claim):
            self.released = True

    stop = {"requested": False}

    class _Stream:
        def __init__(self):
            self.connect_attempts = 0

        async def connect(self):
            self.owner = asyncio.current_task()
            self.tracker = live_spool_tracker(self.owner)
            self.connect_attempts += 1
            if self.connect_attempts == 1:
                raise ConnectionError("injected connect failure")
            return 0

        async def subscribe(self, _subscriptions):
            return None

        async def raw_messages(self):
            nonlocal elapsed
            elapsed = 11.0
            self.child_tracker = live_spool_tracker(asyncio.current_task())
            yield ProviderRawMessage.build(
                provider="FUTURE_PROVIDER",
                venue="DIRECT",
                stream_session_id=claim.session_id,
                connection_epoch=0,
                receive_ordinal=1,
                received_at="2026-08-20T12:00:00Z",
                raw_frame='{"channel":"quotes","bid":"10","ask":"11"}',
            )
            stop["requested"] = True

        async def close(self):
            return None

    class _Parser:
        def parse_raw(self, _raw_frame, **_kwargs):
            return ()

    stream = _Stream()

    class _Transport:
        transport_id = "future.websocket.v1"

        def supports(self, definition):
            return definition["provider"] == "FUTURE_PROVIDER"

        def create_stream(self, _claim):
            return stream

        def create_parser(self, _claim):
            return _Parser()

        def subscription(self, _claim):
            return object()

        def observed_channel(self, _raw_frame):
            return "quotes"

    class _Projection:
        projection_id = "market.quote_projection.v1"
        primary_channel = "quotes"
        channels = ("quotes", "heartbeats")
        disconnect_invalidates = False

        class _Analyzer:
            def __init__(self):
                self.raw_count = 0
                self.last_heartbeat_at = datetime.now(UTC)
                self.last_record = None
                self.last_sequence = None
                self.quality = []
                self.quotes = 0

            def observe(self, record, _events):
                self.raw_count += 1
                self.quotes += 1
                self.last_record = record

            def observe_idle(self, _now):
                return None

            def finalize(self):
                return {"quotes": self.quotes}

        def create_analyzer(self, _claim):
            return self._Analyzer()

        def counters(self):
            return {"quotes": 0}

        def finalize_segment(self, _runtime, **kwargs):
            kwargs["counters"]["quotes"] += kwargs["checkpoint"].analysis[
                "quotes"
            ]

        def begin_recovery(self, _runtime, **_kwargs):
            return None

        def recover_segment(self, _runtime, **_kwargs):
            raise AssertionError("no segment should be recovered")

        def complete_recovery(self, _runtime, **_kwargs):
            return {}

    repository = _Repository()
    with pytest.raises(ValueError, match="both transport and projection adapters"):
        asyncio.run(
            ContinuousStreamRuntime(repository=repository).run(
                definition_id=claim.definition_id,
                owner_id="worker",
                stop_requested=lambda: True,
                bounded_validation=False,
                storage_root=tmp_path,
            )
        )

    result = asyncio.run(
        ContinuousStreamRuntime(repository=repository).run(
            definition_id=claim.definition_id,
            owner_id="worker",
            stop_requested=lambda: stop["requested"],
            bounded_validation=bounded_validation,
            storage_root=tmp_path,
            transport=_Transport(),
            projection=_Projection(),
        )
    )

    assert result["status"] == "stopped"
    assert result["raw_records"] == 1
    assert result["quotes"] == 1
    assert checks == [(90.0, None if bounded_validation else 10.0)]
    assert stream.connect_attempts == 2
    assert stream.tracker.owns(root=working / "spool", definition_id=claim.definition_id)
    assert stream.child_tracker is None
    assert live_spool_tracker(stream.owner) is None
    assert repository.released is True
    assert [row["event_type"] for row in repository.events] == [
        "provider_disconnected",
        "connected",
        "subscription_sent",
        "continuous_capture_stopped",
    ]
    assert {row["connection_epoch"] for row in repository.events} == {0}
    assert (working/"spool").is_dir()
    assert (working/"tmp").is_dir()
    assert (tmp_path/"objects").is_dir()
    if separate_working:
        assert not (tmp_path/"spool").exists()
        assert not (tmp_path/"tmp").exists()
