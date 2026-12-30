"""Supervised, bounded-memory market-structure stream collection.

The bounded proof command intentionally keeps its short diagnostic lifecycle.
This module owns the long-lived path: one fenced session, rotating durable
segments, asynchronous canonicalization, reconnect epochs, and an explicit
stop predicate supplied by a generic worker supervisor.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import threading
import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Mapping, Optional, Protocol, Sequence

from core.storage_mounts import configured_working_root, require_configured_working_mount
from data_providers.providers.factory import get_provider
from data_providers.streams.coinbase import (
    CoinbaseAdvancedTradeStream,
    CoinbaseMessageParser,
)
from data_providers.streams.contracts import MarketSubscription
from data_providers.streams.runtime import ContinuousStreamPolicy
from market_data.archive import (
    DurableRawSpoolSegment,
    FilesystemRawArchiveObjectStore,
    SpoolBackpressureError,
    SpoolBacklogTracker,
    discover_spool_segments,
    publish_spool_archive,
    read_raw_archive_parquet,
)
from market_data.book_archive import (
    BOOK_CHECKPOINT_COMPRESSION,
    BOOK_CHECKPOINT_FORMAT,
    publish_book_checkpoint,
    restore_book_checkpoint_parquet,
)
from market_data.book_certification import book_contract
from market_data.market_state import (
    MarketStateValuationContract,
    derive_book_features,
    derive_response_features,
    derive_trade_flow_feature,
)
from market_data.order_book import (
    BOOK_CHECKPOINT_SCHEMA_VERSION,
    BOOK_RECONSTRUCTION_VERSION,
    BookLifecycle,
    BookSourcePosition,
    L2ProductContract,
    Level2BookReconstructor,
    translate_coinbase_l2_event,
)
from market_data.stream_enrollment import BookDeliveryRelease
from market_data.structure import (
    ArchiveStatus,
    CoverageStatus,
    OrderingAssurance,
    RawStreamRecord,
    TradeCoverageIntervalVersion,
    UnsupportedMarketTradeSideError,
    aggregate_trade_bucket,
    bucket_start_for,
    build_trade_coverage_interval_id,
    translate_coinbase_market_trade,
)

from ..storage.repos.fact_references import CanonicalBookPrefixBudgetExceeded
from ..storage.repos.market_structure import (
    MarketTradeConflictError,
    PostgresMarketStructureRepository,
    StreamClaim,
    market_structure_repository,
)
from .market_structure_service import (
    DEFAULT_STORAGE_ROOT,
    _CaptureAnalyzer,
    _observed_channel,
    _stable_hash,
)
from .book_projection import _empty_level2_snapshot_boundary
from .market_trade_quality import (
    QuarantinedTradeSide,
    build_trade_side_quarantine_quality,
)


logger = logging.getLogger(__name__)

_RECOVERY_LEASE_SECONDS = 600.0
_BOOK_PREFIX_CHUNKS_PER_ATTEMPT = 4
_BOOK_PREFIX_ATTEMPT_SECONDS = 20
# Keep automatic snapshot requests below the six-disconnect / 15 minute
# storm threshold, including during a prolonged exchange maintenance window.
_PROJECTION_RESYNC_INTERVAL_SECONDS = 300.0


@dataclass
class _ProjectionResync:
    """Event-loop handoff from the last acknowledged segment of this stream."""

    requested_epoch: int | None = None
    retry_at: float = 0.0

    def take(self, epoch: int, now: float) -> bool:
        if self.requested_epoch != epoch or now < self.retry_at:
            return False
        self.requested_epoch = None
        self.retry_at = now + _PROJECTION_RESYNC_INTERVAL_SECONDS
        return True


@dataclass(frozen=True)
class _SegmentCheckpoint:
    segment: DurableRawSpoolSegment
    analysis: Any
    terminal: bool
    terminal_reason: Optional[str]
    closing_session_event_id: Optional[str]
    external_quality: tuple[Mapping[str, Any], ...] = ()


@dataclass
class _EpochProjectionState:
    opening_session_event_id: Optional[str] = None
    opening_raw_record_id: Optional[str] = None
    opening_receive_ordinal: Optional[int] = None
    opening_effective_at: Optional[datetime] = None
    coverage_revision: int = 0
    persisted_quality_hashes: set[str] = field(default_factory=set)
    invalidating_quality_ids: list[str] = field(default_factory=list)
    next_bucket_start: dict[int, datetime] = field(default_factory=dict)
    book_reducer: Optional[Level2BookReconstructor] = None
    book_checkpoint_id: Optional[str] = None
    book_last_position: Optional[BookSourcePosition] = None


class _SessionOrdinalBusy(Exception):
    """The finalizer still owns the ordinal. No event has been attempted."""


class _SessionEventWriter:
    """Serialize event ordinals across acquisition and finalization threads."""

    def __init__(
        self,
        repository: PostgresMarketStructureRepository,
        claim: StreamClaim,
        *,
        initial_ordinal: int = 0,
    ) -> None:
        self.repository = repository
        self.claim = claim
        self._lock = threading.Lock()
        self._ordinal = int(initial_ordinal)
        self.terminal_book_completion: str | None = None

    async def append_live(self, policy: ContinuousStreamPolicy, **event) -> str:
        # A managed publication can wait on the lifecycle fence while it
        # owns the next ordinal. Only the capture task may renew this wait.
        while True:
            attempt = asyncio.create_task(asyncio.to_thread(
                self.append, _wait_seconds=policy.heartbeat_seconds, **event,
            ))
            try:
                return await asyncio.shield(attempt)
            except asyncio.CancelledError:
                # A thread cannot be cancelled. Settle this one ordinal before
                # recording interruption. A timed-out lock wrote nothing.
                with contextlib.suppress(_SessionOrdinalBusy):
                    await attempt
                raise
            except _SessionOrdinalBusy:
                await asyncio.to_thread(
                    self.repository.heartbeat, self.claim, lease_seconds=policy.lease_seconds,
                )

    def append(
        self,
        *,
        connection_epoch: int,
        event_type: str,
        occurred_at: datetime,
        reason: Optional[str] = None,
        evidence: Optional[Mapping[str, Any]] = None,
        _wait_seconds: float = -1,
    ) -> str:
        if not self._lock.acquire(timeout=_wait_seconds):
            raise _SessionOrdinalBusy
        try:
            ordinal = self._ordinal
            self._ordinal += 1
            return self.repository.append_session_event(
                self.claim,
                event_ordinal=ordinal,
                connection_epoch=connection_epoch,
                event_type=event_type,
                occurred_at=occurred_at,
                reason=reason,
                evidence=evidence,
            )
        finally:
            self._lock.release()

    def commit_book_segment(self, *, source_segment, ingest_options):
        """Allocate the completion ordinal with the same durable source transaction."""
        with self._lock:
            outcome = self.repository.ingest_book_facts(
                self.claim, **ingest_options,
                source_segment=dict(source_segment, event_ordinal=self._ordinal),
            )
            self._ordinal += 1
            return outcome


class ContinuousTransportAdapter(Protocol):
    """Provider transport plugged into the generic lease/WAL runtime."""

    transport_id: str

    def supports(self, definition: Mapping[str, Any]) -> bool:
        ...

    def create_stream(self, claim: StreamClaim) -> Any:
        ...

    def create_parser(self, claim: StreamClaim) -> Any:
        ...

    def subscription(self, claim: StreamClaim) -> MarketSubscription:
        ...

    def observed_channel(self, raw_frame: bytes) -> str:
        ...


class CoinbaseContinuousTransportAdapter:
    """Coinbase WebSocket/JWT/parser binding; no projection semantics."""

    transport_id = "coinbase.advanced_trade_websocket.v1"

    def __init__(
        self,
        *,
        stream_factory: Callable[..., CoinbaseAdvancedTradeStream] = (
            CoinbaseAdvancedTradeStream
        ),
    ) -> None:
        self.stream_factory = stream_factory

    def supports(self, definition: Mapping[str, Any]) -> bool:
        return (
            str(definition.get("provider") or "").upper() == "COINBASE"
            and str(definition.get("venue") or "").upper()
            == "COINBASE_DIRECT"
        )

    def create_stream(self, claim: StreamClaim) -> CoinbaseAdvancedTradeStream:
        provider = get_provider(claim.provider, venue=claim.venue)
        jwt_factory = (
            provider.build_websocket_jwt
            if claim.auth_mode == "authenticated"
            else None
        )
        return self.stream_factory(
            jwt_factory=jwt_factory,
            stream_session_id=claim.session_id,
        )

    def create_parser(self, claim: StreamClaim) -> CoinbaseMessageParser:
        return CoinbaseMessageParser(
            symbol_by_product_id={
                claim.provider_product_id: claim.provider_product_id
            }
        )

    def subscription(self, claim: StreamClaim) -> MarketSubscription:
        return MarketSubscription.from_values(
            provider=claim.provider,
            venue=claim.venue,
            symbol=claim.provider_product_id,
            product_id=claim.provider_product_id,
            channels=claim.channels,
            auth_mode=claim.auth_mode,
        )

    def observed_channel(self, raw_frame: bytes) -> str:
        observed = _observed_channel(raw_frame)
        # Coinbase currently emits ``l2_data`` for the subscribed ``level2``
        # channel. The transport owns that provider alias so projection and
        # persistence retain the canonical subscription identity.
        return "level2" if observed == "l2_data" else observed


class ContinuousCaptureAnalyzer(Protocol):
    """Projection-owned epoch analysis consumed by the generic runtime."""

    raw_count: int
    last_heartbeat_at: Optional[datetime]
    last_record: Optional[RawStreamRecord]
    last_sequence: Optional[int]
    quality: list[dict[str, Any]]

    def observe(self, record: RawStreamRecord, events: Sequence[Any]) -> None:
        ...

    def observe_idle(self, now: datetime) -> None:
        ...

    def finalize(self) -> Any:
        ...


class ContinuousProjectionAdapter(Protocol):
    """Domain projection plugged into the provider-neutral stream runtime."""

    projection_id: str
    primary_channel: str
    channels: tuple[str, ...]
    disconnect_invalidates: bool

    def create_analyzer(self, claim: StreamClaim) -> ContinuousCaptureAnalyzer:
        """Build the projection-owned analyzer for one connection epoch."""

        ...

    def counters(self) -> dict[str, int]:
        ...

    def finalize_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        **kwargs: Any,
    ) -> bool | None:
        """Return True to request resynchronization after segment acknowledgement."""

        ...

    def begin_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        claim: StreamClaim,
        entries: Sequence[tuple[Path, DurableRawSpoolSegment]],
        object_store: FilesystemRawArchiveObjectStore,
    ) -> Any:
        ...

    def recover_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: Any,
        claim: StreamClaim,
        segment: DurableRawSpoolSegment,
        terminal: bool,
        truncated_tail_bytes: int,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        recovery_event_id: str,
    ) -> int:
        ...

    def complete_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: Any,
        claim: StreamClaim,
        recovery_event_id: str,
    ) -> Mapping[str, Any]:
        ...


class CoinbaseMarketTradeProjectionAdapter:
    projection_id = "market.trade_projection.v1"
    primary_channel = "market_trades"
    channels = ("market_trades", "heartbeats")
    disconnect_invalidates = False

    def create_analyzer(self, claim: StreamClaim) -> _CaptureAnalyzer:
        return _CaptureAnalyzer(claim, primary_channel=self.primary_channel)

    def counters(self) -> dict[str, int]:
        return {"trade_inserted": 0, "trade_noop": 0, "trade_rejected": 0}

    def finalize_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        **kwargs: Any,
    ) -> None:
        runtime._finalize_trade_segment(**kwargs)

    def begin_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        claim: StreamClaim,
        entries: Sequence[tuple[Path, DurableRawSpoolSegment]],
        object_store: FilesystemRawArchiveObjectStore,
    ) -> None:
        del runtime, claim, entries, object_store
        return None

    def recover_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: Any,
        claim: StreamClaim,
        segment: DurableRawSpoolSegment,
        terminal: bool,
        truncated_tail_bytes: int,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        recovery_event_id: str,
    ) -> int:
        del context, terminal, truncated_tail_bytes, event_writer, recovery_event_id
        return runtime._recover_trade_segment(
            claim=claim,
            segment=segment,
            object_store=object_store,
            temporary_root=temporary_root,
        )

    def complete_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: Any,
        claim: StreamClaim,
        recovery_event_id: str,
    ) -> Mapping[str, Any]:
        del context
        closed = runtime.repository.close_open_session_coverages(
            claim,
            closing_session_event_id=recovery_event_id,
            reason="collector_restart_closed_at_last_proven_event",
        )
        return {"closed_open_coverage_intervals": int(closed)}


class CoinbaseLevel2BookProjectionAdapter:
    projection_id = "market.level2_book_projection.v1"
    primary_channel = "level2"
    channels = ("level2", "heartbeats")
    disconnect_invalidates = True

    def create_analyzer(self, claim: StreamClaim) -> _CaptureAnalyzer:
        return _CaptureAnalyzer(claim, primary_channel=self.primary_channel)

    def counters(self) -> dict[str, int]:
        return {
            "book_snapshots": 0,
            "book_batches": 0,
            "book_mutations": 0,
            "book_checkpoints": 0,
            "book_features": 0,
        }

    def finalize_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        **kwargs: Any,
    ) -> bool:
        return runtime._finalize_level2_segment(**kwargs)

    def begin_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        claim: StreamClaim,
        entries: Sequence[tuple[Path, DurableRawSpoolSegment]],
        object_store: FilesystemRawArchiveObjectStore,
    ) -> dict[str, Any]:
        recovery_start_by_epoch: dict[int, int] = {}
        for _path, probe in entries:
            # A committed book alone can be rewound. A published receipt cannot:
            # restart allocates a fresh event ordinal and a different terminal.
            if not claim.segmented_book and (probe.ack_path.exists() or runtime.repository.book_segment_publication(
                definition_id=claim.definition_id, session_id=claim.session_id,
                connection_epoch=probe.connection_epoch, spool_segment_id=probe.spool_segment_id,
            ) is not None):
                raise RuntimeError(
                    "continuous_l2_recovery_receipt_overlap: "
                    f"session_id={claim.session_id} spool_segment_id={probe.spool_segment_id}"
                )
            if probe.record_count <= 0:
                continue
            if probe.recovery_evidence is None:
                raise RuntimeError("continuous_l2_recovery_probe_missing")
            first = probe.recovery_evidence.first_receive_ordinal
            epoch = probe.connection_epoch
            recovery_start_by_epoch[epoch] = min(first, recovery_start_by_epoch.get(epoch, first))
        return {
            "states": {},
            "parsers": {},
            "analyzers": {},
            "excluded_spool_ids": {
                probe.spool_segment_id for _path, probe in entries
            },
            "recovery_start_by_epoch": recovery_start_by_epoch,
            "counters": {"manifests": 0, "quality_events": 0, **self.counters()},
        }

    def recover_segment(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: dict[str, Any],
        claim: StreamClaim,
        segment: DurableRawSpoolSegment,
        terminal: bool,
        truncated_tail_bytes: int,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        recovery_event_id: str,
    ) -> int:
        epoch = segment.connection_epoch
        states = context["states"]
        parsers = context["parsers"]
        analyzers = context["analyzers"]
        if epoch not in states:
            states[epoch], parsers[epoch], analyzers[epoch] = (
                runtime._restore_level2_projection(
                    claim=claim,
                    connection_epoch=epoch,
                    object_store=object_store,
                    excluded_spool_segment_ids=context["excluded_spool_ids"],
                    recovery_start_receive_ordinal=context[
                        "recovery_start_by_epoch"
                    ].get(epoch),
                )
            )
        records = tuple(segment.records())
        parser = parsers[epoch]
        analyzer = analyzers[epoch]
        for record in records:
            events = parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={
                    "raw_record_id": record.raw_record_id,
                    "spool_segment_id": record.spool_segment_id,
                    "connection_epoch": record.connection_epoch,
                    "receive_ordinal": record.receive_ordinal,
                },
            )
            analyzer.observe(record, events)
        external_quality: tuple[Mapping[str, Any], ...] = ()
        if terminal:
            last_record = records[-1]
            external_quality = (
                {
                    "dedupe_hash": _stable_hash(
                        {
                            "classification": "collector_restart_gap",
                            "connection_epoch": epoch,
                            "receive_ordinal": last_record.receive_ordinal,
                            "spool_segment_id": segment.spool_segment_id,
                        }
                    ),
                    "connection_epoch": epoch,
                    "receive_ordinal": last_record.receive_ordinal,
                    "channel": self.primary_channel,
                    "classification": "collector_restart_gap",
                    "reason": (
                        "worker restart ended transport continuity at the last "
                        "durable raw record"
                    ),
                    "detected_at": datetime.now(UTC),
                    "raw_record_id": last_record.raw_record_id,
                    "sequence_before": analyzer.last_sequence,
                    "sequence_after": None,
                    "invalidating": True,
                    "evidence": {
                        "restart_recovery": True,
                        "truncated_tail_bytes": truncated_tail_bytes,
                    },
                },
            )
        analysis = analyzer.finalize()
        runtime._finalize_level2_segment(
            claim=claim,
            checkpoint=_SegmentCheckpoint(
                segment=segment,
                analysis=analysis,
                terminal=terminal,
                terminal_reason="collector_restart_recovery",
                closing_session_event_id=recovery_event_id,
                external_quality=external_quality,
            ),
            object_store=object_store,
            temporary_root=temporary_root,
            event_writer=event_writer,
            states=states,
            counters=context["counters"],
            preserve_existing_fact_clocks=True,
        )
        analyzer.quality.clear()
        return len(records)

    def complete_recovery(
        self,
        runtime: "ContinuousStreamRuntime",
        *,
        context: dict[str, Any],
        claim: StreamClaim,
        recovery_event_id: str,
    ) -> Mapping[str, Any]:
        del runtime, claim, recovery_event_id
        return {
            "closed_open_coverage_intervals": 0,
            "projection_recovery": dict(context["counters"]),
        }


# Supervision can sample its own live writer without a second per-stream
# registry. Child tasks inherit context, so require the exact owner too.
_LIVE_SPOOL: ContextVar[tuple[asyncio.Task, SpoolBacklogTracker]] = ContextVar("live_spool")


def live_spool_tracker(task: asyncio.Task) -> SpoolBacklogTracker | None:
    binding = task.get_context().get(_LIVE_SPOOL)
    return binding[1] if binding and binding[0] is task and not task.done() else None


class ContinuousStreamRuntime:
    """Provider-neutral long-lived lease, WAL, archive, and reconnect runtime."""

    def __init__(
        self,
        *,
        repository: PostgresMarketStructureRepository = market_structure_repository,
    ) -> None:
        self.repository = repository

    async def run(
        self,
        *,
        definition_id: str,
        owner_id: str,
        stop_requested: Callable[[], bool],
        bounded_validation: bool,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        projection: Optional[ContinuousProjectionAdapter] = None,
        transport: Optional[ContinuousTransportAdapter] = None,
        segment_source_only: bool = False,
        take_book_release=None,
    ) -> dict[str, Any]:
        """Collect until the supervisor requests stop or a fatal invariant fails."""

        definitions = self.repository.list_stream_definitions(
            definition_id=definition_id
        )
        if len(definitions) != 1:
            raise ValueError(
                f"market_stream_definition_unknown: definition_id={definition_id}"
            )
        definition = definitions[0]
        if projection is None or transport is None:
            raise ValueError(
                "continuous_collector_adapter_required: both transport and "
                "projection adapters must be selected by the supervisor"
            )
        active_projection = projection
        active_transport = transport
        if not active_transport.supports(definition):
            raise ValueError(
                "continuous_collector_transport_mismatch: "
                f"definition_id={definition_id} "
                f"transport={active_transport.transport_id}"
            )
        definition_channels = tuple(definition.get("channels") or ())
        if definition_channels != active_projection.channels:
            raise ValueError(
                "continuous_collector_projection_mismatch: "
                f"definition_id={definition_id} "
                f"projection={active_projection.projection_id} "
                f"channels={definition_channels}"
            )
        primary = active_projection.primary_channel
        if "book_delivery_release" in (definition.get("config") or {}):
            BookDeliveryRelease.active_for(definition["config"])
            # The repository still requires the durable managed predecessor.
            segment_source_only = True
        if segment_source_only and primary != "level2":
            raise ValueError("managed_book_requires_level2_projection")
        policy_payload = dict(definition.get("config") or {}).get("runtime_policy")
        policy = ContinuousStreamPolicy.from_mapping(
            policy_payload if isinstance(policy_payload, Mapping) else None
        )
        storage = Path(storage_root).expanduser().resolve()
        working = configured_working_root(storage).expanduser().resolve()
        require_configured_working_mount(working)
        spool_root = working / "spool"
        object_store = FilesystemRawArchiveObjectStore(storage / "objects")
        temporary_root = working / "tmp"
        temporary_root.mkdir(parents=True, exist_ok=True)
        await self._recover_orphaned_spools(
            definition=definition,
            owner_id=owner_id,
            lease_seconds=policy.lease_seconds,
            spool_root=spool_root,
            object_store=object_store,
            temporary_root=temporary_root,
            projection=active_projection,
        )
        backlog_tracker = await asyncio.to_thread(
            SpoolBacklogTracker.from_disk,
            root=spool_root,
            definition_id=definition_id,
        )
        binding = {}
        if segment_source_only:
            predecessor = await asyncio.to_thread(
                self._close_interrupted_book, definition_id=definition_id, owner_id=owner_id,
                spool_root=spool_root, object_store=object_store,
            )
            binding = {"segment_source_only": True, "predecessor": predecessor}
        claim = self.repository.claim_stream(
            definition_id=definition_id,
            owner_id=owner_id,
            lease_seconds=policy.lease_seconds,
            bounded=bounded_validation,
            **binding,
        )
        try:
            while True:
                result, release, completion = await self._capture_claim(
                    claim=claim, active_projection=active_projection, active_transport=active_transport,
                    stop_requested=stop_requested, bounded_validation=bounded_validation, policy=policy,
                    spool_root=spool_root, object_store=object_store, temporary_root=temporary_root,
                    backlog_tracker=backlog_tracker, take_book_release=take_book_release,
                )
                if release is None or stop_requested():
                    return result
                # The predecessor still owns its lease, but transport, spool and
                # finalizer are drained. A commit returns the only successor.
                change = asyncio.create_task(asyncio.to_thread(
                    self.repository.handoff_closed_book, claim, release=release, completion_id=completion,
                    spool_root=spool_root, lease_seconds=policy.lease_seconds,
                ))
                try:
                    claim = await asyncio.shield(change)
                except asyncio.CancelledError:
                    # Never release the obsolete lease if cancellation raced commit.
                    claim = await change
                    raise
                logger.info("continuous_book_handoff_committed | definition_id=%s predecessor=%s "
                            "completion_id=%s successor=%s review_id=%s",
                            definition_id, release.session_id, completion, claim.session_id, release.review_id)
                if stop_requested():
                    return result
        finally:
            try:
                await asyncio.to_thread(self.repository.release, claim)
            except Exception as exc:
                logger.exception(
                    "continuous_collector_lease_release_failed | "
                    "definition_id=%s session_id=%s lease_generation=%s",
                    definition_id,
                    claim.session_id,
                    claim.lease_generation,
                )
                raise RuntimeError(
                    "continuous_collector_lease_release_failed: "
                    f"definition_id={definition_id} session_id={claim.session_id}"
                ) from exc

    async def _capture_claim(
        self, *, claim, active_projection, active_transport, stop_requested, bounded_validation, policy,
        spool_root, object_store, temporary_root, backlog_tracker, take_book_release,
    ):
        definition_id = claim.definition_id
        primary = active_projection.primary_channel
        release = None
        stream = active_transport.create_stream(claim)
        event_writer = _SessionEventWriter(self.repository, claim)
        queue: asyncio.Queue[_SegmentCheckpoint | None] = asyncio.Queue(
            maxsize=policy.max_inflight_segments
        )
        projection_states: dict[int, Any] = {}
        counters: dict[str, int] = {
            "raw_records": 0,
            "raw_bytes": 0,
            "segments": 0,
            "manifests": 0,
            "reconnects": 0,
            "quality_events": 0,
            **active_projection.counters(),
        }
        resync = _ProjectionResync()
        finalizer = asyncio.create_task(
            self._finalizer_loop(
                resync=resync,
                claim=claim,
                queue=queue,
                object_store=object_store,
                temporary_root=temporary_root,
                event_writer=event_writer,
                states=projection_states,
                counters=counters,
                projection=active_projection,
            )
        )
        reconciler = asyncio.create_task(
            self._spool_reconciliation_loop(
                definition_id=definition_id,
                backlog_tracker=backlog_tracker,
                interval_seconds=policy.spool_reconcile_seconds,
            )
        )
        started_at = datetime.now(UTC)
        current_segment: DurableRawSpoolSegment | None = None
        pending: asyncio.Task | None = None
        connection_epoch = -1
        disconnect_started: float | None = None
        backoff = policy.reconnect.initial_backoff_seconds
        last_lease_check = time.monotonic()
        token = _LIVE_SPOOL.set((asyncio.current_task(), backlog_tracker))
        try:
            while not stop_requested():
                self._raise_if_finalizer_failed(finalizer, definition_id)
                attempted_epoch = connection_epoch + 1
                analyzer = active_projection.create_analyzer(claim)
                parser = active_transport.create_parser(claim)
                segment_ordinal = 0
                segment_started = time.monotonic()
                disconnect_reason: Optional[str] = None
                invalid_stream_state = False
                writing_spool = False
                try:
                    established_epoch = int(await stream.connect())
                    if established_epoch != attempted_epoch:
                        raise RuntimeError(
                            "continuous_collector_epoch_contract_mismatch: "
                            f"definition_id={definition_id} "
                            f"expected={attempted_epoch} "
                            f"actual={established_epoch}"
                        )
                    connection_epoch = established_epoch
                    await event_writer.append_live(
                        policy,
                        connection_epoch=connection_epoch,
                        event_type=(
                            "connected" if connection_epoch == 0 else "reconnected"
                        ),
                        occurred_at=datetime.now(UTC),
                        evidence={
                            "bounded_validation": bounded_validation,
                            "policy": policy.to_dict(),
                        },
                    )
                    await stream.subscribe([active_transport.subscription(claim)])
                    await event_writer.append_live(
                        policy,
                        connection_epoch=connection_epoch,
                        event_type="subscription_sent",
                        occurred_at=datetime.now(UTC),
                        evidence={
                            "product_id": claim.provider_product_id,
                            "channels": list(claim.channels),
                            "auth_mode": claim.auth_mode,
                        },
                    )
                    iterator = stream.raw_messages().__aiter__()
                    while not stop_requested():
                        self._raise_if_finalizer_failed(finalizer, definition_id)
                        if pending is None:
                            pending = asyncio.create_task(anext(iterator))
                        done, _ = await asyncio.wait({pending}, timeout=1.0)
                        now_monotonic = time.monotonic()
                        if (
                            now_monotonic - last_lease_check
                            >= policy.heartbeat_seconds
                        ):
                            await asyncio.to_thread(
                                self.repository.heartbeat,
                                claim,
                                receive_interval_seconds=(
                                    None if bounded_validation else policy.heartbeat_seconds
                                ),
                                lease_seconds=policy.lease_seconds,
                            )
                            last_lease_check = now_monotonic
                        if not done:
                            if (
                                analyzer.last_heartbeat_at is not None
                                and (
                                    datetime.now(UTC) - analyzer.last_heartbeat_at
                                ).total_seconds()
                                > policy.reconnect.heartbeat_stale_seconds
                            ):
                                analyzer.observe_idle(datetime.now(UTC))
                                disconnect_reason = "heartbeat_stale"
                                invalid_stream_state = True
                                break
                            continue
                        try:
                            message = pending.result()
                        except StopAsyncIteration:
                            disconnect_reason = "provider_stream_ended"
                            break
                        finally:
                            pending = None
                        if message.connection_epoch != connection_epoch:
                            raise RuntimeError(
                                "continuous_collector_epoch_mismatch: "
                                f"definition_id={definition_id} "
                                f"expected={connection_epoch} "
                                f"actual={message.connection_epoch}"
                            )
                        # A TCP/WebSocket handshake alone is not recovery.  Reset
                        # the continuous-disconnect budget only after provider
                        # data is actually delivered on the new epoch.
                        disconnect_started = None
                        backoff = policy.reconnect.initial_backoff_seconds
                        # An error between receiving a frame and confirming its
                        # append must preserve the open file for restart. A stop
                        # request cannot turn a local write failure into success.
                        writing_spool = True
                        estimated_spool_bytes = len(message.raw_frame) * 2 + 4096
                        backlog_tracker.require_capacity(
                            max_backlog_bytes=claim.max_spool_bytes,
                            next_frame_bytes=estimated_spool_bytes,
                        )
                        if current_segment is None:
                            current_segment = DurableRawSpoolSegment(
                                root=spool_root,
                                definition_id=claim.definition_id,
                                session_id=claim.session_id,
                                connection_epoch=connection_epoch,
                                segment_ordinal=segment_ordinal,
                                backlog_tracker=backlog_tracker,
                            )
                            segment_started = now_monotonic
                        elif (
                            current_segment.record_count > 0
                            and (
                                current_segment.current_bytes
                                + estimated_spool_bytes
                                > claim.max_segment_bytes
                                or now_monotonic - segment_started
                                >= policy.segment_max_seconds
                            )
                        ):
                            checkpoint_analysis = analyzer.finalize()
                            self._enqueue_checkpoint(
                                queue,
                                segment=current_segment,
                                analysis=checkpoint_analysis,
                                definition_id=definition_id,
                            )
                            analyzer.quality.clear()
                            counters["segments"] += 1
                            current_segment = DurableRawSpoolSegment(
                                root=spool_root,
                                definition_id=claim.definition_id,
                                session_id=claim.session_id,
                                connection_epoch=connection_epoch,
                                segment_ordinal=segment_ordinal + 1,
                                backlog_tracker=backlog_tracker,
                            )
                            segment_ordinal += 1
                            segment_started = now_monotonic
                        record = RawStreamRecord.from_provider_message(
                            message,
                            definition_id=claim.definition_id,
                            spool_segment_id=current_segment.spool_segment_id,
                            provider_product_id=claim.provider_product_id,
                            requested_channel=primary,
                            observed_channel=active_transport.observed_channel(
                                message.raw_frame
                            ),
                        )
                        current_segment.append(record)
                        writing_spool = False
                        events = parser.parse_raw(
                            message.raw_frame,
                            received_at=message.received_at,
                            raw_ref={
                                **message.evidence_ref(),
                                "raw_record_id": record.raw_record_id,
                                "spool_segment_id": record.spool_segment_id,
                            },
                        )
                        analyzer.observe(record, events)
                        counters["raw_records"] += 1
                        counters["raw_bytes"] += len(record.raw_frame)
                        if any(
                            bool(item.get("invalidating"))
                            for item in analyzer.quality
                        ):
                            disconnect_reason = "invalid_stream_evidence"
                            invalid_stream_state = True
                            break
                        if (take_book_release and primary == "level2" and not claim.segmented_book
                                and not bounded_validation and not stop_requested()):
                            release = take_book_release(claim)
                            if release is not None:
                                break
                        # Act only after spooling this frame. A pending receive
                        # is never cancelled to satisfy projection feedback.
                        if (
                            policy.reconnect.enabled
                            and resync.take(connection_epoch, now_monotonic)
                            and not stop_requested()
                        ):
                            disconnect_reason = "projection_resync_required"
                            invalid_stream_state = True
                            logger.warning(
                                "continuous_collector_projection_resync | "
                                "definition_id=%s session_id=%s connection_epoch=%s "
                                "projection=%s reason=%s",
                                definition_id,
                                claim.session_id,
                                connection_epoch,
                                active_projection.projection_id,
                                disconnect_reason,
                            )
                            break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if writing_spool:
                        raise
                    disconnect_reason = f"{type(exc).__name__}: {exc}"
                    logger.warning(
                        "continuous_collector_connection_failed | "
                        "definition_id=%s session_id=%s connection_epoch=%s "
                        "error=%s",
                        definition_id,
                        claim.session_id,
                        attempted_epoch,
                        exc,
                    )
                finally:
                    if pending is not None:
                        pending.cancel()
                        with contextlib.suppress(
                            asyncio.CancelledError, StopAsyncIteration
                        ):
                            await pending
                        pending = None
                    if release is not None:
                        # A failed close leaves the old spool recoverable. It
                        # cannot certify that the transport stopped cleanly.
                        await stream.close()
                    else:
                        with contextlib.suppress(Exception):
                            await stream.close()

                stopping = stop_requested() or release is not None
                closing_event_id = await event_writer.append_live(
                    policy,
                    connection_epoch=attempted_epoch,
                    event_type=(
                        "continuous_capture_stopped"
                        if stopping
                        else "provider_disconnected"
                    ),
                    occurred_at=datetime.now(UTC),
                    reason=("managed_book_handoff" if release else
                            "supervisor_stop_requested" if stopping else disconnect_reason),
                    evidence={
                        "raw_record_count": analyzer.raw_count,
                        "invalid_stream_state": invalid_stream_state,
                    },
                )
                if current_segment is not None:
                    external_quality: tuple[Mapping[str, Any], ...] = ()
                    if not stopping and analyzer.last_record is not None:
                        external_quality = (
                            {
                                "dedupe_hash": _stable_hash(
                                    {
                                        "classification": "disconnect",
                                        "connection_epoch": connection_epoch,
                                        "receive_ordinal": (
                                            analyzer.last_record.receive_ordinal
                                        ),
                                        "reason": disconnect_reason,
                                    }
                                ),
                                "connection_epoch": connection_epoch,
                                "receive_ordinal": analyzer.last_record.receive_ordinal,
                                "channel": primary,
                                "classification": "disconnect",
                                "reason": (
                                    disconnect_reason or "provider disconnected"
                                ),
                                "detected_at": datetime.now(UTC),
                                "raw_record_id": analyzer.last_record.raw_record_id,
                                "sequence_before": analyzer.last_sequence,
                                "sequence_after": None,
                                "invalidating": (
                                    active_projection.disconnect_invalidates
                                ),
                                "evidence": {"reconnect_planned": True},
                            },
                        )
                    self._enqueue_checkpoint(
                        queue,
                        segment=current_segment,
                        analysis=analyzer.finalize(),
                        definition_id=definition_id,
                        terminal=True,
                        terminal_reason=(
                            "supervisor_stop_requested"
                            if stopping
                            else disconnect_reason
                        ),
                        closing_session_event_id=closing_event_id,
                        external_quality=external_quality,
                    )
                    counters["segments"] += 1
                    current_segment = None
                if stopping:
                    break
                if not policy.reconnect.enabled:
                    raise RuntimeError(
                        "continuous_collector_reconnect_disabled: "
                        f"definition_id={definition_id} reason={disconnect_reason}"
                    )
                now_monotonic = time.monotonic()
                disconnect_started = disconnect_started or now_monotonic
                disconnected_for = now_monotonic - disconnect_started
                if (
                    disconnected_for
                    > policy.reconnect.continuous_disconnect_budget_seconds
                ):
                    raise RuntimeError(
                        "continuous_collector_disconnect_budget_exhausted: "
                        f"definition_id={definition_id} "
                        f"seconds={disconnected_for:.3f} "
                        f"reason={disconnect_reason}"
                    )
                counters["reconnects"] += 1
                await self._sleep_until_reconnect(
                    backoff_seconds=backoff,
                    stop_requested=stop_requested,
                )
                backoff = min(
                    policy.reconnect.max_backoff_seconds,
                    max(policy.reconnect.initial_backoff_seconds, backoff * 2),
                )
            await self._drain_finalizer(
                queue,
                finalizer,
                claim=claim,
                heartbeat_seconds=policy.heartbeat_seconds,
                lease_seconds=policy.lease_seconds,
            )
            result = {
                "schema_version": "market.continuous_collector_result.v1",
                "status": "stopped",
                "definition_id": claim.definition_id,
                "session_id": claim.session_id,
                "started_at": started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "bounded_validation": bounded_validation,
                "policy": policy.to_dict(),
                "spool_backlog_bytes": backlog_tracker.current_bytes,
                **counters,
            }
            logger.info(
                "continuous_collector_stopped | definition_id=%s session_id=%s "
                "raw_records=%s segments=%s manifests=%s reconnects=%s",
                claim.definition_id,
                claim.session_id,
                counters["raw_records"],
                counters["segments"],
                counters["manifests"],
                counters["reconnects"],
            )
            return result, release, event_writer.terminal_book_completion
        except BaseException as exc:
            try:
                await asyncio.shield(
                    self._drain_finalizer(
                        queue,
                        finalizer,
                        claim=claim,
                        heartbeat_seconds=policy.heartbeat_seconds,
                        lease_seconds=policy.lease_seconds,
                    )
                )
            except BaseException:
                logger.exception(
                    "continuous_collector_finalizer_drain_failed | "
                    "definition_id=%s session_id=%s",
                    definition_id,
                    claim.session_id,
                )
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    event_writer.append,
                    connection_epoch=max(connection_epoch, 0),
                    event_type=(
                        "interrupted"
                        if isinstance(exc, asyncio.CancelledError)
                        else "failed"
                    ),
                    occurred_at=datetime.now(UTC),
                    reason=(
                        "continuous collector interrupted; durable spool retained"
                        if isinstance(exc, asyncio.CancelledError)
                        else "continuous collector failed; inspect correlated exception log"
                    ),
                    evidence={
                        "spool_backlog_bytes": backlog_tracker.current_bytes
                    },
                )
            if not isinstance(exc, asyncio.CancelledError):
                logger.exception(
                    "continuous_collector_failed | definition_id=%s session_id=%s",
                    definition_id,
                    claim.session_id,
                )
            raise
        finally:
            _LIVE_SPOOL.reset(token)
            reconciler.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reconciler
            if current_segment is not None:
                with contextlib.suppress(Exception):
                    current_segment.close()
            with contextlib.suppress(Exception):
                await stream.close()

    async def _recover_orphaned_spools(
        self,
        *,
        definition: Mapping[str, Any],
        owner_id: str,
        lease_seconds: float,
        spool_root: Path,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        projection: ContinuousProjectionAdapter,
    ) -> None:
        await asyncio.to_thread(
            self._recover_orphaned_spools_sync,
            definition=definition,
            owner_id=owner_id,
            lease_seconds=lease_seconds,
            spool_root=spool_root,
            object_store=object_store,
            temporary_root=temporary_root,
            projection=projection,
        )

    def _recover_orphaned_spools_sync(
        self,
        *,
        definition: Mapping[str, Any],
        owner_id: str,
        lease_seconds: float,
        spool_root: Path,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        projection: ContinuousProjectionAdapter,
    ) -> None:
        active_projection = projection
        definition_id = str(definition["id"])
        grouped: dict[str, list[tuple[Path, DurableRawSpoolSegment]]] = {}
        for path in discover_spool_segments(
            spool_root,
            definition_id=definition_id,
        ):
            try:
                probe = DurableRawSpoolSegment.from_path(path, repair_open_tail=False)
            except FileNotFoundError as exc:
                raise RuntimeError(
                    "continuous_collector_spool_disappeared_during_recovery: "
                    f"definition_id={definition_id} path={path} "
                    "phase=discovery_open"
                ) from exc
            if probe.definition_id != definition_id:
                raise RuntimeError(
                    "continuous_collector_spool_definition_mismatch: "
                    f"definition_id={definition_id} "
                    f"spool_definition_id={probe.definition_id} path={path}"
                )
            expected_path = probe.open_path if path.suffix == ".open" else probe.sealed_path
            if path != expected_path:
                raise RuntimeError("continuous_collector_spool_path_mismatch")
            grouped.setdefault(probe.session_id, []).append((path, probe))
        for session_id, entries in sorted(grouped.items()):
            recovery_lease_seconds = max(float(lease_seconds), _RECOVERY_LEASE_SECONDS)
            claim = self.repository.claim_stream(
                definition_id=definition_id,
                owner_id=owner_id,
                lease_seconds=recovery_lease_seconds,
                bounded=True,
                resume_session_id=session_id,
            )
            try:
                event_writer = _SessionEventWriter(
                    self.repository,
                    claim,
                    initial_ordinal=self.repository.next_session_event_ordinal(claim),
                )
                max_epoch = max(probe.connection_epoch for _path, probe in entries)
                ordered_entries = sorted(
                    entries,
                    key=lambda item: (
                        item[1].connection_epoch,
                        item[1].segment_ordinal,
                        str(item[0]),
                    ),
                )
                last_segment_by_epoch = {
                    epoch: max(
                        probe.segment_ordinal
                        for _path, probe in ordered_entries
                        if probe.connection_epoch == epoch and probe.record_count > 0
                    )
                    for epoch in {
                        probe.connection_epoch
                        for _path, probe in ordered_entries
                        if probe.record_count > 0
                    }
                }
                if len({p.spool_segment_id for _, p in entries}) != len(entries):
                    raise RuntimeError("continuous_collector_duplicate_spool_path")
                projection_context = active_projection.begin_recovery(
                    self,
                    claim=claim,
                    entries=ordered_entries,
                    object_store=object_store,
                )
                recovery_event_id = event_writer.append(
                    connection_epoch=max_epoch,
                    event_type="collector_restart_recovery_started",
                    occurred_at=datetime.now(UTC),
                    reason="durable spool segments found after worker interruption",
                    evidence={
                        "spool_segment_count": len(entries),
                        "incomplete_tail_bytes": {
                            p.spool_segment_id: p.recovery_evidence.truncated_tail_bytes
                            for _, p in entries
                            if p.recovery_evidence and p.recovery_evidence.truncated_tail_bytes
                        },
                    },
                )
                recovered_records = 0
                recovered_segments = 0
                for path, probe in ordered_entries:
                    self.repository.heartbeat(
                        claim, lease_seconds=recovery_lease_seconds
                    )
                    segment = probe
                    truncated_tail_bytes = (
                        probe.recovery_evidence.truncated_tail_bytes
                        if probe.recovery_evidence is not None
                        else 0
                    )
                    if path.suffix == ".open":
                        if path.stat().st_size != probe.current_bytes:
                            raise RuntimeError("continuous_collector_spool_changed_after_discovery")
                        if truncated_tail_bytes:
                            segment = DurableRawSpoolSegment.from_path(path)
                            if segment.recovery_evidence != probe.recovery_evidence:
                                raise RuntimeError("continuous_collector_spool_changed_after_discovery")
                        if segment.record_count == 0:
                            segment.discard_empty_open()
                            event_writer.append(
                                connection_epoch=probe.connection_epoch,
                                event_type="empty_spool_discarded",
                                occurred_at=datetime.now(UTC),
                                evidence={
                                    "spool_segment_id": probe.spool_segment_id,
                                    "truncated_tail_bytes": truncated_tail_bytes,
                                },
                            )
                            continue
                        segment.seal()
                    terminal = (
                        segment.segment_ordinal
                        == last_segment_by_epoch.get(segment.connection_epoch)
                    )
                    record_count = active_projection.recover_segment(
                        self,
                        context=projection_context,
                        claim=claim,
                        segment=segment,
                        terminal=terminal,
                        truncated_tail_bytes=truncated_tail_bytes,
                        object_store=object_store,
                        temporary_root=temporary_root,
                        event_writer=event_writer,
                        recovery_event_id=recovery_event_id,
                    )
                    recovered_records += record_count
                    recovered_segments += 1
                    event_writer.append(
                        connection_epoch=segment.connection_epoch,
                        event_type="spool_segment_recovered",
                        occurred_at=datetime.now(UTC),
                        evidence={
                            "spool_segment_id": segment.spool_segment_id,
                            "record_count": record_count,
                            "truncated_tail_bytes": truncated_tail_bytes,
                        },
                    )
                projection_evidence = active_projection.complete_recovery(
                    self,
                    context=projection_context,
                    claim=claim,
                    recovery_event_id=recovery_event_id,
                )
                closed_intervals = int(
                    projection_evidence.get("closed_open_coverage_intervals", 0)
                )
                event_writer.append(
                    connection_epoch=max_epoch,
                    event_type="collector_restart_recovery_completed",
                    occurred_at=datetime.now(UTC),
                    evidence={
                        "recovered_segments": recovered_segments,
                        "recovered_records": recovered_records,
                        "projection_id": active_projection.projection_id,
                        **dict(projection_evidence),
                    },
                )
                logger.warning(
                    "continuous_collector_spool_recovered | definition_id=%s "
                    "session_id=%s segments=%s records=%s closed_intervals=%s",
                    definition_id,
                    session_id,
                    recovered_segments,
                    recovered_records,
                    closed_intervals,
                )
            finally:
                with contextlib.suppress(Exception):
                    self.repository.release(claim)

    def _managed_recovery_prefix(self, claim, object_store, *, stop_before=None):
        """Keep the existing recovery claim live while replay makes progress."""
        from .book_projection import certified_projections

        policy = ContinuousStreamPolicy.from_mapping(claim.config.get("runtime_policy"))
        ttl = max(_RECOVERY_LEASE_SECONDS, policy.lease_seconds)
        interval = min(policy.heartbeat_seconds, _RECOVERY_LEASE_SECONDS / 3)
        renew_at = time.monotonic() + interval
        for span in certified_projections(
            self.repository, definition_id=claim.definition_id, session_id=claim.session_id,
            store=object_store, stop_before=stop_before, include_states=False,
        ):
            # Never renew a stuck reader in the background. A single stalled
            # span can lose its lease. The repository then rejects this token.
            if time.monotonic() >= renew_at:
                self.repository.heartbeat(claim, lease_seconds=ttl)
                renew_at = time.monotonic() + interval
            yield span

    def _close_interrupted_book(self, *, definition_id, owner_id, spool_root, object_store):
        """Fence a successor after spool recovery even if a crash left no unacknowledged tail."""
        from .book_projection import interrupted_book_boundary

        current = self.repository.latest_book_session(definition_id=definition_id)
        if current is None:
            return None
        session_id = current["session_id"]
        if current["terminal"] or self.repository.book_interruption(session_id=session_id):
            return session_id
        claim = self.repository.claim_stream(
            definition_id=definition_id, owner_id=owner_id, resume_session_id=session_id,
            lease_seconds=_RECOVERY_LEASE_SECONDS, bounded=True,
        )
        try:
            if discover_spool_segments(spool_root, definition_id=definition_id):
                raise RuntimeError("market_book_interruption_pending_spool")
            tail = reducer = last = None
            if current["digest"]:
                for segment, _, records, book, _, _ in self._managed_recovery_prefix(claim, object_store):
                    tail, reducer, last = segment, book, records[-1]
                if not tail or tail.digest != current["digest"]:
                    raise RuntimeError("market_book_interruption_scope_changed")
            at = datetime.now(UTC)
            evidence, result = interrupted_book_boundary(reducer, tail, last, at)
            self.repository.interrupt_book_session(
                claim, at=at, evidence=evidence, result=result, spool_root=spool_root,
            )
            return session_id
        except Exception:
            with contextlib.suppress(Exception):
                self.repository.release(claim)
            raise

    def _restore_level2_projection(
        self,
        *,
        claim: StreamClaim,
        connection_epoch: int,
        object_store: FilesystemRawArchiveObjectStore,
        excluded_spool_segment_ids: set[str],
        recovery_start_receive_ordinal: Optional[int] = None,
    ) -> tuple[_EpochProjectionState, CoinbaseMessageParser, _CaptureAnalyzer]:
        """Restore the reducer immediately before an orphaned recovery tail.

        A worker can be interrupted after the canonical book transaction commits
        but before its local spool is acknowledged and deleted.  In that window the
        disposable reconstruction watermark is ahead of the retained spool.  The
        recovery reducer must therefore rewind to the last checkpoint before the
        retained tail and replay only earlier archives; replaying to the current
        watermark and excluding that same spool is internally inconsistent.
        """

        state = _EpochProjectionState()
        parser = CoinbaseMessageParser(
            symbol_by_product_id={
                claim.provider_product_id: claim.provider_product_id
            }
        )
        analyzer = _CaptureAnalyzer(claim, primary_channel="level2")
        if claim.segmented_book:
            if recovery_start_receive_ordinal is None:
                raise RuntimeError("market_book_recovery_boundary_required")
            for saved, project, records, reducer, _, _ in self._managed_recovery_prefix(
                claim, object_store, stop_before=(connection_epoch, recovery_start_receive_ordinal),
            ):
                if saved.connection_epoch != connection_epoch:
                    continue
                if saved.evidence["contract"] != book_contract(claim):
                    raise RuntimeError("market_book_recovery_contract_changed")
                state.book_reducer = reducer
                state.book_last_position = project.final_position
                for item in project.checkpoints:
                    state.book_checkpoint_id = item.checkpoint_id
                for row in records:
                    analyzer.observe(row, parser.parse_raw(
                        row.raw_frame, received_at=row.received_at.isoformat(),
                        raw_ref={"raw_record_id": row.raw_record_id},
                    ))
                analyzer.quality.clear()
            return state, parser, analyzer

        reconstruction = self.repository.get_book_reconstruction_state(
            definition_id=claim.definition_id,
            session_id=claim.session_id,
            connection_epoch=connection_epoch,
        )
        if reconstruction is None:
            return state, parser, analyzer
        lifecycle = BookLifecycle(str(reconstruction["lifecycle"]))
        if lifecycle is not BookLifecycle.VALID:
            return state, parser, analyzer

        checkpoint_rows = [
            row
            for row in self.repository.list_book_checkpoints(
                definition_id=claim.definition_id,
                session_id=claim.session_id,
            )
            if int(row["connection_epoch"]) == int(connection_epoch)
            and (
                int(row["receive_ordinal"]),
                int(row["event_ordinal"]),
            )
            <= (
                int(reconstruction["receive_ordinal"]),
                int(reconstruction["event_ordinal"]),
            )
            and (
                recovery_start_receive_ordinal is None
                or int(row["receive_ordinal"])
                < int(recovery_start_receive_ordinal)
            )
        ]
        if not checkpoint_rows:
            if (
                recovery_start_receive_ordinal is not None
                and int(reconstruction["receive_ordinal"])
                >= int(recovery_start_receive_ordinal)
            ):
                # The retained tail can contain the first accepted snapshot.  In
                # that case recovery starts from an empty reducer and deterministically
                # rebuilds the tail instead of trusting its partially committed state.
                return state, parser, analyzer
            raise RuntimeError(
                "continuous_l2_recovery_checkpoint_missing: "
                f"definition_id={claim.definition_id} "
                f"session_id={claim.session_id} epoch={connection_epoch}"
            )
        checkpoint_row = max(
            checkpoint_rows,
            key=lambda row: (
                int(row["receive_ordinal"]),
                int(row["event_ordinal"]),
            ),
        )
        if (
            str(checkpoint_row["reconstruction_version"])
            != BOOK_RECONSTRUCTION_VERSION
            or str(checkpoint_row["schema_version"])
            != BOOK_CHECKPOINT_SCHEMA_VERSION
            or str(checkpoint_row["format"]) != BOOK_CHECKPOINT_FORMAT
            or str(checkpoint_row["compression"]) != BOOK_CHECKPOINT_COMPRESSION
        ):
            raise RuntimeError(
                "continuous_l2_recovery_checkpoint_contract_mismatch: "
                f"checkpoint_id={checkpoint_row['id']}"
            )
        opening_row = self.repository.get_book_validity_opening(
            series_id=claim.series_id,
            interval_id=str(checkpoint_row["validity_interval_id"]),
        )
        if opening_row is None:
            raise RuntimeError(
                "continuous_l2_recovery_validity_missing: "
                f"checkpoint_id={checkpoint_row['id']}"
            )
        checkpoint_path = object_store.local_path(str(checkpoint_row["object_key"]))
        if not checkpoint_path.exists():
            raise RuntimeError(
                "continuous_l2_recovery_checkpoint_object_missing: "
                f"checkpoint_id={checkpoint_row['id']}"
            )
        config = dict(claim.config or {})
        contract = L2ProductContract(
            provider_product_id=claim.provider_product_id,
            product_definition_version_id=str(
                config.get("product_definition_version_id") or ""
            ),
            provider_size_unit=str(config.get("provider_size_unit") or ""),
            price_increment=config.get("price_increment"),
            quantity_increment=config.get("quantity_increment"),
        )
        checkpoint, reducer = restore_book_checkpoint_parquet(
            checkpoint_path, expected=checkpoint_row, opening=opening_row,
            definition_id=claim.definition_id, contract=contract)
        checkpoint_position = checkpoint.source_position
        replay_manifests = [
            row
            for row in self.repository.list_session_manifests(
                definition_id=claim.definition_id,
                session_id=claim.session_id,
            )
            if int(row["connection_epoch"]) == int(connection_epoch)
            and str(row["spool_segment_id"])
            not in excluded_spool_segment_ids
        ]
        for manifest in replay_manifests:
            path = object_store.local_path(str(manifest["object_key"]))
            if not path.exists():
                raise RuntimeError(
                    "continuous_l2_recovery_raw_object_missing: "
                    f"manifest_id={manifest['id']}"
                )
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != str(manifest["object_sha256"]):
                raise RuntimeError(
                    "continuous_l2_recovery_raw_checksum_mismatch: "
                    f"manifest_id={manifest['id']}"
                )
            for record in read_raw_archive_parquet(path):
                if (
                    recovery_start_receive_ordinal is not None
                    and record.receive_ordinal
                    >= int(recovery_start_receive_ordinal)
                ):
                    continue
                if record.receive_ordinal < checkpoint_position.receive_ordinal:
                    continue
                events = parser.parse_raw(
                    record.raw_frame,
                    received_at=record.received_at.isoformat(),
                    raw_ref={
                        "raw_record_id": record.raw_record_id,
                        "spool_segment_id": record.spool_segment_id,
                        "connection_epoch": record.connection_epoch,
                        "receive_ordinal": record.receive_ordinal,
                    },
                )
                analyzer.observe(record, events)
                for event in events:
                    if event.event_kind not in {
                        "market_l2_snapshot",
                        "market_l2_update",
                    }:
                        continue
                    empty_snapshot = _empty_level2_snapshot_boundary(
                        event=event,
                        record=record,
                        contract=contract,
                    )
                    if empty_snapshot is not None:
                        position = empty_snapshot.position
                        if (
                            position.connection_epoch,
                            position.receive_ordinal,
                            position.event_ordinal,
                        ) <= (
                            checkpoint_position.connection_epoch,
                            checkpoint_position.receive_ordinal,
                            checkpoint_position.event_ordinal,
                        ):
                            continue
                        reducer.invalidate_transport(
                            position=position,
                            effective_at=empty_snapshot.effective_at,
                            known_at=empty_snapshot.known_at,
                            raw_record_id=record.raw_record_id,
                            classification="book_invalid",
                            reason=(
                                "provider Level 2 snapshot contained no book "
                                "levels; book remains unavailable until a fresh "
                                "complete snapshot"
                            ),
                            evidence=empty_snapshot.evidence,
                        )
                        state.book_last_position = position
                        continue
                    fact = translate_coinbase_l2_event(
                        event,
                        raw_record=record,
                        contract=contract,
                        accepted_at=record.received_at,
                    )
                    if (
                        fact.position.connection_epoch,
                        fact.position.receive_ordinal,
                        fact.position.event_ordinal,
                    ) <= (
                        checkpoint_position.connection_epoch,
                        checkpoint_position.receive_ordinal,
                        checkpoint_position.event_ordinal,
                    ):
                        continue
                    reducer.process(fact)
                    state.book_last_position = fact.position
        analyzer.quality.clear()
        reconstruction_includes_recovery_tail = (
            recovery_start_receive_ordinal is not None
            and int(reconstruction["receive_ordinal"])
            >= int(recovery_start_receive_ordinal)
        )
        if not reconstruction_includes_recovery_tail and (
            reducer.lifecycle is not BookLifecycle.VALID
            or reducer.current_state_hash != str(reconstruction["state_hash"])
            or reducer.current_interval is None
            or reducer.current_interval.interval_id
            != str(reconstruction["validity_interval_id"])
        ):
            raise RuntimeError(
                "continuous_l2_recovery_reconciliation_failed: "
                f"definition_id={claim.definition_id} "
                f"session_id={claim.session_id} epoch={connection_epoch}"
            )
        state.book_reducer = reducer
        state.book_checkpoint_id = checkpoint.checkpoint_id
        state.book_last_position = reducer.current_interval.last_valid_position
        return state, parser, analyzer

    def _recover_trade_segment(
        self,
        *,
        claim: StreamClaim,
        segment: DurableRawSpoolSegment,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
    ) -> int:
        encoded, acknowledgement, records = publish_spool_archive(
            segment,
            object_store=object_store,
            temporary_directory=temporary_root,
        )
        commit = self.repository.commit_archive(
            claim,
            encoded=encoded,
            acknowledgement=acknowledgement,
            records=records,
        )
        parser = CoinbaseMessageParser(
            symbol_by_product_id={
                claim.provider_product_id: claim.provider_product_id
            }
        )
        translated = []
        contract = None
        for record in records:
            events = parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={
                    "raw_record_id": record.raw_record_id,
                    "spool_segment_id": record.spool_segment_id,
                    "connection_epoch": record.connection_epoch,
                    "receive_ordinal": record.receive_ordinal,
                },
            )
            quarantined: list[QuarantinedTradeSide] = []
            for event in events:
                if event.event_kind != "market_trade":
                    continue
                if contract is None:
                    contract = self.repository.get_product_contract(
                        str(claim.config["product_definition_version_id"])
                    )
                try:
                    translated.append(
                        translate_coinbase_market_trade(
                            event,
                            contract=contract,
                            raw_record_id=record.raw_record_id,
                            connection_epoch=record.connection_epoch,
                            receive_ordinal=record.receive_ordinal,
                            accepted_at=datetime.now(UTC),
                            coverage_interval_id=None,
                        )
                    )
                except UnsupportedMarketTradeSideError as exc:
                    quarantined.append(
                        QuarantinedTradeSide(
                            event=event,
                            provider_side=exc.provider_side,
                            invalidates_coverage=False,
                        )
                    )
            if quarantined:
                quality = build_trade_side_quarantine_quality(
                    record=record,
                    observations=quarantined,
                    detected_at=datetime.now(UTC),
                )
                self.repository.record_quality_event(
                    claim,
                    connection_epoch=int(quality["connection_epoch"]),
                    receive_ordinal=int(quality["receive_ordinal"]),
                    channel=str(quality["channel"]),
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    detected_at=quality["detected_at"],
                    raw_record_id=quality.get("raw_record_id"),
                    sequence_before=quality.get("sequence_before"),
                    sequence_after=quality.get("sequence_after"),
                    evidence=quality.get("evidence"),
                )
        self.repository.ingest_trades(
            claim,
            facts=translated,
            require_archive_mapping=True,
        )
        segment.mark_database_acknowledged(
            manifest_id=commit.manifest_id,
            object_key=acknowledgement.object_key,
            object_sha256=acknowledgement.sha256,
        )
        segment.discard_acknowledged_spool()
        return len(records)

    @staticmethod
    def _raise_if_finalizer_failed(
        finalizer: asyncio.Task, definition_id: str
    ) -> None:
        if not finalizer.done():
            return
        error = finalizer.exception()
        if error is not None:
            raise RuntimeError(
                f"continuous_collector_finalizer_failed: definition_id={definition_id}"
            ) from error

    async def _drain_finalizer(
        self,
        queue: asyncio.Queue[_SegmentCheckpoint | None],
        finalizer: asyncio.Task,
        *,
        claim: StreamClaim,
        heartbeat_seconds: float,
        lease_seconds: float,
    ) -> None:
        """Keep the fence live until terminal projection work is durable."""

        if finalizer.done():
            await finalizer
            return
        joined = asyncio.create_task(queue.join())
        heartbeat_interval = max(0.01, float(heartbeat_seconds))
        try:
            while True:
                done, _pending = await asyncio.wait(
                    {joined, finalizer},
                    timeout=heartbeat_interval,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if finalizer in done:
                    await finalizer
                    raise RuntimeError(
                        "continuous_collector_finalizer_stopped_before_drain: "
                        f"definition_id={claim.definition_id}"
                    )
                if joined in done:
                    await joined
                    queue.put_nowait(None)
                    await finalizer
                    return
                await asyncio.to_thread(
                    self.repository.heartbeat,
                    claim,
                    lease_seconds=lease_seconds,
                )
        finally:
            if not joined.done():
                joined.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await joined

    @staticmethod
    async def _spool_reconciliation_loop(
        *,
        definition_id: str,
        backlog_tracker: SpoolBacklogTracker,
        interval_seconds: float,
    ) -> None:
        """Reconcile drift without placing filesystem traversal on acquisition."""

        while True:
            await asyncio.sleep(interval_seconds)
            try:
                reconciliation = await asyncio.to_thread(backlog_tracker.reconcile)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "continuous_collector_spool_reconciliation_failed | "
                    "definition_id=%s",
                    definition_id,
                )
                continue
            if reconciliation.applied and reconciliation.drift_bytes:
                logger.warning(
                    "continuous_collector_spool_backlog_reconciled | "
                    "definition_id=%s tracked_bytes=%s observed_bytes=%s "
                    "drift_bytes=%s",
                    definition_id,
                    reconciliation.tracked_bytes_before,
                    reconciliation.observed_bytes,
                    reconciliation.drift_bytes,
                )
            elif not reconciliation.applied:
                logger.debug(
                    "continuous_collector_spool_reconciliation_deferred | "
                    "definition_id=%s tracked_bytes=%s observed_bytes=%s",
                    definition_id,
                    reconciliation.tracked_bytes_before,
                    reconciliation.observed_bytes,
                )

    @staticmethod
    async def _sleep_until_reconnect(
        *, backoff_seconds: float, stop_requested: Callable[[], bool]
    ) -> None:
        deadline = time.monotonic() + max(0.0, backoff_seconds)
        while not stop_requested() and time.monotonic() < deadline:
            await asyncio.sleep(
                min(0.25, max(0.0, deadline - time.monotonic()))
            )

    @staticmethod
    def _enqueue_checkpoint(
        queue: asyncio.Queue[_SegmentCheckpoint | None],
        *,
        segment: DurableRawSpoolSegment,
        analysis: Any,
        definition_id: str,
        terminal: bool = False,
        terminal_reason: Optional[str] = None,
        closing_session_event_id: Optional[str] = None,
        external_quality: tuple[Mapping[str, Any], ...] = (),
    ) -> None:
        segment.seal()
        try:
            queue.put_nowait(
                _SegmentCheckpoint(
                    segment=segment,
                    analysis=analysis,
                    terminal=terminal,
                    terminal_reason=terminal_reason,
                    closing_session_event_id=closing_session_event_id,
                    external_quality=external_quality,
                )
            )
        except asyncio.QueueFull as exc:
            raise SpoolBackpressureError(
                "continuous_collector_projection_backpressure: "
                f"definition_id={definition_id} finalizer queue is full"
            ) from exc

    async def _finalizer_loop(
        self,
        *,
        resync: _ProjectionResync,
        claim: StreamClaim,
        queue: asyncio.Queue[_SegmentCheckpoint | None],
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        states: dict[int, Any],
        counters: dict[str, int],
        projection: ContinuousProjectionAdapter,
    ) -> None:
        while True:
            checkpoint = await queue.get()
            try:
                if checkpoint is None:
                    return
                needs_resync = await asyncio.to_thread(
                    projection.finalize_segment,
                    self,
                    claim=claim,
                    checkpoint=checkpoint,
                    object_store=object_store,
                    temporary_root=temporary_root,
                    event_writer=event_writer,
                    states=states,
                    counters=counters,
                )
                # One FIFO finalizer per stream. A newer healthy segment
                # supersedes an unconsumed request, even during cooldown.
                resync.requested_epoch = (
                    checkpoint.segment.connection_epoch
                    if needs_resync and not checkpoint.terminal
                    else None
                )
            finally:
                queue.task_done()

    def _finalize_level2_segment(
        self,
        *,
        claim: StreamClaim,
        checkpoint: _SegmentCheckpoint,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        states: dict[int, _EpochProjectionState],
        counters: dict[str, int],
        preserve_existing_fact_clocks: bool = False,
    ) -> bool:
        """Archive and incrementally reduce one continuous Level 2 segment."""

        segment = checkpoint.segment
        encoded, acknowledgement, records = publish_spool_archive(
            segment,
            object_store=object_store,
            temporary_directory=temporary_root,
        )
        commit = self.repository.commit_archive(
            claim,
            encoded=encoded,
            acknowledgement=acknowledgement,
            records=records,
        )
        counters["manifests"] += 1
        connection_epoch = records[0].connection_epoch
        state = states.setdefault(connection_epoch, _EpochProjectionState())
        config = dict(claim.config or {})
        contract = L2ProductContract(
            provider_product_id=claim.provider_product_id,
            product_definition_version_id=str(
                config.get("product_definition_version_id") or ""
            ),
            provider_size_unit=str(config.get("provider_size_unit") or ""),
            price_increment=config.get("price_increment"),
            quantity_increment=config.get("quantity_increment"),
        )
        if state.book_reducer is None:
            state.book_reducer = Level2BookReconstructor(
                series_id=claim.series_id,
                contract=contract,
                ordering_assurance=OrderingAssurance.PROVIDER_DELIVERY_GUARANTEED,
            )
        reducer = state.book_reducer
        from .book_projection import managed_delivery_lookup, reconcile_accepted_rows, reduce_frames
        existing = None
        # The segment references its raw manifest. Only a repeated manifest
        # can recover a prior admission here. Fenced admission still checks retries.
        if claim.segmented_book and not commit.inserted_manifest:
            existing = self.repository.committed_book_segment(manifest_id=commit.manifest_id)
        project = reduce_frames(
            reducer, records,
            before=checkpoint.analysis.quality_events,
            after=checkpoint.external_quality,
            last_sequence_num=checkpoint.analysis.last_sequence_num,
            terminal=checkpoint.terminal,
            stored=existing.evidence if existing else None,
            previous_clock=(
                lambda position: self.repository.get_book_fact_accepted_at(
                    series_id=claim.series_id, position=position.material()
                )
            ) if preserve_existing_fact_clocks and not claim.segmented_book else None,
            include_states=not claim.segmented_book,
            hydrate=(managed_delivery_lookup(self.repository, records[0], reducer, object_store)
                     if claim.segmented_book else None),
        )
        snapshots, batches = project.snapshots, project.batches
        validity_versions, book_checkpoints = project.validity, project.checkpoints
        valid_states = project.states
        final_position = project.final_position
        # The reducer also returns a transport cursor on control-only
        # checkpoints. Waiting for the first snapshot is healthy until an
        # update or an explicit invalidation has actually been processed.
        if project.evidence["decisions"] or reducer.lifecycle is BookLifecycle.INVALID:
            state.book_last_position = final_position
        if existing is not None:
            if (existing.session_id != claim.session_id
                    or existing.evidence["contract"] != book_contract(claim)):
                raise RuntimeError("market_book_segment_retry_scope_changed")
            reconcile_accepted_rows(existing, project)
            reducer.release_delivery_hashes()
            for saved in book_checkpoints:
                state.book_checkpoint_id = saved.checkpoint_id
            segment.mark_database_acknowledged(
                manifest_id=commit.manifest_id, object_key=acknowledgement.object_key,
                object_sha256=acknowledgement.sha256,
            )
            segment.discard_acknowledged_spool()
            return
        checkpoint_objects = []
        checkpoint_ids: list[str] = []
        for book_checkpoint in book_checkpoints:
            checkpoint_encoded, checkpoint_acknowledgement = publish_book_checkpoint(
                book_checkpoint,
                object_store=object_store,
                temporary_directory=temporary_root,
            )
            checkpoint_object = dict(
                checkpoint=book_checkpoint, encoded=checkpoint_encoded,
                acknowledgement=checkpoint_acknowledgement,
                source_manifest_ids=(commit.manifest_id,),
            )
            if claim.segmented_book:
                checkpoint_objects.append(checkpoint_object)
            else:
                self.repository.commit_book_checkpoint(claim, **checkpoint_object)
            state.book_checkpoint_id = book_checkpoint.checkpoint_id
            checkpoint_ids.append(book_checkpoint.checkpoint_id)

        ingest_options = dict(
            snapshots=snapshots,
            batches=batches,
            validity_versions=validity_versions,
            lifecycle=reducer.lifecycle,
            final_validity_interval_id=(
                reducer.current_interval.interval_id
                if reducer.current_interval is not None
                else None
            ),
            checkpoint_id=state.book_checkpoint_id,
            final_state_hash=reducer.current_state_hash,
            final_connection_epoch=final_position.connection_epoch,
            final_receive_ordinal=final_position.receive_ordinal,
            final_event_ordinal=final_position.event_ordinal,
            final_sequence_num=final_position.provider_sequence_num,
        )
        closing_interval_by_quality_hash = {
            row.closing_quality_hash: row.interval_id
            for row in validity_versions
            if row.closing_quality_hash
        }
        quality_writes = []
        for quality in project.book_quality:
            quality_row = dict(
                connection_epoch=quality.position.connection_epoch,
                receive_ordinal=quality.position.receive_ordinal,
                channel="level2",
                classification=quality.classification,
                reason=quality.reason,
                detected_at=quality.known_at,
                raw_record_id=quality.raw_record_id,
                sequence_after=quality.position.provider_sequence_num,
                evidence={
                    **dict(quality.evidence),
                    "book_quality_evidence_hash": quality.evidence_hash,
                    "event_ordinal": quality.position.event_ordinal,
                },
            )
            interval_id = closing_interval_by_quality_hash.get(
                quality.evidence_hash
            ) or project.interval_by_position.get(
                (
                    quality.position.receive_ordinal,
                    quality.position.event_ordinal,
                )
            )
            link = None
            if interval_id:
                link = dict(
                    validity_interval_id=interval_id,
                    link_role=(
                        "invalidated" if quality.invalidating else "observed_within"
                    ),
                    known_at=quality.known_at,
                )
            quality_writes.append((quality_row, link))
        for quality in project.direct_quality:
            dedupe_hash = str(quality.get("dedupe_hash") or "")
            if dedupe_hash and dedupe_hash in state.persisted_quality_hashes:
                continue
            quality_row = dict(
                connection_epoch=int(quality["connection_epoch"]),
                receive_ordinal=int(quality["receive_ordinal"]),
                channel="level2",
                classification=str(quality["classification"]),
                reason=str(quality.get("reason") or "stream quality event"),
                detected_at=quality["detected_at"],
                raw_record_id=quality.get("raw_record_id"),
                sequence_before=quality.get("sequence_before"),
                sequence_after=quality.get("sequence_after"),
                evidence=quality.get("evidence"),
            )
            if dedupe_hash:
                state.persisted_quality_hashes.add(dedupe_hash)
            quality_writes.append((quality_row, None))

        completion = {
                "manifest_id": commit.manifest_id,
                "spool_segment_id": segment.spool_segment_id,
                "record_count": len(records),
                "snapshot_count": len(snapshots),
                "batch_count": len(batches),
                "mutation_count": sum(
                    len(row.event.mutations) for row in batches
                ),
                "checkpoint_ids": checkpoint_ids,
                "lifecycle": reducer.lifecycle.value,
                "state_hash": reducer.current_state_hash,
                "terminal": checkpoint.terminal,
        }
        try:
            if claim.segmented_book:
                evidence = dict(project.evidence, contract=book_contract(claim),
                                known_at=datetime.now(UTC).isoformat())
                ingest = event_writer.commit_book_segment(
                    source_segment={
                        "manifest_id": commit.manifest_id, "checkpoints": checkpoint_objects,
                        "quality": quality_writes, "evidence": evidence,
                        "completion": dict(completion, feature_inserted=0, feature_noop=0),
                    },
                    ingest_options=ingest_options,
                )
                reducer.release_delivery_hashes()
            else:
                ingest = self.repository.ingest_book_facts(claim, **ingest_options)
        except CanonicalBookPrefixBudgetExceeded as exc:
            if claim.segmented_book:
                raise
            # The first valid snapshot may follow a long invalid/control-only
            # epoch. Publish resumable raw custody before retrying the same
            # canonical operation, leaving the local spool until it commits.
            if len(exc.prefixes) != 1 or exc.prefixes[0]["connection_epoch"] != connection_epoch:
                raise
            prefix = exc.prefixes[0]
            deadline = time.monotonic() + _BOOK_PREFIX_ATTEMPT_SECONDS

            def check_budget():
                if time.monotonic() >= deadline:
                    raise RuntimeError("continuous_l2_raw_prefix_time_budget_exceeded")

            for _ in range(_BOOK_PREFIX_CHUNKS_PER_ATTEMPT):
                progress = self.repository.prepare_level2_raw_prefix(
                    claim, prefix=prefix, object_store=object_store,
                    temporary_directory=temporary_root, check_budget=check_budget,
                )
                if progress is None:
                    break
                logger.info(
                    "continuous_l2_raw_prefix_verified | definition_id=%s session_id=%s epoch=%s "
                    "first_receive_ordinal=%s last_receive_ordinal=%s required_receive_ordinal=%s",
                    claim.definition_id, claim.session_id, connection_epoch, progress["first_receive_ordinal"],
                    progress["last_receive_ordinal"], progress["required_receive_ordinal"],
                )
                if progress["last_receive_ordinal"] == prefix["receive_ordinal"]:
                    break
            else:
                raise RuntimeError("continuous_l2_raw_prefix_pending: retry committed progress") from exc
            ingest = self.repository.ingest_book_facts(claim, **ingest_options)

        bbo_facts = ()
        depth_facts = ()
        response_facts = ()
        feature_inserted = 0
        feature_noop = 0
        book_features_computed_at = None
        if valid_states:
            required = (
                "bbo_series_id",
                "depth_series_id",
                "base_currency",
                "quote_currency",
            )
            if not all(name in config for name in required):
                raise RuntimeError(
                    "market_book_feature_config_missing: re-run pair configuration"
                )
            valuation = MarketStateValuationContract(
                product_definition_version_id=str(
                    config.get("product_definition_version_id") or ""
                ),
                provider_size_unit=str(config.get("provider_size_unit") or ""),
                base_currency=str(config.get("base_currency") or ""),
                quote_currency=str(config.get("quote_currency") or ""),
                contract_size=config.get("contract_size"),
            )
            book_features_computed_at = datetime.now(UTC)
            bbo_facts, depth_facts = derive_book_features(
                valid_states,
                contract=valuation,
                bbo_series_id=int(config["bbo_series_id"]),
                depth_series_id=int(config["depth_series_id"]),
                computed_at=book_features_computed_at,
            )
            feature_outcome = self.repository.ingest_market_state_features(
                bbo_facts=bbo_facts,
                depth_facts=depth_facts,
            )
            feature_inserted += feature_outcome.inserted_count
            feature_noop += feature_outcome.noop_count
            response_config = (
                "trade_series_id",
                "flow_feature_series_ids",
                "response_feature_series_id",
            )
            if all(name in config for name in response_config):
                response_start = min(
                    row.effective_at for row in valid_states
                ) - timedelta(seconds=2)
                response_end = max(
                    row.effective_at for row in valid_states
                ) + timedelta(seconds=2)
                response_known_at = datetime.now(UTC)
                flow_rows = self.repository.read_trade_flow_features(
                    series_id=int(dict(config["flow_feature_series_ids"])["1"]),
                    start=response_start,
                    end=response_end,
                    known_at=response_known_at,
                )
                trade_rows = self.repository.read_trades(
                    series_id=int(config["trade_series_id"]),
                    start=response_start,
                    end=response_end,
                    known_at_lte=response_known_at,
                )
                response_facts = derive_response_features(
                    valid_states,
                    tuple(row.fact for row in trade_rows),
                    flow_rows,
                    contract=valuation,
                    series_id=int(config["response_feature_series_id"]),
                    computed_at=response_known_at,
                )
                response_outcome = self.repository.ingest_market_state_features(
                    response_facts=response_facts
                )
                feature_inserted += response_outcome.inserted_count
                feature_noop += response_outcome.noop_count

        if not claim.segmented_book:
            for data, link in quality_writes:
                quality_id = self.repository.record_quality_event(claim, **data)
                if link:
                    self.repository.link_book_quality_event(claim, quality_event_id=quality_id, **link)
        counters["quality_events"] += len(quality_writes)
        counters["book_snapshots"] += len(snapshots)
        counters["book_batches"] += len(batches)
        counters["book_mutations"] += sum(
            len(row.event.mutations) for row in batches
        )
        counters["book_checkpoints"] += len(checkpoint_ids)
        counters["book_features"] += (
            len(bbo_facts) + len(depth_facts) + len(response_facts)
        )
        if not claim.segmented_book:
            if book_features_computed_at is not None:
                completion["book_features_computed_at"] = book_features_computed_at.isoformat()
            completion_id = event_writer.append(
                connection_epoch=connection_epoch, event_type="book_segment_canonicalized",
                occurred_at=datetime.now(UTC),
                evidence=dict(completion, feature_inserted=feature_inserted, feature_noop=feature_noop,
                              book_ingest_commit_seq=ingest.max_commit_seq),
            )
        segment.mark_database_acknowledged(
            manifest_id=commit.manifest_id,
            object_key=acknowledgement.object_key,
            object_sha256=acknowledgement.sha256,
        )
        segment.discard_acknowledged_spool()
        if checkpoint.terminal and not claim.segmented_book:
            event_writer.terminal_book_completion = completion_id
        logger.info(
            "continuous_l2_segment_committed | definition_id=%s session_id=%s "
            "connection_epoch=%s segment_id=%s records=%s snapshots=%s "
            "batches=%s mutations=%s checkpoints=%s terminal=%s",
            claim.definition_id,
            claim.session_id,
            connection_epoch,
            segment.spool_segment_id,
            len(records),
            len(snapshots),
            len(batches),
            sum(len(row.event.mutations) for row in batches),
            len(checkpoint_ids),
            checkpoint.terminal,
        )
        if checkpoint.terminal:
            self._retire_epoch_state(
                states=states,
                connection_epoch=connection_epoch,
                claim=claim,
            )
        # Control-only startup segments can precede the first book event.
        # Once updates arrive, a missing snapshot also needs resynchronization.
        return (
            state.book_last_position is not None
            and reducer.lifecycle is not BookLifecycle.VALID
        )

    def _finalize_trade_segment(
        self,
        *,
        claim: StreamClaim,
        checkpoint: _SegmentCheckpoint,
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        event_writer: _SessionEventWriter,
        states: dict[int, _EpochProjectionState],
        counters: dict[str, int],
    ) -> None:
        segment = checkpoint.segment
        encoded, acknowledgement, records = publish_spool_archive(
            segment,
            object_store=object_store,
            temporary_directory=temporary_root,
        )
        commit = self.repository.commit_archive(
            claim,
            encoded=encoded,
            acknowledgement=acknowledgement,
            records=records,
        )
        counters["manifests"] += 1
        connection_epoch = records[0].connection_epoch
        state = states.setdefault(connection_epoch, _EpochProjectionState())
        analysis = checkpoint.analysis
        coverage_interval_id = build_trade_coverage_interval_id(
            definition_id=claim.definition_id,
            session_id=claim.session_id,
            connection_epoch=connection_epoch,
            provider_product_id=claim.provider_product_id,
        )

        quality_rows = tuple(analysis.quality_events) + tuple(
            checkpoint.external_quality
        )
        for quality in quality_rows:
            dedupe_hash = str(quality.get("dedupe_hash") or "")
            if dedupe_hash and dedupe_hash in state.persisted_quality_hashes:
                continue
            quality_id = self.repository.record_quality_event(
                claim,
                connection_epoch=connection_epoch,
                receive_ordinal=int(quality["receive_ordinal"]),
                channel=str(quality["channel"]),
                classification=str(quality["classification"]),
                reason=str(quality.get("reason") or "unspecified stream quality event"),
                detected_at=quality["detected_at"],
                raw_record_id=quality.get("raw_record_id"),
                coverage_interval_id=(
                    coverage_interval_id
                    if bool(quality.get("invalidating"))
                    else None
                ),
                sequence_before=quality.get("sequence_before"),
                sequence_after=quality.get("sequence_after"),
                evidence=quality.get("evidence"),
            )
            if dedupe_hash:
                state.persisted_quality_hashes.add(dedupe_hash)
            if bool(quality.get("invalidating")):
                state.invalidating_quality_ids.append(quality_id)
            counters["quality_events"] += 1

        coverage_opened = bool(
            analysis.subscription_acknowledged
            and analysis.heartbeat_healthy
            and analysis.snapshot_accepted
            and analysis.coverage_opening_ordinal is not None
            and analysis.coverage_opening_effective_at is not None
            and analysis.coverage_last_ordinal is not None
            and analysis.coverage_last_effective_at is not None
        )
        if coverage_opened and state.opening_session_event_id is None:
            opening_record = next(
                (
                    record
                    for record in records
                    if record.receive_ordinal == analysis.coverage_opening_ordinal
                ),
                None,
            )
            if opening_record is None:
                raise RuntimeError(
                    "continuous_collector_coverage_opening_missing: "
                    f"definition_id={claim.definition_id} "
                    f"session_id={claim.session_id} epoch={connection_epoch} "
                    f"ordinal={analysis.coverage_opening_ordinal}"
                )
            state.opening_session_event_id = event_writer.append(
                connection_epoch=connection_epoch,
                event_type="trade_coverage_opened",
                occurred_at=analysis.coverage_opening_effective_at,
                evidence={
                    "raw_record_id": opening_record.raw_record_id,
                    "receive_ordinal": opening_record.receive_ordinal,
                    "ordering_assurance": (
                        OrderingAssurance.PROVIDER_SEQUENCE_CONTIGUOUS.value
                    ),
                },
            )
            state.opening_raw_record_id = opening_record.raw_record_id
            state.opening_receive_ordinal = opening_record.receive_ordinal
            state.opening_effective_at = analysis.coverage_opening_effective_at

        parser = CoinbaseMessageParser(
            symbol_by_product_id={
                claim.provider_product_id: claim.provider_product_id
            }
        )
        translated = []
        quarantined_by_record: dict[str, dict[str, Any]] = {}
        product_contract = self.repository.get_product_contract(
            str(claim.config["product_definition_version_id"])
        )
        for record in records:
            events = parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={
                    "raw_record_id": record.raw_record_id,
                    "spool_segment_id": record.spool_segment_id,
                    "connection_epoch": record.connection_epoch,
                    "receive_ordinal": record.receive_ordinal,
                },
            )
            for event in events:
                if event.event_kind != "market_trade":
                    continue
                delivery_kind = str(event.payload.get("type") or "").lower()
                coverage_ref = (
                    coverage_interval_id
                    if state.opening_receive_ordinal is not None
                    and delivery_kind == "update"
                    and record.receive_ordinal >= state.opening_receive_ordinal
                    else None
                )
                try:
                    translated.append(
                        translate_coinbase_market_trade(
                            event,
                            contract=product_contract,
                            raw_record_id=record.raw_record_id,
                            connection_epoch=record.connection_epoch,
                            receive_ordinal=record.receive_ordinal,
                            accepted_at=datetime.now(UTC),
                            coverage_interval_id=coverage_ref,
                        )
                    )
                except UnsupportedMarketTradeSideError as exc:
                    quarantined = QuarantinedTradeSide(
                        event=event,
                        provider_side=exc.provider_side,
                        invalidates_coverage=coverage_ref is not None,
                    )
                    grouped = quarantined_by_record.setdefault(
                        record.raw_record_id,
                        {"record": record, "observations": []},
                    )
                    grouped["observations"].append(quarantined)

        quarantined_count = 0
        for grouped in quarantined_by_record.values():
            quality = build_trade_side_quarantine_quality(
                record=grouped["record"],
                observations=grouped["observations"],
                detected_at=datetime.now(UTC),
            )
            quarantined_count += int(
                dict(quality.get("evidence") or {}).get(
                    "quarantined_trade_count", 0
                )
            )
            dedupe_hash = str(quality.get("dedupe_hash") or "")
            if dedupe_hash and dedupe_hash in state.persisted_quality_hashes:
                continue
            quality_id = self.repository.record_quality_event(
                claim,
                connection_epoch=int(quality["connection_epoch"]),
                receive_ordinal=int(quality["receive_ordinal"]),
                channel=str(quality["channel"]),
                classification=str(quality["classification"]),
                reason=str(quality["reason"]),
                detected_at=quality["detected_at"],
                raw_record_id=quality.get("raw_record_id"),
                coverage_interval_id=(
                    coverage_interval_id
                    if bool(quality.get("invalidating"))
                    else None
                ),
                sequence_before=quality.get("sequence_before"),
                sequence_after=quality.get("sequence_after"),
                evidence=quality.get("evidence"),
            )
            if dedupe_hash:
                state.persisted_quality_hashes.add(dedupe_hash)
            if bool(quality.get("invalidating")):
                state.invalidating_quality_ids.append(quality_id)
            counters["quality_events"] += 1
        counters["trade_rejected"] += quarantined_count
        try:
            trade_outcome = self.repository.ingest_trades(
                claim,
                facts=translated,
                require_archive_mapping=True,
            )
        except MarketTradeConflictError as exc:
            conflict = translated[0] if translated else None
            self.repository.record_quality_event(
                claim,
                connection_epoch=connection_epoch,
                receive_ordinal=(
                    conflict.receive_ordinal
                    if conflict is not None
                    else records[-1].receive_ordinal
                ),
                channel="market_trades",
                classification="provider_trade_conflict",
                reason=str(exc),
                detected_at=datetime.now(UTC),
                raw_record_id=(
                    conflict.raw_record_id
                    if conflict is not None
                    else records[-1].raw_record_id
                ),
                coverage_interval_id=coverage_interval_id,
            )
            raise
        counters["trade_inserted"] += trade_outcome.inserted_count
        counters["trade_noop"] += trade_outcome.noop_count

        coverage: TradeCoverageIntervalVersion | None = None
        if coverage_opened and state.opening_session_event_id is not None:
            last_record = next(
                (
                    record
                    for record in reversed(records)
                    if record.receive_ordinal == analysis.coverage_last_ordinal
                ),
                None,
            )
            if last_record is None:
                raise RuntimeError(
                    "continuous_collector_coverage_watermark_missing: "
                    f"definition_id={claim.definition_id} "
                    f"session_id={claim.session_id} epoch={connection_epoch} "
                    f"ordinal={analysis.coverage_last_ordinal}"
                )
            state.coverage_revision += 1
            status = (
                CoverageStatus.INVALID
                if state.invalidating_quality_ids
                else (
                    CoverageStatus.CLOSED_VALID
                    if checkpoint.terminal
                    else CoverageStatus.OPEN_VALID
                )
            )
            # Invalid coverage is closed at the last mapped raw evidence even
            # when transport remains open. Projection rejection must not force
            # a stream restart or invent a transport-disconnect event.
            closing = checkpoint.terminal or status is CoverageStatus.INVALID
            coverage = TradeCoverageIntervalVersion(
                interval_id=coverage_interval_id,
                revision=state.coverage_revision,
                definition_id=claim.definition_id,
                session_id=claim.session_id,
                connection_epoch=connection_epoch,
                provider_product_id=claim.provider_product_id,
                channel="market_trades",
                status=status,
                ordering_assurance=OrderingAssurance.PROVIDER_SEQUENCE_CONTIGUOUS,
                archive_status=ArchiveStatus.COMPLETE,
                opening_raw_record_id=str(state.opening_raw_record_id),
                opening_receive_ordinal=int(state.opening_receive_ordinal or 0),
                opening_effective_at=state.opening_effective_at,
                last_raw_record_id=last_record.raw_record_id,
                last_receive_ordinal=last_record.receive_ordinal,
                last_effective_at=analysis.coverage_last_effective_at,
                closing_raw_record_id=last_record.raw_record_id if closing else None,
                closing_receive_ordinal=(
                    last_record.receive_ordinal if closing else None
                ),
                closing_effective_at=(
                    analysis.coverage_last_effective_at if closing else None
                ),
                canonicalization_watermark_ordinal=last_record.receive_ordinal,
                archive_complete_through_ordinal=last_record.receive_ordinal,
                known_at=datetime.now(UTC),
                first_provider_sequence_num=analysis.coverage_first_sequence_num,
                last_provider_sequence_num=analysis.coverage_last_sequence_num,
                gap_quality_event_ids=tuple(state.invalidating_quality_ids),
                opening_evidence={
                    "subscription_acknowledged": True,
                    "heartbeat_healthy": True,
                    "snapshot_accepted": True,
                },
                closing_evidence=(
                    {
                        "reason": (
                            checkpoint.terminal_reason
                            if checkpoint.terminal
                            else "projection_invalidated"
                        ),
                        "all_raw_records_mapped": True,
                    }
                    if closing
                    else {}
                ),
            )
            self.repository.append_coverage_version(
                claim,
                coverage=coverage,
                opening_session_event_id=state.opening_session_event_id,
                closing_session_event_id=(
                    checkpoint.closing_session_event_id if closing else None
                ),
            )
            if coverage.status is not CoverageStatus.INVALID:
                self._materialize_completed_buckets(
                    claim=claim,
                    coverage=coverage,
                    state=state,
                )

        event_writer.append(
            connection_epoch=connection_epoch,
            event_type="segment_canonicalized",
            occurred_at=datetime.now(UTC),
            evidence={
                "manifest_id": commit.manifest_id,
                "spool_segment_id": segment.spool_segment_id,
                "record_count": len(records),
                "trade_requested": trade_outcome.requested_count,
                "trade_inserted": trade_outcome.inserted_count,
                "trade_noop": trade_outcome.noop_count,
                "trade_rejected": quarantined_count,
                "coverage_revision": (
                    coverage.revision if coverage is not None else None
                ),
                "terminal": checkpoint.terminal,
            },
        )
        segment.mark_database_acknowledged(
            manifest_id=commit.manifest_id,
            object_key=acknowledgement.object_key,
            object_sha256=acknowledgement.sha256,
        )
        segment.discard_acknowledged_spool()
        logger.info(
            "continuous_collector_segment_committed | definition_id=%s "
            "session_id=%s connection_epoch=%s segment_id=%s records=%s "
            "manifest_id=%s trade_inserted=%s trade_noop=%s "
            "trade_rejected=%s terminal=%s",
            claim.definition_id,
            claim.session_id,
            connection_epoch,
            segment.spool_segment_id,
            len(records),
            commit.manifest_id,
            trade_outcome.inserted_count,
            trade_outcome.noop_count,
            quarantined_count,
            checkpoint.terminal,
        )
        if checkpoint.terminal:
            self._retire_epoch_state(
                states=states,
                connection_epoch=connection_epoch,
                claim=claim,
            )

    @staticmethod
    def _retire_epoch_state(
        *,
        states: dict[int, _EpochProjectionState],
        connection_epoch: int,
        claim: StreamClaim,
    ) -> None:
        retired = states.pop(connection_epoch, None)
        if retired is None:
            raise RuntimeError(
                "continuous_collector_epoch_retirement_invalid: "
                f"definition_id={claim.definition_id} "
                f"session_id={claim.session_id} epoch={connection_epoch}"
            )
        logger.debug(
            "continuous_collector_epoch_state_retired | definition_id=%s "
            "session_id=%s connection_epoch=%s remaining_epochs=%s",
            claim.definition_id,
            claim.session_id,
            connection_epoch,
            len(states),
        )

    def _materialize_completed_buckets(
        self,
        *,
        claim: StreamClaim,
        coverage: TradeCoverageIntervalVersion,
        state: _EpochProjectionState,
    ) -> None:
        aggregate_series_ids = {
            int(key): int(value)
            for key, value in dict(
                claim.config.get("aggregate_series_ids") or {}
            ).items()
        }
        flow_feature_series_ids = {
            int(key): int(value)
            for key, value in dict(
                claim.config.get("flow_feature_series_ids") or {}
            ).items()
        }
        for interval in (1, 60):
            if interval not in aggregate_series_ids:
                raise RuntimeError(
                    "continuous_collector_aggregate_config_missing: "
                    f"definition_id={claim.definition_id} interval={interval}"
                )
            if interval not in flow_feature_series_ids:
                raise RuntimeError(
                    "continuous_collector_flow_config_missing: "
                    f"definition_id={claim.definition_id} interval={interval}"
                )
            cursor = state.next_bucket_start.get(interval)
            if cursor is None:
                cursor = bucket_start_for(
                    coverage.opening_effective_at,
                    interval_seconds=interval,
                )
                if cursor < coverage.opening_effective_at:
                    cursor += timedelta(seconds=interval)
            bucket_starts: list[datetime] = []
            while (
                cursor + timedelta(seconds=interval)
                <= coverage.last_effective_at
            ):
                bucket_starts.append(cursor)
                cursor += timedelta(seconds=interval)
            state.next_bucket_start[interval] = cursor
            if not bucket_starts:
                continue
            range_end = bucket_starts[-1] + timedelta(seconds=interval)
            records = self.repository.read_trades(
                series_id=claim.series_id,
                start=bucket_starts[0],
                end=range_end,
                known_at_lte=coverage.known_at,
            )
            eligible_trades = [
                record.fact
                for record in records
                if record.fact.coverage_interval_id == coverage.interval_id
            ]
            by_bucket: dict[datetime, list[Any]] = {
                bucket_start: [] for bucket_start in bucket_starts
            }
            for trade in eligible_trades:
                trade_bucket = bucket_start_for(
                    trade.provider_event_time,
                    interval_seconds=interval,
                )
                if trade_bucket in by_bucket:
                    by_bucket[trade_bucket].append(trade)
            aggregates = [
                aggregate_trade_bucket(
                    by_bucket[bucket_start],
                    interval_seconds=interval,
                    bucket_start=bucket_start,
                    coverage=coverage,
                    computed_at=max(
                        datetime.now(UTC),
                        bucket_start + timedelta(seconds=interval),
                    ),
                )
                for bucket_start in bucket_starts
            ]
            aggregate_outcome = self.repository.ingest_aggregates(
                series_id=aggregate_series_ids[interval],
                facts=aggregates,
            )
            features = []
            for aggregate in aggregates:
                feature = derive_trade_flow_feature(
                    series_id=flow_feature_series_ids[interval],
                    source_trade_flow_series_id=aggregate_series_ids[interval],
                    aggregate=aggregate,
                    trades=by_bucket[aggregate.bucket_start],
                    computed_at=max(datetime.now(UTC), aggregate.bucket_end),
                )
                if feature is not None:
                    features.append(feature)
            feature_outcome = self.repository.ingest_market_state_features(
                flow_facts=features
            )
            inserted_buckets = aggregate_outcome.inserted_count
            inserted_features = feature_outcome.inserted_count
            if inserted_buckets or inserted_features:
                logger.debug(
                    "continuous_collector_buckets_materialized | "
                    "definition_id=%s session_id=%s connection_epoch=%s "
                    "interval_seconds=%s aggregate_inserted=%s "
                    "feature_inserted=%s next_bucket_start=%s",
                    claim.definition_id,
                    claim.session_id,
                    coverage.connection_epoch,
                    interval,
                    inserted_buckets,
                    inserted_features,
                    cursor.isoformat(),
                )


# Compatibility names retained for existing callers. New registrations should
# use the provider-qualified adapter classes and provider-neutral runtime module.
ContinuousMarketStructureCollector = ContinuousStreamRuntime
MarketTradeProjectionAdapter = CoinbaseMarketTradeProjectionAdapter
Level2BookProjectionAdapter = CoinbaseLevel2BookProjectionAdapter
continuous_stream_runtime = ContinuousStreamRuntime()
continuous_market_structure_collector = continuous_stream_runtime


__all__ = [
    "CoinbaseContinuousTransportAdapter",
    "CoinbaseLevel2BookProjectionAdapter",
    "CoinbaseMarketTradeProjectionAdapter",
    "ContinuousCaptureAnalyzer",
    "ContinuousProjectionAdapter",
    "ContinuousTransportAdapter",
    "ContinuousMarketStructureCollector",
    "ContinuousStreamRuntime",
    "Level2BookProjectionAdapter",
    "MarketTradeProjectionAdapter",
    "continuous_market_structure_collector",
    "continuous_stream_runtime",
]
