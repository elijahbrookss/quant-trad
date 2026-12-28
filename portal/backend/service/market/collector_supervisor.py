"""Generic supervision for worker-owned continuous collector adapters."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Mapping, Protocol, Sequence

from core.storage_mounts import StorageMountError
from market_data.collector_operations import CollectorAction, CollectorKind
from market_data.stream_enrollment import BookDeliveryRelease, book_output_series

from ..storage.repos.market_structure import (
    PostgresMarketStructureRepository,
    market_structure_repository,
)
from ..storage.repos.collector_operations import (
    PostgresCollectorOperationsRepository,
    collector_operations_repository,
)
from .continuous_stream_collector import (
    DEFAULT_STORAGE_ROOT,
    CoinbaseContinuousTransportAdapter,
    CoinbaseLevel2BookProjectionAdapter,
    CoinbaseMarketTradeProjectionAdapter,
    live_spool_tracker,
)
from .continuous_stream_runtime import (
    ContinuousStreamRuntime,
    continuous_stream_runtime,
)
from .collector_safety import evaluate_collector_safety


logger = logging.getLogger(__name__)


class ContinuousCollectorAdapter(Protocol):
    """One provider/domain implementation behind the generic supervisor."""

    adapter_id: str

    def supports(self, definition: Mapping[str, Any]) -> bool:
        ...

    def registration_errors(self, definition: Mapping[str, Any]) -> list[str]:
        ...

    async def run(
        self,
        *,
        definition_id: str,
        owner_id: str,
        stop_requested,
        bounded_validation: bool,
    ) -> Mapping[str, Any]:
        ...


class CoinbaseMarketTradeCollectorAdapter:
    """Compose Coinbase transport with the market-trade projection."""

    adapter_id = "coinbase.market_structure_trades.v1"
    _take_book_release = None

    def __init__(
        self,
        collector: ContinuousStreamRuntime = continuous_stream_runtime,
        projection=None,
        transport=None,
    ) -> None:
        self.collector = collector
        self.projection = projection or CoinbaseMarketTradeProjectionAdapter()
        self.transport = transport or CoinbaseContinuousTransportAdapter()

    def supports(self, definition: Mapping[str, Any]) -> bool:
        return self.transport.supports(definition) and tuple(
            definition.get("channels") or ()
        ) == self.projection.channels

    def registration_errors(self, definition: Mapping[str, Any]) -> list[str]:
        config = dict(definition.get("config") or {})
        reasons = []
        for key in (
            "product_definition_version_id",
            "aggregate_series_ids",
            "flow_feature_series_ids",
        ):
            if not config.get(key):
                reasons.append(f"config_missing:{key}")
        for key in ("aggregate_series_ids", "flow_feature_series_ids"):
            values = dict(config.get(key) or {})
            if not {"1", "60"}.issubset(values):
                reasons.append(f"config_incomplete:{key}")
        return reasons

    async def run(
        self,
        *,
        definition_id: str,
        owner_id: str,
        stop_requested,
        bounded_validation: bool,
    ) -> Mapping[str, Any]:
        return await self.collector.run(
            definition_id=definition_id,
            owner_id=owner_id,
            stop_requested=stop_requested,
            bounded_validation=bounded_validation,
            projection=self.projection,
            transport=self.transport,
            take_book_release=self._take_book_release,
        )


class CoinbaseLevel2CollectorAdapter(CoinbaseMarketTradeCollectorAdapter):
    """Compose Coinbase transport with the stateful Level 2 projection."""

    adapter_id = "coinbase.market_structure_level2.v1"

    def __init__(
        self,
        collector: ContinuousStreamRuntime = continuous_stream_runtime,
    ) -> None:
        super().__init__(
            collector,
            projection=CoinbaseLevel2BookProjectionAdapter(),
            transport=CoinbaseContinuousTransportAdapter(),
        )
        self._release_lock = threading.Lock()
        self._pending_release: BookDeliveryRelease | None = None

    def _request_release(self, release):
        with self._release_lock:
            if self._pending_release is not None:
                raise RuntimeError("book_handoff_already_pending")
            self._pending_release = release

    async def run(self, **options):
        try:
            return await super().run(**options)
        finally:
            with self._release_lock:
                if self._pending_release and self._pending_release.definition_id == options["definition_id"]:
                    logger.warning("book_handoff_unconsumed | review_id=%s", self._pending_release.review_id)
                    self._pending_release = None

    def _take_book_release(self, claim):
        pending = self._pending_release
        if pending is None or pending.definition_id != claim.definition_id:
            return None
        with self._release_lock:
            if self._pending_release is not pending:
                return None
            self._pending_release = None
        if not pending.releases(claim):
            logger.warning("book_handoff_stale | definition_id=%s review_id=%s",
                           claim.definition_id, pending.review_id)
            return None
        return pending


    def supports(self, definition: Mapping[str, Any]) -> bool:
        return self.transport.supports(definition) and tuple(
            definition.get("channels") or ()
        ) == self.projection.channels

    def registration_errors(self, definition: Mapping[str, Any]) -> list[str]:
        config = dict(definition.get("config") or {})
        reasons = []
        for key in (
            "product_definition_version_id",
            "bbo_series_id",
            "depth_series_id",
            "response_feature_series_id",
            "trade_series_id",
            "flow_feature_series_ids",
        ):
            if not config.get(key):
                reasons.append(f"config_missing:{key}")
        flow_series = dict(config.get("flow_feature_series_ids") or {})
        if not {"1", "60"}.issubset(flow_series):
            reasons.append("config_incomplete:flow_feature_series_ids")
        # Legacy manually defined streams predate fleet output declarations.
        # An enrolled stream may shed deliveries only with a matching release.
        if "book_delivery_release" in config:
            try:
                release = BookDeliveryRelease.active_for(config)
                if (release.definition_id, release.series_id) != (definition["id"], definition["series_id"]):
                    reasons.append("config_mismatch:book_delivery_release")
            except (TypeError, ValueError):
                reasons.append("config_invalid:book_delivery_release")
        elif config.get("enrollment_id") and config.get("output_series") != book_output_series(
                definition["series_id"], config.get("bbo_series_id"), config.get("depth_series_id"),
                config.get("response_feature_series_id")):
            reasons.append("config_mismatch:output_series")
        return reasons


class CollectorAdapterRegistry:
    """Explicit registry; unsupported definitions fail loud."""

    def __init__(self, adapters: Sequence[ContinuousCollectorAdapter] = ()) -> None:
        self._adapters: dict[str, ContinuousCollectorAdapter] = {}
        for adapter in adapters:
            self.register(adapter)

    def register(self, adapter: ContinuousCollectorAdapter) -> None:
        adapter_id = str(adapter.adapter_id or "").strip()
        if not adapter_id:
            raise ValueError("continuous_collector_adapter_invalid: id is required")
        if adapter_id in self._adapters:
            raise ValueError(
                f"continuous_collector_adapter_duplicate: adapter_id={adapter_id}"
            )
        self._adapters[adapter_id] = adapter

    def resolve(self, definition: Mapping[str, Any]) -> ContinuousCollectorAdapter:
        matches = [
            adapter
            for adapter in self._adapters.values()
            if adapter.supports(definition)
        ]
        if len(matches) != 1:
            raise ValueError(
                "continuous_collector_adapter_resolution_failed: "
                f"definition_id={definition.get('id')} matches={len(matches)}"
            )
        return matches[0]

    def catalog(self) -> list[str]:
        return sorted(self._adapters)


@dataclass
class _TaskState:
    definition_id: str
    adapter_id: str
    control_generation: int
    stop_event: threading.Event
    task: asyncio.Task
    started_at: datetime
    restart_count: int = 0
    last_error: str | None = None


class ContinuousCollectorSupervisor:
    """Discover enabled definitions and own one task per stream."""

    def __init__(
        self,
        *,
        owner_id: str,
        repository: PostgresMarketStructureRepository = market_structure_repository,
        operations_repository: PostgresCollectorOperationsRepository = (
            collector_operations_repository
        ),
        registry: CollectorAdapterRegistry | None = None,
        poll_seconds: float = 2.0,
    ) -> None:
        self.owner_id = str(owner_id)
        self.repository = repository
        self.operations_repository = operations_repository
        self.registry = registry or CollectorAdapterRegistry(
            (
                CoinbaseMarketTradeCollectorAdapter(),
                CoinbaseLevel2CollectorAdapter(),
            )
        )
        self.poll_seconds = max(0.25, float(poll_seconds))
        self._stop = threading.Event()
        self._drain_deadline = 0.0
        self._thread = threading.Thread(
            target=self._thread_main,
            name="continuous-collector-supervisor",
            daemon=True,
        )
        self._snapshot_lock = threading.Lock()
        self._book_deliveries = {}
        self._snapshot: dict[str, Any] = {
            "state": "starting",
            "adapter_catalog": self.registry.catalog(),
            "tasks": {},
            "errors": {},
        }

    def active_book_deliveries(self):
        """Current book tasks only. None denotes an unbound legacy definition."""
        with self._snapshot_lock:
            return dict(self._book_deliveries) if self._snapshot["state"] == "running" else {}

    def request_book_handoff(self, release: BookDeliveryRelease, *, retained_inputs=None, cancelled=None) -> None:
        """Queue one externally reviewed transition, never an enrollment default.

        The request expires with its exact lease. Only the terminal database
        transaction can change delivery or assign the successor.
        """
        if not isinstance(release, BookDeliveryRelease):
            raise ValueError("book_delivery_release_required")
        did = release.definition_id
        rows = self.repository.list_stream_definitions(definition_id=did)
        if len(rows) != 1:
            raise ValueError("book_handoff_definition_missing")
        definition = rows[0]
        adapter = self.registry.resolve(definition)
        task = self.snapshot()["tasks"].get(did)
        if (not isinstance(adapter, CoinbaseLevel2CollectorAdapter) or self._stop.is_set()
                or not task or task["done"] or task["control_generation"] != release.control_generation
                or not definition["enabled"] or definition["desired_state"] != "running"
                or not definition["lease_current"] or definition["owner_id"] != f"{self.owner_id}:{did}"
                or definition["generation"] != release.definition_generation
                or definition["control_generation"] != release.control_generation
                or definition["lease_generation"] != release.lease_generation
                or definition["series_id"] != release.series_id):
            raise RuntimeError("book_handoff_inactive_or_stale")
        release.successor_config(definition["config"])
        owner = None
        if retained_inputs is not None:
            config = definition["config"]
            if release.delivery != "retained" or retained_inputs != (
                config.get("trade_series_id"), (config.get("flow_feature_series_ids") or {}).get("1")
            ):
                raise ValueError("book_handoff_retained_inputs_mismatch")
            owner = definition["owner_id"]
        self.repository.check_book_handoff(release, definition["config"], current_owner=owner)
        if self._stop.is_set() or (cancelled is not None and cancelled()):
            raise RuntimeError("book_handoff_cancelled")
        adapter._request_release(release)

    def start(self) -> None:
        self._thread.start()

    def _request_stop(self, timeout_seconds: float) -> None:
        # Publish one deadline before signalling the adapters. A second caller
        # can wait for the same drain but cannot extend it.
        with self._snapshot_lock:
            if not self._stop.is_set():
                self._drain_deadline = time.monotonic() + timeout_seconds
                self._stop.set()

    def stop(self, *, timeout_seconds: float = 30.0) -> None:
        timeout_seconds = max(1.0, timeout_seconds)
        self._request_stop(timeout_seconds)
        remaining = max(0.0, self._drain_deadline - time.monotonic())
        self._thread.join(timeout=min(timeout_seconds, remaining))
        if self._thread.is_alive():
            raise RuntimeError(
                "continuous_collector_supervisor_stop_timeout: "
                f"owner_id={self.owner_id}"
            )

        if self.snapshot()["state"] != "stopped":
            raise RuntimeError(
                "continuous_collector_supervisor_stop_failed: "
                f"owner_id={self.owner_id}"
            )

    def snapshot(self) -> dict[str, Any]:
        with self._snapshot_lock:
            return {
                "state": self._snapshot["state"],
                "adapter_catalog": list(self._snapshot["adapter_catalog"]),
                "tasks": {
                    key: dict(value)
                    for key, value in dict(self._snapshot["tasks"]).items()
                },
                "errors": dict(self._snapshot.get("errors") or {}),
            }

    def _publish_snapshot(
        self,
        *,
        state: str,
        tasks: Mapping[str, _TaskState],
        errors: Mapping[str, str] | None = None,
        definitions=None,
    ) -> None:
        payload = {
            definition_id: {
                "adapter_id": item.adapter_id,
                "control_generation": item.control_generation,
                "started_at": item.started_at.isoformat(),
                "restart_count": item.restart_count,
                "last_error": item.last_error,
                "done": item.task.done(),
            }
            for definition_id, item in sorted(tasks.items())
        }
        with self._snapshot_lock:
            # Reuse the ordinary supervisor read. Keep reviewed details out of
            # worker heartbeat JSON, and never infer a commit from queue state.
            self._book_deliveries = {
                key: (definition.get("config") or {}).get("book_delivery_release")
                for key, definition in (definitions or {}).items()
                if key in tasks and tasks[key].adapter_id == CoinbaseLevel2CollectorAdapter.adapter_id
                and not tasks[key].stop_event.is_set() and not payload[key]["done"]
            }
            self._snapshot = {
                "state": state,
                "adapter_catalog": self.registry.catalog(),
                "tasks": payload,
                "errors": dict(sorted((errors or {}).items())),
            }

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run())
        except Exception:
            with self._snapshot_lock:
                self._snapshot["state"] = "failed"
            logger.exception(
                "continuous_collector_supervisor_failed | owner_id=%s",
                self.owner_id,
            )

    async def _run(self) -> None:
        tasks: dict[str, _TaskState] = {}
        restart_after: dict[str, float] = {}
        restart_count: dict[str, int] = {}
        task_errors: dict[str, str] = {}
        failed_tasks: set[str] = set()
        self._publish_snapshot(state="running", tasks=tasks, errors=task_errors)
        while not self._stop.is_set():
            definitions = self.repository.list_stream_definitions()
            definitions_by_id = {
                str(item["id"]): item for item in definitions
            }
            now = datetime.now(UTC)
            desired: dict[str, tuple[Mapping[str, Any], int]] = {}
            completed_this_pass: set[str] = set()
            for definition_id, definition in definitions_by_id.items():
                if not bool(definition.get("enabled")) or str(
                    definition.get("desired_state") or ""
                ) != "running":
                    continue
                adapter_supported = True
                try:
                    self.registry.resolve(definition)
                except ValueError:
                    adapter_supported = False
                state = tasks.get(definition_id)
                generation = int(definition.get("control_generation") or 0)
                checks = dict(
                    definition=definition,
                    repository=self.repository,
                    adapter_supported=adapter_supported,
                    storage_root=DEFAULT_STORAGE_ROOT,
                )
                current_owner = False
                if state is None or state.task.done():
                    qualification, safety = await asyncio.to_thread(
                        evaluate_collector_safety, **checks
                    )
                else:
                    current_owner = (
                        not state.stop_event.is_set()
                        and state.control_generation == generation
                    )
                    tracker = live_spool_tracker(state.task) if current_owner else None
                    if tracker is not None and tracker.confirmed_bytes is None:
                        # Never sample mutable paths outside the writer's fence.
                        try:
                            scan = await asyncio.to_thread(tracker.reconcile)
                        except (StorageMountError, OSError):
                            logger.exception(
                                "collector_safety_reconciliation_failed | definition_id=%s",
                                definition_id,
                            )
                        else:
                            if not scan.applied:
                                tracker = None
                        if self._stop.is_set():
                            break
                        if live_spool_tracker(state.task) is not tracker:
                            tracker = None
                    qualification, safety = evaluate_collector_safety(
                        **checks, tracker=tracker, owner_active=True
                    )
                if self._stop.is_set():
                    break
                if safety.severity == "warning":
                    window = int(now.timestamp()) // 300
                    reason_key = ",".join(safety.reasons)
                    request_digest = hashlib.sha256(
                        f"{definition_id}:{qualification.policy_hash}:{window}:{reason_key}".encode()
                    ).hexdigest()
                    self.repository.record_automatic_warning(
                        request_id=f"auto-warning:{request_digest}",
                        definition_id=definition_id,
                        owner_id=self.owner_id,
                        reason=reason_key,
                        policy_hash=qualification.policy_hash,
                        evidence=safety.evidence,
                    )
                if not qualification.qualified:
                    if current_owner and qualification.reasons == ("spool_measurement_pending",):
                        # Only this already-admitted task may finish recovery.
                        # No replacement can start until its files are released.
                        desired[definition_id] = (definition, generation)
                        continue
                    if (
                        safety.severity == "critical"
                        and "safety_halt_active" not in qualification.reasons
                    ):
                        reason_key = ",".join(safety.reasons)
                        # The qualification binds the stream, policy, measurements
                        # and evaluation time. A new breach after acknowledgement
                        # must not replay the original halt or pause.
                        request_digest = hashlib.sha256(
                            f"{generation}:{qualification.evidence_hash}".encode()
                        ).hexdigest()
                        self.repository.record_safety_event(
                            request_id=f"auto-halt:{request_digest}",
                            scope_type="stream",
                            scope_id=definition_id,
                            event_type="halted",
                            severity="critical",
                            actor_id=f"supervisor:{self.owner_id}",
                            reason=reason_key,
                            policy_hash=qualification.policy_hash,
                            evidence=safety.evidence,
                        )
                        self.operations_repository.apply_lifecycle_action(
                            request_id=f"auto-pause:{request_digest}",
                            collector_id=definition_id,
                            collector_kind=CollectorKind.CONTINUOUS_STREAM,
                            action=CollectorAction.PAUSE,
                            requested_at=now,
                            actor_id=f"supervisor:{self.owner_id}",
                            context={
                                "reason": "collector_safety_not_qualified",
                                "policy_hash": qualification.policy_hash,
                                "evidence": safety.evidence,
                            },
                        )
                    task_errors[definition_id] = (
                        "collector_safety_not_qualified: "
                        + ",".join(qualification.reasons)
                    )
                    continue
                desired[definition_id] = (definition, generation)

            for definition_id, state in list(tasks.items()):
                desired_item = desired.get(definition_id)
                changed = bool(
                    desired_item is not None
                    and desired_item[1] != state.control_generation
                )
                expected_stop = bool(
                    desired_item is None or changed or self._stop.is_set()
                    or state.stop_event.is_set()
                )
                if expected_stop:
                    state.stop_event.set()
                if not state.task.done():
                    continue
                completed_this_pass.add(definition_id)
                try:
                    result = state.task.result()
                    if expected_stop:
                        failed_tasks.discard(definition_id)
                        logger.info(
                            "continuous_collector_task_stopped | definition_id=%s "
                            "adapter_id=%s control_generation=%s result=%s",
                            definition_id,
                            state.adapter_id,
                            state.control_generation,
                            dict(result),
                        )
                    else:
                        failed_tasks.add(definition_id)
                        state.last_error = "continuous_collector_stopped_unexpectedly"
                        task_errors[definition_id] = state.last_error
                        count = restart_count.get(definition_id, 0) + 1
                        restart_count[definition_id] = count
                        restart_after[definition_id] = (
                            time.monotonic()
                            + min(60.0, float(2 ** min(count, 6)))
                        )
                        logger.error(
                            "continuous_collector_task_stopped_unexpectedly | "
                            "definition_id=%s adapter_id=%s restart_count=%s result=%s",
                            definition_id,
                            state.adapter_id,
                            count,
                            dict(result),
                        )
                except (asyncio.CancelledError, Exception) as exc:
                    failed_tasks.add(definition_id)
                    state.last_error = f"{type(exc).__name__}: {exc}"
                    task_errors[definition_id] = state.last_error
                    if expected_stop:
                        logger.warning(
                            "continuous_collector_task_stop_failed | definition_id=%s "
                            "adapter_id=%s control_generation=%s error=%s",
                            definition_id,
                            state.adapter_id,
                            state.control_generation,
                            exc,
                        )
                    else:
                        count = restart_count.get(definition_id, 0) + 1
                        restart_count[definition_id] = count
                        restart_after[definition_id] = (
                            time.monotonic() + min(60.0, float(2 ** min(count, 6)))
                        )
                        logger.error(
                            "continuous_collector_task_failed | definition_id=%s "
                            "adapter_id=%s control_generation=%s restart_count=%s error=%s",
                            definition_id,
                            state.adapter_id,
                            state.control_generation,
                            count,
                            exc,
                        )
                del tasks[definition_id]

            for definition_id, (definition, control_generation) in desired.items():
                if self._stop.is_set():
                    break
                if definition_id in tasks or definition_id in completed_this_pass:
                    continue
                if time.monotonic() < restart_after.get(definition_id, 0.0):
                    continue
                try:
                    adapter = self.registry.resolve(definition)
                except Exception as exc:
                    task_errors[definition_id] = f"{type(exc).__name__}: {exc}"
                    restart_after[definition_id] = time.monotonic() + 30.0
                    logger.error(
                        "continuous_collector_definition_rejected | "
                        "definition_id=%s control_generation=%s error=%s",
                        definition_id,
                        control_generation,
                        exc,
                    )
                    continue
                task_errors.pop(definition_id, None)
                stop_event = threading.Event()
                task = asyncio.create_task(
                    adapter.run(
                        definition_id=definition_id,
                        owner_id=f"{self.owner_id}:{definition_id}",
                        stop_requested=lambda event=stop_event: (
                            self._stop.is_set() or event.is_set()
                        ),
                        bounded_validation=False,
                    )
                )
                tasks[definition_id] = _TaskState(
                    definition_id=definition_id,
                    adapter_id=adapter.adapter_id,
                    control_generation=control_generation,
                    stop_event=stop_event,
                    task=task,
                    started_at=datetime.now(UTC),
                    restart_count=restart_count.get(definition_id, 0),
                )
                logger.info(
                    "continuous_collector_task_started | definition_id=%s "
                    "adapter_id=%s control_generation=%s",
                    definition_id,
                    adapter.adapter_id,
                    control_generation,
                )
            self._publish_snapshot(
                state="running", tasks=tasks, errors=task_errors, definitions=definitions_by_id
            )
            await asyncio.sleep(self.poll_seconds)

        for state in tasks.values():
            state.stop_event.set()
        if tasks:
            done, pending = await asyncio.wait(
                [state.task for state in tasks.values()],
                timeout=max(0.0, self._drain_deadline - time.monotonic()),
            )
            for definition_id, state in tasks.items():
                if state.task in pending:
                    failed_tasks.add(definition_id)
                    task_errors[definition_id] = "continuous_collector_finalizer_drain_timeout"
                    logger.error(
                        "continuous_collector_task_stop_timeout | owner_id=%s "
                        "definition_id=%s adapter_id=%s",
                        self.owner_id, definition_id, state.adapter_id,
                    )
                    state.task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            for definition_id, state in tasks.items():
                if state.task not in done:
                    continue
                try:
                    state.task.result()
                    failed_tasks.discard(definition_id)
                except (asyncio.CancelledError, Exception) as exc:
                    failed_tasks.add(definition_id)
                    task_errors[definition_id] = f"{type(exc).__name__}: {exc}"
                    logger.error(
                        "continuous_collector_task_stop_failed | owner_id=%s "
                        "definition_id=%s adapter_id=%s error=%s",
                        self.owner_id, definition_id, state.adapter_id, exc,
                        exc_info=True,
                    )
        self._publish_snapshot(
            state="failed" if failed_tasks else "stopped", tasks={}, errors=task_errors
        )


MarketStructureTradeAdapter = CoinbaseMarketTradeCollectorAdapter
MarketStructureL2Adapter = CoinbaseLevel2CollectorAdapter


__all__ = [
    "CoinbaseLevel2CollectorAdapter",
    "CoinbaseMarketTradeCollectorAdapter",
    "CollectorAdapterRegistry",
    "ContinuousCollectorAdapter",
    "ContinuousCollectorSupervisor",
    "MarketStructureTradeAdapter",
    "MarketStructureL2Adapter",
]
