from __future__ import annotations

import asyncio
import time
import threading

import pytest

from market_data.structure import ProductContract

from portal.backend.service.market.collector_supervisor import (
    CoinbaseLevel2CollectorAdapter,
    CoinbaseMarketTradeCollectorAdapter,
    CollectorAdapterRegistry,
    ContinuousCollectorSupervisor,
)
from portal.backend.service.market.continuous_stream_collector import (
    CoinbaseLevel2BookProjectionAdapter,
    CoinbaseMarketTradeProjectionAdapter,
)


class _Repository:
    def __init__(self):
        self.safety_events = []

    def list_stream_definitions(self):
        runtime = {
            "runtime_policy": {},
            "fleet_id": "test-fleet",
            "product_definition_version_id": "test.product.v1",
            "safety_policy": {
                "schema_version": "market.collector_safety_policy.v1",
                "policy_id": "test.v1",
                "warning_free_bytes": 2,
                "critical_free_bytes": 1,
                "warning_spool_ratio": 0.7,
                "critical_spool_ratio": 0.9,
                "warning_projected_exhaustion_hours": 2,
                "critical_projected_exhaustion_hours": 1,
                "evaluation_interval_seconds": 5,
            },
        }
        return [
            {
                "id": "supported",
                "enabled": True,
                "desired_state": "running",
                "control_generation": 1,
                "provider": "TEST",
                "channels": ("trades",),
                "max_spool_bytes": 1024,
                "config": runtime,
            },
            {
                "id": "unsupported",
                "enabled": True,
                "desired_state": "running",
                "control_generation": 1,
                "provider": "UNKNOWN",
                "channels": ("future",),
                "max_spool_bytes": 1024,
                "config": runtime,
            },
        ]

    def active_safety_halts(self, **_kwargs):
        return []

    def get_product_contract(self, _definition_version_id):
        return ProductContract(
            provider_product_id="TEST-USD",
            provider_size_unit="base",
            base_currency="TEST",
            quote_currency="USD",
            product_definition_version_id="test.product.v1",
        )

    def stream_storage_growth(self, **_kwargs):
        return {"bytes_per_hour": 0.0, "window_seconds": 0.0}

    def record_safety_event(self, **kwargs):
        self.safety_events.append(kwargs)
        return kwargs



class _OperationsRepository:
    def __init__(self):
        self.actions = []

    def apply_lifecycle_action(self, **kwargs):
        self.actions.append(kwargs)
        return kwargs


class _Adapter:
    adapter_id = "test.trades.v1"

    def supports(self, definition):
        return definition["provider"] == "TEST"

    def registration_errors(self, _definition):
        return []

    async def run(
        self,
        *,
        definition_id,
        owner_id,
        stop_requested,
        bounded_validation,
    ):
        while not stop_requested():
            await asyncio.sleep(0.01)
        return {"definition_id": definition_id, "owner_id": owner_id}


def test_supervisor_quarantines_unsupported_definition_without_stopping_others() -> None:
    operations = _OperationsRepository()
    supervisor = ContinuousCollectorSupervisor(
        owner_id="test-worker",
        repository=_Repository(),
        operations_repository=operations,
        registry=CollectorAdapterRegistry((_Adapter(),)),
        poll_seconds=0.02,
    )
    supervisor.start()
    deadline = time.monotonic() + 2.0
    snapshot = supervisor.snapshot()
    while time.monotonic() < deadline:
        snapshot = supervisor.snapshot()
        if (
            "supported" in snapshot["tasks"]
            and "unsupported" in snapshot["errors"]
        ):
            break
        time.sleep(0.02)
    try:
        assert snapshot["state"] == "running"
        assert snapshot["tasks"]["supported"]["adapter_id"] == "test.trades.v1"
        assert snapshot["tasks"]["supported"]["control_generation"] == 1
        assert "collector_safety_not_qualified" in snapshot["errors"]["unsupported"]
    finally:
        supervisor.stop(timeout_seconds=2.0)
    assert supervisor.snapshot()["state"] == "stopped"
    assert operations.actions[0]["collector_id"] == "unsupported"
    assert operations.actions[0]["action"].value == "pause"


def test_registry_rejects_ambiguous_adapter_matches() -> None:
    registry = CollectorAdapterRegistry((_Adapter(),))

    class _SecondAdapter(_Adapter):
        adapter_id = "test.trades.v2"

    registry.register(_SecondAdapter())
    try:
        registry.resolve({"id": "ambiguous", "provider": "TEST"})
    except ValueError as exc:
        assert "matches=2" in str(exc)
    else:
        raise AssertionError("ambiguous collector adapter resolution was accepted")


def test_supervisor_adapters_supply_domain_projection_to_generic_runtime() -> None:
    class _Runtime:
        def __init__(self) -> None:
            self.calls = []

        async def run(self, **kwargs):
            self.calls.append(kwargs)
            return {"projection_id": kwargs["projection"].projection_id}

    runtime = _Runtime()
    trade = CoinbaseMarketTradeCollectorAdapter(runtime)
    level2 = CoinbaseLevel2CollectorAdapter(runtime)

    trade_result = asyncio.run(
        trade.run(
            definition_id="trade",
            owner_id="worker",
            stop_requested=lambda: True,
            bounded_validation=False,
        )
    )
    level2_result = asyncio.run(
        level2.run(
            definition_id="book",
            owner_id="worker",
            stop_requested=lambda: True,
            bounded_validation=False,
        )
    )

    assert isinstance(
        runtime.calls[0]["projection"], CoinbaseMarketTradeProjectionAdapter
    )
    assert isinstance(
        runtime.calls[1]["projection"], CoinbaseLevel2BookProjectionAdapter
    )
    assert trade_result["projection_id"] != level2_result["projection_id"]
    assert trade.supports(
        {
            "provider": "COINBASE",
            "venue": "COINBASE_DIRECT",
            "channels": ("market_trades", "heartbeats"),
        }
    )
    assert level2.supports(
        {
            "provider": "COINBASE",
            "venue": "COINBASE_DIRECT",
            "channels": ("level2", "heartbeats"),
        }
    )


@pytest.mark.parametrize("cancelled", [False, True])
def test_supervisor_stop_propagates_finalizer_failure(cancelled):
    entered = threading.Event()

    class FailingDrain(_Adapter):
        async def run(self, *, stop_requested, **kwargs):
            entered.set()
            while not stop_requested():
                await asyncio.sleep(0.01)
            if cancelled:
                raise asyncio.CancelledError("fixture interrupted finalizer")
            raise RuntimeError("fixture canonical acknowledgement failed")

    supervisor = ContinuousCollectorSupervisor(
        owner_id="failed-drain", repository=_Repository(),
        operations_repository=_OperationsRepository(),
        registry=CollectorAdapterRegistry((FailingDrain(),)), poll_seconds=0.25)
    supervisor.start()
    assert entered.wait(3)
    with pytest.raises(RuntimeError, match="supervisor_stop_failed"):
        supervisor.stop(timeout_seconds=3)
    snapshot = supervisor.snapshot()
    assert snapshot["state"] == "failed"
    assert "supported" in snapshot["errors"]
    assert not supervisor._thread.is_alive()
    # Repeated stop cannot turn a completed failed drain into success.
    with pytest.raises(RuntimeError, match="supervisor_stop_failed"):
        supervisor.stop(timeout_seconds=3)


def test_supervisor_stop_propagates_supervisor_thread_failure():
    entered = threading.Event()
    class FailedRepository(_Repository):
        def list_stream_definitions(self):
            entered.set()
            raise RuntimeError("fixture discovery failed")

    supervisor = ContinuousCollectorSupervisor(owner_id="failed-thread",
        repository=FailedRepository(), registry=CollectorAdapterRegistry((_Adapter(),)))
    supervisor.start()
    assert entered.wait(3)
    with pytest.raises(RuntimeError, match="supervisor_stop_failed"):
        supervisor.stop(timeout_seconds=3)
    assert supervisor.snapshot()["state"] == "failed"


def test_supervisor_stop_refuses_unrecovered_failure_during_restart_backoff():
    class FailedRun(_Adapter):
        async def run(self, **kwargs):
            raise RuntimeError("fixture retained unpublished WAL")

    supervisor = ContinuousCollectorSupervisor(owner_id="backoff-drain",
        repository=_Repository(), operations_repository=_OperationsRepository(),
        registry=CollectorAdapterRegistry((FailedRun(),)), poll_seconds=0.25)
    supervisor.start()
    deadline = time.monotonic()+3
    while "supported" not in supervisor.snapshot()["errors"] and time.monotonic()<deadline:
        time.sleep(0.01)
    with pytest.raises(RuntimeError, match="supervisor_stop_failed"):
        supervisor.stop(timeout_seconds=3)
    assert "retained unpublished WAL" in supervisor.snapshot()["errors"]["supported"]


def test_repeated_stop_cannot_extend_join_or_exceed_caller_budget(monkeypatch):
    from types import SimpleNamespace

    from portal.backend.service.market import collector_supervisor

    now = 1000.0
    waits = []
    supervisor = ContinuousCollectorSupervisor(owner_id="repeated-stop")
    monkeypatch.setattr(collector_supervisor, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(supervisor._thread, "join", lambda *, timeout: waits.append(timeout))
    monkeypatch.setattr(supervisor._thread, "is_alive", lambda: True)
    for now, budget in [(1000, 270), (1045, 3), (1220, 270), (1271, 270)]:
        with pytest.raises(RuntimeError, match="supervisor_stop_timeout"):
            supervisor.stop(timeout_seconds=budget)
    assert waits == [270, 3, 50, 0]


@pytest.mark.parametrize("elapsed, remaining", [(2.5, 267.5), (271.0, 0.0)])
def test_supervisor_finalizers_share_first_stop_deadline(monkeypatch, elapsed, remaining):
    from types import SimpleNamespace

    from portal.backend.service.market import collector_supervisor

    now = 1000.0
    seen = []
    original_wait = asyncio.wait

    async def observe(tasks, *, timeout):
        seen.append(timeout)
        return await original_wait(tasks, timeout=timeout)

    class Finishes(_Adapter):
        async def run(self, **kwargs):
            nonlocal now
            supervisor._request_stop(270)
            now += elapsed
            supervisor._request_stop(270)
            if not remaining:
                await asyncio.Event().wait()
            return {"status": "stopped"}

    monkeypatch.setattr(collector_supervisor, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(asyncio, "wait", observe)
    supervisor = ContinuousCollectorSupervisor(
        owner_id="shared-deadline", repository=_Repository(),
        operations_repository=_OperationsRepository(),
        registry=CollectorAdapterRegistry((Finishes(),)), poll_seconds=0.25,
    )
    asyncio.run(supervisor._run())
    assert seen == [remaining]
    if remaining:
        assert supervisor.snapshot()["state"] == "stopped"
    else:
        assert supervisor.snapshot()["state"] == "failed"
        assert "drain_timeout" in supervisor.snapshot()["errors"]["supported"]


def test_supervisor_cancelled_drain_timeout_is_not_a_clean_stop(monkeypatch):
    entered = threading.Event()
    original_wait = asyncio.wait
    async def bounded_wait(tasks, *, timeout):
        assert 0 < timeout <= 3.0
        return await original_wait(tasks, timeout=0.01)
    monkeypatch.setattr(asyncio, "wait", bounded_wait)

    class StalledDrain(_Adapter):
        async def run(self, **kwargs):
            entered.set()
            await asyncio.Event().wait()

    supervisor = ContinuousCollectorSupervisor(owner_id="timed-out-drain",
        repository=_Repository(), operations_repository=_OperationsRepository(),
        registry=CollectorAdapterRegistry((StalledDrain(),)), poll_seconds=0.25)
    supervisor.start()
    assert entered.wait(3)
    with pytest.raises(RuntimeError, match="supervisor_stop_failed"):
        supervisor.stop(timeout_seconds=3)
    assert "drain_timeout" in supervisor.snapshot()["errors"]["supported"]


def test_supervisor_successful_recovery_clears_prior_runtime_failure():
    recovered = threading.Event()
    class Recovers(_Adapter):
        attempts = 0
        async def run(self, *, stop_requested, **kwargs):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError("fixture recoverable prior failure")
            recovered.set()
            while not stop_requested():
                await asyncio.sleep(0.01)
            return {"status": "stopped"}
    supervisor = ContinuousCollectorSupervisor(owner_id="recovered-drain",
        repository=_Repository(), operations_repository=_OperationsRepository(),
        registry=CollectorAdapterRegistry((Recovers(),)), poll_seconds=0.25)
    supervisor.start()
    try:
        assert recovered.wait(5)
    finally:
        supervisor.stop(timeout_seconds=3)
    assert supervisor.snapshot()["state"] == "stopped"
    assert "supported" not in supervisor.snapshot()["errors"]


@pytest.mark.parametrize("mode", ["steady", "generation", "uncertain", "shutdown"])
def test_supervisor_samples_current_writer_then_latches_and_drains(
    tmp_path, monkeypatch, mode,
):
    from market_data.archive import SpoolBacklogTracker
    from portal.backend.service.market import collector_safety, collector_supervisor
    from portal.backend.service.market.continuous_stream_collector import _LIVE_SPOOL

    archive = tmp_path / "archive"
    working = tmp_path / "work"
    monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(working))
    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", archive)
    generation_changed = mode == "generation"
    scan_threads = []
    reconciles = []
    scan = collector_safety.spool_backlog_bytes

    def record_scan(*args, **kwargs):
        if scan_threads:
            assert writer.drained
        scan_threads.append(threading.get_ident())
        return scan(*args, **kwargs)

    monkeypatch.setattr(collector_safety, "spool_backlog_bytes", record_scan)
    tail = working / "spool/supported/segment.sealed"

    class _Writer(_Adapter):
        drained = False

        async def run(self, **kwargs):
            tail.parent.mkdir(parents=True)
            if generation_changed:
                # The prior generation saw no files. Its count must not qualify its successor.
                tracker = SpoolBacklogTracker.from_disk(
                    root=working / "spool", definition_id="supported",
                )
                definition["control_generation"] += 1
            tail.write_bytes(b"x" * 950)
            if not generation_changed:
                tracker = SpoolBacklogTracker.from_disk(
                    root=working / "spool", definition_id="supported",
                )
            if mode in {"uncertain", "shutdown"}:
                tracker._begin_mutation()
                tracker._abandon_mutation()
                reconcile = tracker.reconcile

                def recover():
                    reconciles.append(threading.get_ident())
                    if mode == "shutdown":
                        supervisor._request_stop(3)
                    return reconcile()

                monkeypatch.setattr(tracker, "reconcile", recover)
            token = _LIVE_SPOOL.set((asyncio.current_task(), tracker))
            try:
                result = await super().run(**kwargs)
                self.drained = True
                return result
            finally:
                _LIVE_SPOOL.reset(token)

    writer = _Writer()
    repository = _Repository()
    definition = repository.list_stream_definitions()[0]
    monkeypatch.setattr(repository, "list_stream_definitions", lambda: [definition])
    operations = _OperationsRepository()
    supervisor = ContinuousCollectorSupervisor(
        owner_id="test-worker", repository=repository, operations_repository=operations,
        registry=CollectorAdapterRegistry((writer,)), poll_seconds=0.02,
    )

    async def supervise():
        task = asyncio.create_task(supervisor._run())
        try:
            while not writer.drained or (generation_changed and not operations.actions):
                if task.done():
                    await task
                    break
                await asyncio.sleep(0.01)
        finally:
            supervisor._request_stop(3)
            await task

    asyncio.run(asyncio.wait_for(supervise(), timeout=3))
    assert len(scan_threads) == (2 if generation_changed else 1)
    assert threading.get_ident() not in scan_threads + reconciles
    assert len(reconciles) == int(mode in {"uncertain", "shutdown"})
    if mode == "shutdown":
        assert writer.drained and not repository.safety_events and not operations.actions
        return
    assert repository.safety_events[0]["event_type"] == "halted"
    assert repository.safety_events[0]["reason"] == "spool_utilization_critical"
    assert operations.actions[0]["action"].value == "pause"
    assert writer.drained and tail.read_bytes() == b"x" * 950


def test_missing_spool_defers_admission_without_persistent_pause(tmp_path, monkeypatch):
    from portal.backend.service.market import collector_supervisor

    working = tmp_path / "working"
    monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(working))
    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", tmp_path)
    # A file occupies the expected spool directory for the first poll only.
    working.mkdir()
    blocked = working / "spool"
    blocked.write_bytes(b"preserve")
    repository = _Repository()
    definition = repository.list_stream_definitions()[0]
    operations = _OperationsRepository()
    passes = []

    def definitions():
        passes.append(1)
        if len(passes) == 2:
            blocked.rename(working / "retained")
        return [definition]

    monkeypatch.setattr(repository, "list_stream_definitions", definitions)

    class _Start(_Adapter):
        async def run(self, **kwargs):
            self.started_on_pass = len(passes)
            supervisor._request_stop(3)
            return await super().run(**kwargs)

    writer = _Start()
    supervisor = ContinuousCollectorSupervisor(
        owner_id="worker", repository=repository, operations_repository=operations,
        registry=CollectorAdapterRegistry((writer,)), poll_seconds=0.02,
    )
    asyncio.run(asyncio.wait_for(supervisor._run(), timeout=3))
    assert writer.started_on_pass == 2
    assert not operations.actions and not repository.safety_events
    assert (working / "retained").read_bytes() == b"preserve"


def test_shutdown_during_off_loop_safety_read_prevents_actions_and_new_tasks(tmp_path, monkeypatch):
    from portal.backend.service.market import collector_safety, collector_supervisor

    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", tmp_path)
    repository = _Repository()
    operations = _OperationsRepository()
    started = []

    class _Start(_Adapter):
        async def run(self, **kwargs):
            started.append(kwargs["definition_id"])
            return await super().run(**kwargs)

    def stop_on_second(_root, *, definition_id):
        if definition_id == "unsupported":
            supervisor._request_stop(3)
            return 1024
        return 0

    supervisor = ContinuousCollectorSupervisor(
        owner_id="worker", repository=repository, operations_repository=operations,
        registry=CollectorAdapterRegistry((_Start(),)), poll_seconds=0.02,
    )
    monkeypatch.setattr(collector_safety, "spool_backlog_bytes", stop_on_second)
    asyncio.run(asyncio.wait_for(supervisor._run(), timeout=3))
    assert not operations.actions and not repository.safety_events and not started


def _one_poll(repository, operations, definition, owner="owner"):
    supervisor = ContinuousCollectorSupervisor(
        owner_id=owner, repository=repository, operations_repository=operations,
        registry=CollectorAdapterRegistry((_Adapter(),)), poll_seconds=0.25,
    )
    supervisor.poll_seconds = 0.01
    supplied = False

    def definitions():
        nonlocal supplied
        if supplied:
            supervisor._request_stop(3)
            return []
        supplied = True
        return [definition]

    repository.list_stream_definitions = definitions
    asyncio.run(asyncio.wait_for(supervisor._run(), timeout=3))


def test_changed_warning_keeps_the_first_sample_despite_restart(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from portal.backend.service.market import collector_supervisor
    from portal.backend.service.storage.repos import market_structure

    class Clock(datetime):
        minute = 1

        @classmethod
        def now(cls, tz=UTC):
            return datetime(2026, 12, 27, 1, cls.minute, tzinfo=tz)

    monkeypatch.setattr(collector_supervisor, "datetime", Clock)
    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", tmp_path)
    tail = tmp_path / "spool/supported/tail.open"
    tail.parent.mkdir(parents=True)
    ledger = {}

    # Exercise the real request identity checks without any external I/O.
    def execute(statement, params):
        key = params["request_id"]
        if "INSERT INTO market.collector_safety_events" in str(statement):
            inserted = None if key in ledger else ledger.setdefault(key, dict(params))
            return SimpleNamespace(mappings=lambda: SimpleNamespace(one_or_none=lambda: inserted))
        assert "market.collector_safety_events" in str(statement)
        return SimpleNamespace(mappings=lambda: SimpleNamespace(
            one=lambda: ledger[key], first=lambda: ledger.get(key),
        ))

    session = SimpleNamespace(execute=execute)
    monkeypatch.setattr(market_structure, "db", SimpleNamespace(session=lambda: nullcontext(session)))
    repo = _Repository()
    store = market_structure.PostgresMarketStructureRepository()
    repo.record_safety_event = store.record_safety_event
    repo.record_automatic_warning = store.record_automatic_warning
    definition = repo.list_stream_definitions()[0]
    operations = _OperationsRepository()
    for count, owner in ((750, "one"), (850, "one"), (875, "restarted")):
        tail.write_bytes(b"x" * count)
        _one_poll(repo, operations, definition, owner=owner)
    assert not operations.actions and len(ledger) == 1
    first = next(iter(ledger.values()))
    assert first["actor_id"] == "supervisor:one"
    assert '"spool_bytes":750' in first["evidence"].replace(" ", "")
    Clock.minute = 6
    _one_poll(repo, operations, definition, owner="restarted")
    assert len(ledger) == 2
    # A racing writer can fill the window between the read and the insert.
    Clock.minute = 1
    lookup = session.execute
    lost_race = []

    def raced(statement, params):
        if "SELECT scope_type" in str(statement) and not lost_race:
            lost_race.append(True)
            return SimpleNamespace(mappings=lambda: SimpleNamespace(first=lambda: None))
        return lookup(statement, params)

    session.execute = raced
    _one_poll(repo, operations, definition, owner="concurrent")
    assert lost_race and len(ledger) == 2
    with pytest.raises(ValueError, match="collector_safety_request_conflict"):
        store.record_automatic_warning(
            request_id=first["request_id"], definition_id="different", owner_id="restarted",
            reason=first["reason"], policy_hash=first["policy_hash"], evidence={},
        )
    with pytest.raises(ValueError, match="collector_safety_request_conflict"):
        store.record_safety_event(
            request_id=first["request_id"], scope_type="stream", scope_id="supported",
            event_type="warning", severity="warning", actor_id=first["actor_id"],
            reason=first["reason"], policy_hash=first["policy_hash"], evidence={"new": True},
        )


def test_acknowledged_halt_and_pause_are_fresh_requests(tmp_path, monkeypatch):
    from portal.backend.service.market import collector_supervisor

    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", tmp_path)
    tail = tmp_path / "spool/supported/tail.open"
    tail.parent.mkdir(parents=True)
    tail.write_bytes(b"x" * 950)
    repo = _Repository()
    definition = repo.list_stream_definitions()[0]
    ops = _OperationsRepository()
    _one_poll(repo, ops, definition)
    repo.active_safety_halts = lambda **_: [{"scope_type": "stream", "scope_id": "supported"}]
    _one_poll(repo, ops, definition)
    assert len(repo.safety_events) == len(ops.actions) == 1
    repo.active_safety_halts = lambda **_: []
    definition["control_generation"] += 2
    _one_poll(repo, ops, definition)
    # Acknowledgement after a halt but before pause can also leave the same generation.
    tail.write_bytes(b"x" * 970)
    _one_poll(repo, ops, definition)
    assert len({row["request_id"] for row in repo.safety_events}) == 3
    assert len({row["request_id"] for row in ops.actions}) == 3
    for event, operation in zip(repo.safety_events, ops.actions, strict=True):
        assert event["request_id"].split(":")[1] == operation["request_id"].split(":")[1]


def test_pending_recovery_keeps_archive_guards_without_a_competing_walk(tmp_path, monkeypatch):
    from portal.backend.service.market import collector_safety, collector_supervisor

    monkeypatch.setattr(collector_supervisor, "DEFAULT_STORAGE_ROOT", tmp_path)
    repo = _Repository()
    definition = repo.list_stream_definitions()[0]
    repo.list_stream_definitions = lambda: [definition]
    operations = _OperationsRepository()
    polls, scans, starts = [], [], []

    def measure(*_args, **_kwargs):
        scans.append(True)
        return 0

    def growth(**_kwargs):
        polls.append(True)
        return {"bytes_per_hour": 1e30 if len(polls) >= 3 else 0, "window_seconds": 60}

    class Recovering(_Adapter):
        async def run(self, **kwargs):
            starts.append(True)
            result = await super().run(**kwargs)
            supervisor._request_stop(3)
            return result

    repo.stream_storage_growth = growth
    monkeypatch.setattr(collector_safety, "spool_backlog_bytes", measure)
    supervisor = ContinuousCollectorSupervisor(
        owner_id="recovery", repository=repo, operations_repository=operations,
        registry=CollectorAdapterRegistry((Recovering(),)), poll_seconds=0.25,
    )
    asyncio.run(asyncio.wait_for(supervisor._run(), timeout=3))
    assert len(scans) == len(starts) == 1 and len(polls) == 3
    assert repo.safety_events[0]["reason"] == "projected_storage_exhaustion_critical"
    assert repo.safety_events[0]["evidence"]["spool_bytes"] is None
    assert operations.actions[0]["action"].value == "pause"
