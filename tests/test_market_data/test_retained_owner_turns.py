"""A retained producer takes turns only on the existing maintenance owner."""
from dataclasses import replace
from datetime import UTC, datetime
from threading import Event, current_thread

import pytest

from core.execution_control import current_execution_control, execution_checkpoint
from core.market_storage_lifecycle import CanonicalFactRetentionPolicy, MarketStorageLifecyclePolicy
from portal.backend.service.market import market_storage_lifecycle as lifecycle
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.service.storage.repos.capacity import _worker_phase_payload
from portal.backend.service.storage_management import StorageConflict

POLICY = MarketStorageLifecyclePolicy(
    enabled=True, execution_enabled=True, interval_seconds=60,
    canonical_retention=CanonicalFactRetentionPolicy(
        execution_enabled=True, max_run_seconds=600, execution_statement_timeout_ms=60_000))
BUSY = lifecycle.MarketStorageLifecycleBusyError


def _run():
    return dict(status="completed", failure_count=0, plan={"summary": {}},
                canonical_retention=dict(status="bounded", failure_count=0,
                                         plan=dict(execution_available=True, execution_enabled=True,
                                                   cold_layout=True, pressure={"archive_write_blockers": []}),
                                         storage_policy={"policy_revision": 1, "policy_hash": "a"*64}))


def _owner(definitions=("A", "B"), *, policy=POLICY, **options):
    return lifecycle.MarketStorageLifecycleSupervisor(
        policy=policy, retained_definitions=definitions,
        service=lifecycle.MarketStorageLifecycleService(use_saved_history_policy=True), **options)


@pytest.mark.parametrize("scope", ["abc", ["abc"], (None,), ("",), (" A",), ("A"*65,), ("A", "A")])
def test_invalid_retained_scope_is_rejected(scope):
    with pytest.raises(ValueError, match="retained"):
        _owner(scope)


def test_retained_turns_require_the_existing_execution_and_saved_policy_gates():
    for policy in (replace(POLICY, enabled=False), replace(POLICY, execution_enabled=False),
                   replace(POLICY, canonical_retention=CanonicalFactRetentionPolicy())):
        with pytest.raises(ValueError, match="retained"):
            _owner(policy=policy)
    with pytest.raises(ValueError, match="retained"):
        lifecycle.MarketStorageLifecycleSupervisor(policy=POLICY, retained_definitions=("A",))


def test_scoped_run_once_refuses_external_ownership_even_before_thread_start(monkeypatch):
    worker = _owner()
    monkeypatch.setattr(worker.service, "run", lambda **kw: pytest.fail("concurrent external visit"))
    with pytest.raises(BUSY, match="owner_busy"):
        worker.run_once()
    assert worker.snapshot()["state"] == "starting"


def _walk(monkeypatch, worker, *, normal, advance):
    # Use the real recurring loop on a virtual wall clock. A due visit must
    # interrupt even a busy rotation. Do not mock selection or retry in it.
    at = [0.0]

    def elapse(seconds):
        assert seconds >= 0
        at[0] += seconds
        assert at[0] < 1500
        return worker._stop.is_set()

    def step(self, *, definition_id, storage_root, publish_source, _storage_policy_witness):
        assert _storage_policy_witness == _run()["canonical_retention"]["storage_policy"]
        assert publish_source is True and self.repository is worker.service.market_repository
        assert storage_root == worker.storage_root
        assert 0 < current_execution_control().remaining_seconds() <= 60
        return advance(definition_id, at[0], elapse)

    monkeypatch.setattr(lifecycle, "monotonic", lambda: at[0])
    monkeypatch.setattr(worker._stop, "wait", elapse)
    monkeypatch.setattr(worker, "_admit_retained_turn", lambda witness: None)
    monkeypatch.setattr(worker.service, "run", lambda **kw: normal(at[0], elapse))
    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", step)
    worker.start()
    worker._thread.join(timeout=4)
    assert not worker._thread.is_alive()


def test_busy_and_failed_sources_do_not_starve_ordinary_work_or_healthy_sources(monkeypatch):
    worker = _owner(("A", "B", "C", "D"))
    events = []

    def normal(now, elapse):
        events.append(("visit", now))
        if now:
            assert worker.snapshot()["state"] == "degraded"
        elapse(3)
        return _run()

    def advance(owner, now, elapse):
        events.append((owner, now))
        if owner == "A" and now == 3:
            raise StorageConflict("storage_journal_busy")
        if owner == "B":
            if now > 63:
                worker._stop.set()
                return None
            raise StorageConflict("history_policy_changed")
        if owner == "C":
            raise BUSY("canonical_archive_partition_busy: storage_day=2026-11-06")
        elapse(31)
        return {"versions": []}

    _walk(monkeypatch, worker, normal=normal, advance=advance)
    assert events == [("visit", 0), ("A", 3), ("B", 3), ("C", 3), ("D", 3),
                      ("A", 34), ("visit", 65), ("B", 68)]


def test_no_delivery_when_paused_and_idle_polls_leave_the_next_visit_due(monkeypatch):
    worker = _owner()
    visits, calls = [], []

    def normal(now, elapse):
        visits.append(now)
        if len(visits) == 1:
            return dict(_run(), canonical_retention={"status": "disabled"})
        if len(visits) == 3:
            worker._stop.set()
        return _run()

    def advance(owner, now, elapse):
        calls.append((owner, now))
        if owner == "A":
            raise StorageConflict("storage_journal_busy")

    _walk(monkeypatch, worker, normal=normal, advance=advance)
    assert visits == [0, 60, 120]
    assert calls == [(owner, sec) for sec in range(60, 120) for owner in ("A", "B")]


@pytest.mark.parametrize("phase", ["blocked", "busy", "disabled", "dry_run", "stop_requested", "degraded",
                                   "unknown", "canonical_fault", "raw_failure", "unconfigured", "missing_plan",
                                   "execution_disabled", "wrong_layout", "unavailable"])
def test_unsuccessful_maintenance_never_dispatches_from_stale_witness(monkeypatch, phase):
    worker = _owner()
    calls = []

    def normal(now, elapse):
        if now:
            worker._stop.set()
        result = _run()
        if phase == "raw_failure":
            result.update(status="degraded", failure_count=1, outcomes=[{"status": "failed"}])
        elif phase == "canonical_fault":
            result["canonical_retention"]["failure_count"] = 1
        elif phase == "unconfigured":
            result["canonical_retention"]["storage_policy"] = None
        elif phase == "missing_plan":
            result["canonical_retention"]["plan"] = None
        elif phase == "execution_disabled":
            result["canonical_retention"]["plan"]["execution_enabled"] = False
        elif phase == "unavailable":
            result["canonical_retention"]["plan"]["execution_available"] = False
        elif phase == "wrong_layout":
            result["canonical_retention"]["plan"]["cold_layout"] = False
        elif phase == "blocked":
            result["canonical_retention"]["status"] = phase
            result["canonical_retention"]["plan"]["pressure"]["archive_write_blockers"] = ["archive_mount_unavailable"]
        else:
            result["canonical_retention"]["status"] = phase
        return result

    _walk(monkeypatch, worker, normal=normal, advance=lambda *args: calls.append(args[0]))
    assert not calls


def test_raw_admission_busy_keeps_the_idle_turn(monkeypatch):
    worker = _owner()
    calls = []

    def normal(now, elapse):
        if now:
            worker._stop.set()
        result = _run()
        result.update(status="deferred", outcomes=[{
            "action": "raw_lifecycle_admission", "status": "deferred", "reason": "lifecycle_busy",
        }])
        return result

    def advance(owner, now, elapse):
        calls.append(owner)
        worker._stop.set()

    _walk(monkeypatch, worker, normal=normal, advance=advance)
    assert calls == ["A"]


@pytest.mark.parametrize("phase", ["bounded", "scan_complete", "no_eligible_work", "blocked"])
def test_independent_recovery_refusal_preserves_admitted_turn(monkeypatch, phase):
    worker = _owner(recovery_runner=lambda **kw: dict(state="blocked", reason="backup_reserve"))
    calls = []

    def normal(now, elapse):
        result = _run()
        result["canonical_retention"]["status"] = phase
        if now:
            worker._stop.set()
        return result

    def advance(owner, now, elapse):
        calls.append(owner)
        worker._stop.set()

    _walk(monkeypatch, worker, normal=normal, advance=advance)
    assert calls == ["A"]
    assert worker.snapshot()["last_run"]["status"] == "degraded"


def test_supervisor_orders_followups_before_delivery_and_interrupts_existing_owner(monkeypatch):
    started = Event()
    events = []

    def record(name):
        events.append((name, current_thread()))
        return {"state": "completed"}

    worker = _owner(history_runner=lambda **kw: record("history"),
                    recovery_runner=lambda **kw: record("recovery"))

    def normal(**kwargs):
        record("visit")
        return _run()

    def active(self, **kwargs):
        record(kwargs["definition_id"])
        started.set()
        assert worker._stop.wait(4)
        execution_checkpoint()
        pytest.fail("stop did not interrupt the retained turn")

    monkeypatch.setattr(worker.service, "run", normal)
    monkeypatch.setattr(worker, "_admit_retained_turn", lambda witness: None)
    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", active)
    worker.start()
    try:
        assert started.wait(3)
        now = datetime.now(UTC)
        snapshot = _worker_phase_payload([dict(heartbeat_at=now, state="idle",
                                               phase=worker.snapshot()["current_phase"])], now)
        assert snapshot["worker_phase"] == "retained_delivery"
        assert snapshot["worker_phase_age_seconds"] >= 0
        with pytest.raises(BUSY):
            worker.run_once()
    finally:
        worker.stop(timeout_seconds=3)
    assert events == [(k, worker._thread) for k in ("visit", "history", "recovery", "A")]
    assert worker.snapshot()["current_phase"] is None
    assert not worker.snapshot()["last_error"]


def test_no_retained_scope_preserves_ordinary_visit_and_sleep(monkeypatch):
    worker = _owner(())
    visits = []

    def normal(now, elapse):
        visits.append(now)
        elapse(600)
        if len(visits) > 1:
            worker._stop.set()
        return _run()

    _walk(monkeypatch, worker, normal=normal, advance=lambda *_: pytest.fail("unexpected delivery"))
    assert visits == [0, 660]


def test_nested_and_idle_turns_share_failures_rotation_and_live_phase(monkeypatch):
    worker = _owner(("A", "B", "C"))
    events, phases, visits = [], [], []
    run = worker.run_once

    def ordinary(**kwargs):
        result = _run()
        plan = result["canonical_retention"]["plan"]
        witness = result["canonical_retention"]["storage_policy"]
        kwargs["progress"]({"stage": "step_finished", "completed_steps": 1})
        phase = worker.snapshot()["current_phase"]
        # A blocked plan neither consumes a slot nor admits a turn.
        kwargs["_between_pages"](dict(plan, pressure={"archive_write_blockers": ["reserve"]}), witness)
        for _ in range(4):
            kwargs["_between_pages"](plan, witness)
            phases.append(worker.snapshot()["current_phase"] == phase)
        events.append("end")
        return result

    def visit():
        result = run()
        visits.append(result)
        return result

    def deliver(self, **kw):
        name = kw["definition_id"]
        events.append(name)
        assert current_thread() is worker._thread
        assert worker.snapshot()["current_phase"]["definition_id"] == name
        if name == "A":
            raise StorageConflict("history_policy_changed")
        if name == "B" and "end" not in events:
            raise StorageConflict("storage_journal_busy")
        if "end" in events:
            worker._stop.set()
        return {"versions": []}

    monkeypatch.setattr(worker.service, "run", ordinary)
    monkeypatch.setattr(worker, "run_once", visit)
    monkeypatch.setattr(worker, "_admit_retained_turn", lambda witness: None)
    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", deliver)
    worker.start()
    try:
        worker._thread.join(timeout=3)
        assert not worker._thread.is_alive()
    finally:
        worker.stop(timeout_seconds=2)
    assert events == ["A", "B", "C", "end", "B"] and phases == [True] * 4
    assert visits[0]["status"] == "degraded" and visits[0]["failure_count"] == 1
    assert visits[0]["canonical_retention"]["failure_count"] == 0
    assert worker.snapshot()["last_canonical_run"]["failure_count"] == 0
    assert worker.snapshot()["last_error"] == "StorageConflict: retained_delivery A"
