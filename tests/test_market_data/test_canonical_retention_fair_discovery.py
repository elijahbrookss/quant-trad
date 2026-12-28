"""Fair queued retries and fresh discovery after bounded normal work."""
from dataclasses import replace
from datetime import date,timedelta
from types import SimpleNamespace
import json
import pytest
from sqlalchemy.exc import OperationalError
from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
from portal.backend.service.market import canonical_retention as module
from tests.test_market_data.test_canonical_retention_executor import _item,_plan


def _trace(tmp_path,monkeypatch,*,preseeded,finite,runs):
    days=[date(2026,9,20)+timedelta(days=n) for n in range(6)]
    clock=[30.0]; phase={day:0 for day in days}; done=set(); successes={day:0 for day in days}
    served=[];trace=[];signatures={};cycle=None
    def action(day):
        if day==days[0]:return "reclaim_partition"
        if day==days[1]:return "reclaim_partition" if finite and successes[day]>=3 else "verify_page"
        return ("stage_page","verify_page","reclaim_partition")[min(phase[day],2)]
    def plan(**kwargs):
        after=kwargs["after_storage_day"]
        return _plan([_item(action(day),day=day) for day in days
                      if day not in done and (after is None or day>after)])
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan))
    if preseeded:
        executor._retry_states={day:module._RetryState(day,0,0,10,1,"persisted observation represented as hint") for day in days}
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    def step(**kwargs):
        day=date.fromisoformat(kwargs["item"]["storage_day"])
        remaining=kwargs["remaining_seconds"]()
        if remaining<9:
            clock[0]+=remaining
            kwargs["check_budget"]()
            pytest.fail("budget must stop the unfinished operation")
        served.append(day.isoformat());clock[0]+=9
        if day==days[0]:
            failure=RuntimeError("persistent older statement timeout");failure.pgcode="57014"
            raise OperationalError("SELECT qualification",{},failure)
        current=kwargs["item"]["action"]
        successes[day]+=1
        if current=="reclaim_partition":done.add(day);return {"status":"partition_reclaimed"}
        phase[day]+=1
        return {"status":"page_verified" if current=="verify_page" else "page_acknowledged"}
    monkeypatch.setattr(executor,"_execute_step",step)
    policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=16,max_run_seconds=10)
    for n in range(runs):
        signature=(str(executor._cursor),tuple((day.isoformat(),round(state.next_eligible_at-clock[0],6),state.reason)
            for day,state in sorted(executor._retry_states.items())),tuple((day.isoformat(),action(day),day in done,successes[day] if finite else 0) for day in days))
        # Failure count/age metadata does not affect selection. In the perpetual
        # case the same decision state recurs, so this is not merely a64-run
        # patience threshold: the deterministic two-run cycle can repeat.
        if signature in signatures and cycle is None:cycle={"first_run":signatures[signature],"repeat_run":n,"period":n-signatures[signature]}
        signatures.setdefault(signature,n)
        begin=clock[0];before=len(served)
        result=executor.run(policy=policy,storage_root=tmp_path,execute=True)
        trace.append({"run":n,"start":begin,"end":clock[0],"services":served[before:],"stop_reason":result["stop_reason"],"cursor":str(executor._cursor),"retry_days":[day.isoformat() for day in sorted(executor._retry_states)]})
        clock[0]+=1 # Same60/600 inter-run/cooldown ratio as the worker.
    report={"preseeded":preseeded,"finite_older_work":finite,"runs":runs,"distinct_served":sorted(set(served)),"completed_days":sorted(day.isoformat() for day in done),"unserved_days":[day.isoformat() for day in days if day.isoformat() not in served],"decision_state_cycle":cycle,"trace":trace,"scope":"Native executor/planning/clock/cancellation; fake durable operations. No database or production mutation."}
    print("restart_qualification="+json.dumps(report),flush=True)
    return report


def test_six_existing_due_retries_receive_service(tmp_path,monkeypatch):
    result=_trace(tmp_path,monkeypatch,preseeded=True,finite=False,runs=12)
    assert len(result["distinct_served"])==6


def test_fresh_worker_recovers_after_finite_older_work(tmp_path,monkeypatch):
    result=_trace(tmp_path,monkeypatch,preseeded=False,finite=True,runs=64)
    assert len(result["distinct_served"])==6
    assert len(result["completed_days"])==5


def test_fresh_worker_services_later_days_while_older_work_remains_nonterminal(tmp_path,monkeypatch):
    result=_trace(tmp_path,monkeypatch,preseeded=False,finite=False,runs=64)
    assert not result["unserved_days"],("Fresh-worker discovery not fair under repeated bounded older work; "
        f"unserved={result['unserved_days']} repeated_decision_state={result['decision_state_cycle']}")


@pytest.mark.parametrize("committed",[False,True])
def test_automatic_budget_yield_keeps_resume_hint_without_failure_count(tmp_path,monkeypatch,committed):
    day=date(2026,9,21);clock=[30.0];calls=[0]
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_:_plan([_item(day=day)])))
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    def step(**kwargs):
        calls[0]+=1
        if committed and calls[0]==1:
            clock[0]+=9;return {"status":"page_acknowledged"}
        clock[0]+=kwargs["remaining_seconds"]();kwargs["check_budget"]()
    monkeypatch.setattr(executor,"_execute_step",step)
    result=executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=16,max_run_seconds=10),storage_root=tmp_path,execute=True)
    assert result["stop_reason"]=="time_budget" and result["failure_count"]==0
    assert result["next_after_storage_day"]==day.isoformat()
    state=executor._retry_states[day]
    assert state.attempt_count==0 and state.next_eligible_at==50
    assert state.reason==("partition_followthrough" if committed else "time_budget")
    assert result["resume_authority"]=="committed_partition_pages_and_verifications"


@pytest.mark.parametrize("mode",["manual","stop"])
def test_manual_cursor_and_stop_keep_original_resume_semantics(tmp_path,monkeypatch,mode):
    day=date(2026,9,21);clock=[30.0]
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_:_plan([_item(day=day)])))
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    def step(**kwargs):
        if mode=="stop":raise module.CanonicalRetentionStopRequested("requested")
        clock[0]+=10;kwargs["check_budget"]()
    monkeypatch.setattr(executor,"_execute_step",step)
    result=executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=16,max_run_seconds=10),storage_root=tmp_path,execute=True,after_storage_day=day-timedelta(days=1) if mode=="manual" else None)
    assert result["next_after_storage_day"]==(day-timedelta(days=1)).isoformat()
    assert result["stop_reason"]==("stop_requested" if mode=="stop" else "time_budget")
    assert not executor._retry_states and result["failure_count"]==0


def test_full_hint_queue_does_not_skip_unrepresented_budget_day(tmp_path,monkeypatch):
    day=date(2026,9,21);older=day-timedelta(days=1);clock=[30.0]
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_:_plan([_item(day=day)])))
    executor._cursor=older
    executor._retry_states[older]=module._RetryState(older,0,0,1000,3,"prior failure")
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    def step(**kwargs):
        clock[0]+=10;kwargs["check_budget"]()
    monkeypatch.setattr(executor,"_execute_step",step)
    result=executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=16,max_run_seconds=10,max_candidate_partitions=1),storage_root=tmp_path,execute=True)
    assert result["next_after_storage_day"]==older.isoformat()
    assert set(executor._retry_states)=={older}
    assert executor._retry_states[older].attempt_count==3
    assert executor._retry_states[older].next_eligible_at==1000


def test_real_failure_after_progress_keeps_failure_reason_age_and_count(tmp_path,monkeypatch):
    day=date(2026,9,21);clock=[30.0];calls=[0]
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_:_plan([_item(day=day)])))
    monkeypatch.setattr(module,"monotonic",lambda:clock[0])
    def step(**kwargs):
        calls[0]+=1
        if calls[0]==1:return {"status":"page_acknowledged"}
        original=RuntimeError("genuine statement timeout");original.pgcode="57014"
        raise OperationalError("SELECT qualification",{},original)
    monkeypatch.setattr(executor,"_execute_step",step)
    result=executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=2,max_run_seconds=10),storage_root=tmp_path,execute=True)
    state=executor._retry_states[day]
    assert result["failure_count"]==1
    assert state.reason=="OperationalError:57014" and state.attempt_count==1
    assert state.first_failure_at==30 and state.next_eligible_at==40


def test_stop_after_committed_progress_keeps_scan_before_day(tmp_path,monkeypatch):
    day=date(2026,9,21);calls=[0]
    executor=module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_:_plan([_item(day=day)])))
    def step(**kwargs):
        calls[0]+=1
        if calls[0]==1:return {"status":"page_acknowledged"}
        raise module.CanonicalRetentionStopRequested("requested after progress")
    monkeypatch.setattr(executor,"_execute_step",step)
    result=executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,max_steps_per_run=2),storage_root=tmp_path,execute=True)
    assert result["stop_reason"]=="stop_requested" and result["failure_count"]==0
    assert result["next_after_storage_day"]==(day-timedelta(days=1)).isoformat()
    assert not executor._retry_states


@pytest.mark.parametrize("max_steps", [1, 4])
def test_cold_history_and_registry_cleanup_both_progress_under_constant_backlog(tmp_path, monkeypatch, max_steps):
    day = date(2026, 9, 21)
    planned = _plan([_item("verify_page", day=day)]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))
    calls = []
    clock = [100.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    def prune(database, *, deadline, max_rows):
        calls.append("prune")
        return {"status": "cold_identity_pruned", "storage_day": "2026-09-20", "rows_removed": max_rows, "day_complete": True}

    def archive(**kwargs):
        calls.append("verify")
        return {"status": "page_verified"}

    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(executor, "_execute_step", archive)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=max_steps)
    for _ in range(2):
        executor.run(policy=policy, storage_root=tmp_path, execute=True)
        clock[0] += 1000
    assert calls == ["prune", "verify"] * max_steps


def test_cold_registry_cleanup_uses_spare_run_when_the_archive_scan_is_complete(tmp_path, monkeypatch):
    planned = _plan([]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))
    calls = []

    def prune(database, *, deadline, max_rows):
        calls.append("prune")
        return {"status": "cold_identity_pruned", "storage_day": "2026-09-20", "rows_removed": max_rows, "day_complete": True}

    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2)
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert calls == ["prune", "prune"]


def test_cleanup_one_timeout_yields_this_visit_and_reduces_next_target(tmp_path, monkeypatch):
    planned = _plan([_item("verify_page")]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))
    attempts = []

    def prune(database, *, deadline, max_rows):
        attempts.append(max_rows)
        if len(attempts) == 2:
            original = RuntimeError()
            original.pgcode = "57014"
            original.diag = SimpleNamespace(message_primary="canceling statement due to statement timeout")
            raise OperationalError("DELETE FROM market.fact_identities", {}, original)
        return {"storage_day": "2026-09-20", "status": "cold_identity_pruned",
                "rows_removed": max_rows, "day_complete": len(attempts) > 2}

    monkeypatch.setattr(module, "monotonic", lambda: 1.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: {"status": "page_verified"})
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=4)
    run = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert attempts == [1, 2]
    assert run["outcomes"][0]["rows_removed"] == run["outcomes"][0]["committed_batches"] == 1
    assert run["outcomes"][1]["status"] == "page_verified"
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert attempts[2] == 1


@pytest.mark.parametrize("case", [
    "empty", "positive", "second_timeout", "delete", "confirmation", "larger",
    "turn_short", "run_short", "stop", "external", "lost",
])
def test_cleanup_retries_only_the_unlocked_single_id_probe_once(tmp_path, monkeypatch, case):
    from portal.backend.service.storage.repos.cold_retirement import _FIRST_REMAINING_ID, _prune_candidates

    planned = _plan([_item("verify_page")]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))
    executor._prune_rows = 2 if case == "larger" else 1
    clock, attempts = [0.], []

    def fail(statement, params):
        original = RuntimeError()
        original.pgcode = "57014"
        original.diag = SimpleNamespace(message_primary="canceling statement due to " + (
            "user request" if case == "external" else "statement timeout"))
        raise OperationalError(str(statement), params, original, connection_invalidated=case == "lost")

    def prune(database, *, deadline, max_rows):
        attempts.append(max_rows)
        if len(attempts) == 1 or case == "second_timeout":
            clock[0] += 2.1 if case == "turn_short" else 1.1
            if case == "confirmation":
                fail(_FIRST_REMAINING_ID, {})
            if case == "delete":
                fail("DELETE FROM market.fact_identities", {})
            _prune_candidates(SimpleNamespace(execute=fail), date(2026, 9, 20), max_rows)
        return {"status": "cold_identity_pruned", "storage_day": "2026-09-20",
                "rows_removed": int(case == "positive"), "day_complete": case == "empty"}

    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: {"status": "page_verified"})
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=4,
                                          max_run_seconds=3 if case == "run_short" else 60)
    if case in {"external", "lost"}:
        with pytest.raises(OperationalError):
            executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert attempts == [1]
        return
    run = executor.run(policy=policy, storage_root=tmp_path, execute=True,
                       cancelled=lambda: case == "stop" and bool(attempts))
    if case in {"empty", "positive", "second_timeout"}:
        assert attempts == [1, 1]
    else:
        assert attempts == [2 if case == "larger" else 1]
    committed = [r for r in run["outcomes"] if r.get("status") == "cold_identity_pruned"]
    if case in {"empty", "positive"}:
        assert len(committed) == committed[0]["committed_batches"] == 1
        assert committed[0]["day_complete"] == (case == "empty")
        assert committed[0]["rows_removed"] == int(case == "positive")
    else:
        assert not committed
    if case == "stop":
        assert run["stop_reason"] == "stop_requested"
    else:
        assert any(r["status"] == "page_verified" for r in run["outcomes"])


@pytest.mark.parametrize("sqlstate,invalidated", [("57014", False), ("55P03", True), ("23503", False)])
def test_cleanup_never_masks_cancellation_lost_connection_or_constraint(tmp_path, monkeypatch, sqlstate, invalidated):
    planned = _plan([]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))

    def prune(*a, **kwargs):
        original = RuntimeError()
        original.pgcode = sqlstate
        original.diag = SimpleNamespace(message_primary="canceling statement due to user request")
        raise OperationalError("DELETE FROM market.fact_identities", {}, original, connection_invalidated=invalidated)

    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    with pytest.raises(OperationalError):
        executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True), storage_root=tmp_path, execute=True)


@pytest.mark.parametrize("seconds,commits,total", [(0., 19, 10_000), (0.5, 8, 8), (0.11, 32, 32)])
def test_cleanup_releases_fence_between_commits_and_yields(tmp_path, monkeypatch, seconds, commits, total):
    planned = _plan([_item("verify_page")]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=lambda **_: planned, database=object()))
    clock = [0.]

    def prune(database, *, deadline, max_rows):
        assert 1 <= max_rows <= 1024
        clock[0] += seconds
        return {"storage_day": "2026-09-20", "status": "cold_identity_pruned",
                "rows_removed": max_rows, "day_complete": False}

    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: {"status": "page_verified"})
    run = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
                       storage_root=tmp_path, execute=True)
    assert run["outcomes"][0]["committed_batches"] == commits
    assert run["outcomes"][0]["rows_removed"] == total
    assert run["outcomes"][1]["status"] == "page_verified"


@pytest.mark.parametrize("stop,reason", [
    (module.CanonicalRetentionBudgetExceeded, "time_budget"),
    (module.CanonicalRetentionStopRequested, "stop_requested"),
])
def test_cleanup_reports_commits_before_interruption(tmp_path, monkeypatch, stop, reason):
    plan = _plan([_item("verify_page")]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(
        repository=SimpleNamespace(plan=lambda **_: plan, database=object())
    )
    attempts = []

    def prune(database, *, deadline, max_rows):
        attempts.append(max_rows)
        if len(attempts) == 3:
            raise stop()
        return {"storage_day": "2026-09-20", "status": "cold_identity_pruned",
                "rows_removed": max_rows, "day_complete": False}

    monkeypatch.setattr(module, "monotonic", lambda: 1.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    run = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True),
                       storage_root=tmp_path, execute=True)
    assert attempts == [1, 2, 4]
    assert run["stop_reason"] == reason
    assert len(run["outcomes"]) == 1
    assert run["outcomes"][0]["committed_batches"] == 2
    assert run["outcomes"][0]["rows_removed"] == 3
    assert not run["outcomes"][0]["day_complete"]


@pytest.mark.parametrize("stop", ["step_budget", "time_budget"])
def test_oldest_page_verification_rejoins_after_due_retries_until_final_page(tmp_path, monkeypatch, stop):
    oldest, due, fresh = (date(2026, 11, day) for day in (9, 10, 11))
    pages = dict.fromkeys((oldest, due, fresh), 0)
    served, cleanup, clock = [], [], [100.]
    def plan(*, after_storage_day, **kwargs):
        actions = [
            {**_item("verify_page", day=day), "verified_page_count": count, "page_count": 4}
            for day, count in pages.items() if after_storage_day is None or day > after_storage_day
        ]
        return _plan(actions) | {"cold_layout": True, "oldest_header_day": oldest.isoformat()}

    def step(*, item, check_budget, **kwargs):
        if stop == "time_budget" and served and served[-1][0] == visit:
            clock[0] += 600
            check_budget()
            pytest.fail("attempt passed its deadline")
        day = date.fromisoformat(item["storage_day"])
        pages[day] += 1
        served.append((visit, day))
        clock[0] += 20
        return {"status": "page_verified"}

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    worker._retry_states[oldest] = module._RetryState(oldest, 0, 0, 50, 0, "partition_followthrough")
    worker._retry_states[due] = module._RetryState(due, 0, 0, 110, 1, "relation_busy")
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: cleanup.append(clock[0]))
    monkeypatch.setattr(worker, "_execute_step", step)
    # A second day becomes due during the oldest day's visit. It gets
    # service first. New discovery can wait behind the finite receipt set.
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)
    visit = 0
    worker.run(policy=replace(policy, max_steps_per_run=2 if stop == "time_budget" else 1),
               storage_root=tmp_path, execute=True)
    assert worker._retry_states[oldest].reason == "page_verified"
    assert worker._retry_states[oldest].next_eligible_at == clock[0]
    for visit in range(1, 5):
        clock[0] += 60
        worker.run(policy=policy, storage_root=tmp_path, execute=True)
        if visit == 1:
            assert worker._retry_states[due].next_eligible_at == clock[0] + 600
    assert [day for _, day in served] == [oldest, due, oldest, oldest, oldest]
    assert worker._retry_states[oldest].reason == "whole_day_ready"
    assert cleanup and not pages[fresh]


@pytest.mark.parametrize("mode", ["manual", "later", "busy", "timeout", "locked", "fault", "no_commit", "blocked"])
def test_oldest_verification_hint_requires_automatic_progress_and_fresh_admission(tmp_path, monkeypatch, mode):
    day, clock, calls = date(2026, 11, 9), [100.], []
    item = {**_item("verify_page", day=day), "verified_page_count": 0, "page_count": 3}
    def plan(**kwargs):
        oldest = day - timedelta(days=1) if mode == "later" else day
        return _plan([item.copy()]) | {"cold_layout": True, "oldest_header_day": oldest.isoformat()}

    def step(*, check_budget, **kwargs):
        calls.append(True)
        if mode == "no_commit":
            clock[0] += 600
            check_budget()
        if len(calls) == 1:
            item["verified_page_count"] += 1
            return {"status": "page_verified"}
        if mode == "busy":
            raise module.MarketStorageLifecycleBusyError("busy")
        if mode in {"timeout", "locked"}:
            cause = RuntimeError("refused")
            cause.pgcode = "57014" if mode == "timeout" else "55P03"
            raise OperationalError("SELECT fixture", {}, cause)
        if mode == "fault":
            raise RuntimeError("bad verification")
        pytest.fail("unexpected page attempt")

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    monkeypatch.setattr(worker, "_execute_step", step)
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600,
        max_steps_per_run=2 if mode in {"busy", "timeout", "locked", "fault"} else 1)
    worker.run(policy=policy, storage_root=tmp_path, execute=True,
               after_storage_day=day - timedelta(days=1) if mode == "manual" else None)
    if mode == "manual":
        assert not worker._retry_states
        return
    if mode == "blocked":
        item.update(eligible=False, blockers=["changed"])
        clock[0] += 60
        worker.run(policy=policy, storage_root=tmp_path, execute=True)
        assert worker._retry_states[day].reason == "fresh_plan_not_eligible"
    state = worker._retry_states[day]
    assert state.next_eligible_at == clock[0] + 600
    assert state.attempt_count == int(mode in {"busy", "timeout", "locked", "fault"})


@pytest.mark.parametrize("refusal", ["57014", "55P03", "lifecycle_busy", "fault", "blocked"])
def test_cleanup_cannot_reopen_a_cooled_retry_in_the_same_visit(tmp_path, monkeypatch, refusal):
    day, attempts, scans = date(2026, 11, 9), [], []

    def plan(*, after_storage_day, **kwargs):
        scans.append(after_storage_day)
        eligible = refusal != "blocked" or len(scans) > 1
        item = _item("verify_page", day=day, eligible=eligible)
        actions = [] if after_storage_day == day else [item]
        return _plan(actions) | {"cold_layout": True, "oldest_header_day": day.isoformat()}

    def step(**kwargs):
        attempts.append(True)
        if refusal == "lifecycle_busy":
            raise module.MarketStorageLifecycleBusyError("busy")
        if refusal in {"57014", "55P03"}:
            cause = RuntimeError("refused")
            cause.pgcode = refusal
            raise OperationalError("SELECT fixture", {}, cause)
        raise RuntimeError("verification failed")

    def prune(*args, max_rows, **kwargs):
        return {"status": "cold_identity_pruned", "storage_day": "2026-11-06",
                "rows_removed": max_rows, "day_complete": False}

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    worker._retry_states[day] = module._RetryState(day, 0, 0, 90, 0, "partition_followthrough")
    worker._prefer_cold_prune = False
    monkeypatch.setattr(module, "monotonic", lambda: 100.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(worker, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=4, max_run_seconds=600)
    result = worker.run(policy=policy, storage_root=tmp_path, execute=True)
    assert None in scans and any(row["status"] == "cold_identity_pruned" for row in result["outcomes"])
    assert len(attempts) == int(refusal != "blocked")
    assert worker._retry_states[day].next_eligible_at == 700.


@pytest.mark.parametrize("stage, ready", [("verify_page", "verify_partition"), ("reclaim_partition", "reclaim_partition")])
def test_last_page_reserves_next_visit_for_current_whole_day(tmp_path, monkeypatch, stage, ready):
    clock = [1.]
    actions, cleanup = [], []
    day = date(2026, 11, 7)

    def plan(**kwargs):
        action = stage if not actions else ready
        item = {**_item(action, day=day), "page_count": 100, "verified_page_count": 99}
        return _plan([item]) | {"cold_layout": True}

    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    executor._prefer_cold_prune = False

    def step(**kwargs):
        actions.append((kwargs["item"]["action"], kwargs["remaining_seconds"]()))
        if len(actions) == 1:
            clock[0] += 580
            if stage == "verify_page":
                return {"status": "page_verified"}
            return {"status": "cold_page_admitted", "last_hidden_page": True}
        clock[0] += min(599, kwargs["remaining_seconds"]())
        kwargs["check_budget"]()
        return {"status": "partition_verified" if ready == "verify_partition" else "partition_reclaimed"}

    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: cleanup.append(clock[0]))
    monkeypatch.setattr(executor, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=16)
    result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert len(result["outcomes"]) == 1
    assert result["retry_schedule"][0]["reason"] == "whole_day_ready"
    assert result["retry_schedule"][0]["next_eligible_in_seconds"] == 0
    clock[0] += 60
    one_step = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)
    executor.run(policy=one_step, storage_root=tmp_path, execute=True)
    assert actions == [(stage, 600), (ready, 600)]
    assert not cleanup


def test_reserved_whole_day_visit_honors_a_new_blocker_and_releases_cleanup(tmp_path, monkeypatch):
    day = date(2026, 9, 21)
    clock, cleanup = [600.0], []
    plan = _plan([_item("verify_partition", day=day, eligible=False)]) | {"cold_layout": True}
    executor = module.CanonicalFactRetentionExecutor(
        repository=SimpleNamespace(database=None, plan=lambda **_: plan))
    executor._retry_states[day] = module._RetryState(day, 0, 0, 600, 0, "whole_day_ready")
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: cleanup.append(clock[0]))
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: pytest.fail("fresh blocker ignored"))
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=16, max_run_seconds=600),
        storage_root=tmp_path, execute=True,
    )
    assert result["outcomes"] == [] and cleanup == [600]
    assert result["retry_schedule"][0]["reason"] == "fresh_plan_not_eligible"
    assert result["retry_schedule"][0]["next_eligible_in_seconds"] == 600


@pytest.mark.parametrize("stop", ["time_budget", "step_budget"])
@pytest.mark.parametrize("queue", ["fresh", "alternating", "overdue"])
def test_cold_publication_earns_one_followthrough_then_yields(tmp_path, monkeypatch, stop, queue):
    days = (date(2026, 11, 9), date(2026, 11, 10))
    clock, served, cleanup = [0.0], [], []
    rows = dict.fromkeys(days, 0)

    def plan(*, after_storage_day, **kwargs):
        return _plan([
            {**_item("stage_page", day=day), "archived_rows": rows[day], "expected_rows": 4_000_000}
            for day in days if after_storage_day is None or day > after_storage_day
        ]) | {"cold_layout": True}

    def stage(*, item, remaining_seconds, check_budget, **kwargs):
        day = date.fromisoformat(item["storage_day"])
        clock[0] += min(90, remaining_seconds())
        check_budget()
        served.append(day)
        rows[day] += 2_000
        return {"status": "page_acknowledged", "row_count": 2_000}

    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(executor, "_execute_step", stage)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: cleanup.append(clock[0]))
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_run_seconds=600, max_steps_per_run=16 if stop == "time_budget" else 6,
    )
    if queue != "fresh":
        # A previous 600s run and 60s pause leave its day cooling for
        # 540s. Also cover a late tick when both hints are overdue.
        executor._retry_states = {
            days[0]: module._RetryState(days[0], -720, -720, -120, 0, "time_budget"),
            days[1]: module._RetryState(days[1], -660, -660, -60 if queue == "overdue" else 540,
                                        0, "partition_followthrough"),
        }
    visits = []
    for _ in range(12):
        before, prunes = len(served), len(cleanup)
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert result["stop_reason"] == stop and not result["failure_count"]
        assert len(cleanup) > prunes
        assert len(served) == before + 6 and len(set(served[before:])) == 1
        visits.append(served[-1])
        state = executor._retry_states[served[-1]]
        assert state.attempt_count == 0
        if visits.count(served[-1]) % 2 == 0:
            assert state.next_eligible_at == clock[0] + 600
        else:
            assert state.reason == "page_acknowledged" and state.next_eligible_at <= clock[0]
        clock[0] += 60
    pairs = [days[0], days[0], days[1], days[1]]
    assert visits == (list(days) * 2 if queue == "overdue" else pairs) + pairs * 2


@pytest.mark.parametrize("failure", ["busy", "failure", "blocked", "last_page", "manual"])
def test_publication_hint_never_overrides_another_outcome(tmp_path, monkeypatch, failure):
    day = date(2026, 11, 9)
    clock = [0.0]
    events = []
    item = {**_item(day=day), "archived_rows": 0, "expected_rows": 2_000 if failure == "last_page" else 6_000}

    def plan(**kwargs):
        return _plan([item.copy()]) | {"cold_layout": True}

    def stage(**kwargs):
        events.append(True)
        if len(events) == 1:
            item["archived_rows"] += 2_000
            return {"status": "page_acknowledged", "row_count": 2_000}
        if failure == "busy":
            raise module.MarketStorageLifecycleBusyError("busy")
        if failure == "failure":
            raise RuntimeError("invalid binding")
        pytest.fail("unexpected publication")

    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(executor, "_execute_step", stage)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_run_seconds=600, max_steps_per_run=2 if failure in {"busy", "failure"} else 1,
    )
    result = executor.run(policy=policy, storage_root=tmp_path, execute=True,
                          after_storage_day=day - timedelta(days=1) if failure == "manual" else None)
    if failure == "manual":
        assert result["retry_schedule"] == []
        return
    if failure == "blocked":
        assert result["retry_schedule"][0]["reason"] == "page_acknowledged"
        item.update(eligible=False, blockers=["archive_mount_unavailable"])
        clock[0] += 60
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert not result["outcomes"]
    retry = result["retry_schedule"][0]
    assert retry["reason"] == {"busy": "lifecycle_busy", "failure": "RuntimeError:none",
                                "blocked": "fresh_plan_not_eligible", "last_page": "partition_followthrough"}[failure]
    assert retry["attempt_count"] == int(failure in {"busy", "failure"})
    assert retry["next_eligible_in_seconds"] == 600


@pytest.mark.parametrize("other_reason", [
    "lifecycle_busy", "RuntimeError:57014", "whole_day_ready", "cold_page_admitted", "book_segments_published",
])
def test_due_retries_stay_ahead_of_publication_locality(tmp_path, monkeypatch, other_reason):
    clock, served, cleanup = [0.0], [], []
    publishing = date(2026, 11, 10)
    earlier = publishing - timedelta(days=1)

    def plan(*, after_storage_day, **kwargs):
        resume_book = other_reason == "book_segments_published" and earlier.isoformat() not in served
        return _plan([
            {**_item(action, day=day), "archived_rows": 1, "expected_rows": 1000}
            for day, action in ((earlier, "verify_partition" if resume_book else "reclaim_partition"),
                                (publishing, "stage_page"))
            if after_storage_day is None or day > after_storage_day
        ]) | {"cold_layout": True}

    def step(*, item, **kwargs):
        served.append(item["storage_day"])
        clock[0] += 100
        if item["action"] == "verify_partition":
            return {"status": "partition_verified"}
        return ({"status": "page_acknowledged", "row_count": 1} if item["action"] == "stage_page"
                else {"status": "partition_reclaimed"})

    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(executor, "_execute_step", step)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: cleanup.append(clock[0]))
    executor._retry_states[earlier] = module._RetryState(earlier, -800, -75, 525, 2, other_reason)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=6)
    first = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    retry = first["retry_schedule"][0]
    assert retry["reason"] == other_reason and retry["attempt_count"] == 2 and retry["age_seconds"] == 1400
    assert served == [publishing.isoformat()] * 6
    clock[0] += 60
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert served[6] == earlier.isoformat()
    assert (660 not in cleanup) == (other_reason == "whole_day_ready")


@pytest.mark.parametrize("waiting", ["partition_followthrough", "time_budget", "relation_busy", "lifecycle_busy"])
def test_cold_scan_spends_idle_capacity_only_on_committed_progress(tmp_path, monkeypatch, waiting):
    day = date(2026, 9, 21)
    scans = []

    def plan(**kwargs):
        after = kwargs["after_storage_day"]
        scans.append(after)
        # Finish a page without earning the extra turn for an unfinished publication.
        item = {**_item("stage_page", day), "expected_rows": 1, "archived_rows": 0}
        items = [item] if after is None or after < day else []
        return _plan(items) | {"cold_layout": True}

    monkeypatch.setattr(module, "monotonic", lambda: 30.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **kw: None)
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: {"status": "page_acknowledged", "row_count": 1})
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1, max_run_seconds=600)
    first = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert first["stop_reason"] == "step_budget"
    state = executor._retry_states[day]
    assert state.reason == "partition_followthrough" and state.next_eligible_at == 630.
    state.reason = waiting
    second = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    if waiting == "partition_followthrough":
        assert [row["status"] for row in second["outcomes"]] == ["page_acknowledged"]
        assert scans == [None, day, day - timedelta(days=1)]
    else:
        assert not second["outcomes"] and scans == [None, day]


def test_cold_scan_checks_fresh_work_before_borrowing_a_progress_hint(tmp_path, monkeypatch):
    older, newer = date(2026, 9, 21), date(2026, 9, 22)

    def plan(**kwargs):
        assert kwargs["after_storage_day"] == older
        return _plan([_item("verify_page", newer)]) | {"cold_layout": True}

    monkeypatch.setattr(module, "monotonic", lambda: 30.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **kw: None)
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    executor._retry_states[older] = module._RetryState(older, 0, 0, 600, 0, "partition_followthrough")
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: {"status": "page_verified"})
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1, max_run_seconds=600)
    result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert [row["storage_day"] for row in result["outcomes"]] == [newer.isoformat()]
    assert executor._retry_states[older].next_eligible_at == 600


def test_cold_idle_replan_respects_new_blocker_and_keeps_attempt_count(tmp_path, monkeypatch):
    day = date(2026, 9, 21)

    def plan(**kwargs):
        items = [] if kwargs["after_storage_day"] == day else [_item("stage_page", day, eligible=False)]
        return _plan(items) | {"cold_layout": True}

    monkeypatch.setattr(module, "monotonic", lambda: 30.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **kw: None)
    executor = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    executor._retry_states[day] = module._RetryState(day, 0, 0, 600, 2, "partition_followthrough")
    monkeypatch.setattr(executor, "_execute_step", lambda **kw: pytest.fail("blocked on fresh plan"))
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1, max_run_seconds=600)
    result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert result["planning_pages"] == 2 and not result["outcomes"]
    state = executor._retry_states[day]
    assert state.reason == "fresh_plan_not_eligible" and state.next_eligible_at == 630
    assert state.attempt_count == 2


def _lock_error(statement, code="55P03"):
    original = RuntimeError("database refused statement")
    original.pgcode = code
    return OperationalError(statement, {}, original)


_PARENT_LOCK = "LOCK TABLE ONLY market.fact_versions IN ACCESS EXCLUSIVE MODE NOWAIT"


@pytest.mark.parametrize("first", ["relation", "lifecycle"])
@pytest.mark.parametrize("next_visit", ["reclaimed", "busy", "blocked"])
def test_first_handoff_refusal_gets_one_fresh_automatic_visit(tmp_path, monkeypatch, first, next_visit):
    day = date(2026, 9, 21)
    clock, attempts = [30.], []

    def plan(**kwargs):
        after = kwargs["after_storage_day"]
        eligible = not attempts or next_visit != "blocked"
        actions = [] if after == day else [_item("reclaim_partition", day, eligible=eligible)]
        return _plan(actions) | {"cold_layout": True}

    def execute(**kwargs):
        assert kwargs["automatic_cold"] is True
        attempts.append(clock[0])
        if len(attempts) == 1 and first == "lifecycle":
            raise module.ReclamationHandoffBusy("exclusive lifecycle fence unavailable")
        if len(attempts) == 1 or next_visit == "busy":
            raise _lock_error(_PARENT_LOCK)
        return {"status": "partition_reclaimed"}

    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    monkeypatch.setattr(worker, "_execute_step", execute)
    worker._retry_states[day] = module._RetryState(day, 0, 0, 0, 0, "whole_day_ready")
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=4)
    run = dict(policy=policy, storage_root=tmp_path, execute=True)
    visit = worker.run(**run)
    assert attempts == [30.]  # Never repeat whole-day preparation in this visit.
    assert visit["outcomes"][0]["status"] == "deferred"
    assert visit["retry_schedule"][0]["next_eligible_in_seconds"] == 0
    assert visit["retry_schedule"][0]["attempt_count"] == 1
    clock[0] += 60
    visit = worker.run(**run)
    assert attempts == ([30.] if next_visit == "blocked" else [30., 90.])
    if next_visit == "reclaimed":
        assert not visit["retry_schedule"]
    else:
        state = visit["retry_schedule"][0]
        assert state["next_eligible_in_seconds"] == 600
        assert state["attempt_count"] == (1 if next_visit == "blocked" else 2)
        assert state["reason"] == ("fresh_plan_not_eligible" if next_visit == "blocked" else "relation_busy")


@pytest.mark.parametrize("younger", ["whole_day_ready", "book_segments_published"])
def test_younger_progress_cannot_displace_due_handoff(tmp_path, monkeypatch, younger):
    oldest, later, newest = (date(2026, 11, d) for d in (22, 23, 24))
    clock, served = [100.], []
    actions = {
        oldest: _item("reclaim_partition", oldest),
        later: dict(_item("verify_page", later), page_count=1, verified_page_count=0),
        newest: dict(_item("verify_page", newest), page_count=1, verified_page_count=0),
    }
    if younger == "book_segments_published":
        actions[later] = dict(_item("verify_partition", later), book_segments=65, book_verified=0)

    def plan(*, after_storage_day, **kwargs):
        pending = [row for day, row in actions.items() if after_storage_day is None or day > after_storage_day]
        return _plan(pending) | {"cold_layout": True, "oldest_header_day": oldest.isoformat()}

    def step(*, item, remaining_seconds, **kwargs):
        day = date.fromisoformat(item["storage_day"])
        served.append((day, remaining_seconds()))
        clock[0] += 1
        if day == oldest:
            raise module.ReclamationHandoffBusy("exclusive lifecycle fence unavailable")
        if item["action"] == "verify_page":
            actions[day] = _item("verify_partition", day)
            return {"status": "page_verified"}
        if item.get("book_verified") == 0:
            actions[day] = dict(item, book_verified=64)
            return {"status": "book_segments_published", "segments": 64}
        actions[day] = dict(_item("reclaim_partition", day, eligible=False),
                            blockers=[module.COLD_RETIREMENT_ORDER_BLOCKER])
        return {"status": "partition_verified"}

    def prune(*args, **kwargs):
        clock[0] += 1

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(worker, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2, max_run_seconds=600)

    def visit():
        worker.run(policy=policy, storage_root=tmp_path, execute=True)
        clock[0] += 60

    visit()  # The handoff refused, then the younger day made real progress.
    refusal, progress = worker._retry_states[oldest], worker._retry_states[later]
    assert refusal.reason == "lifecycle_busy" and refusal.attempt_count == 1
    assert refusal.next_eligible_at < progress.next_eligible_at < clock[0]
    assert progress.reason == younger

    visit()  # The second refusal cools. Keep the other queued visit intact.
    assert [day for day, _ in served] == [oldest, later, oldest, newest]
    assert refusal.attempt_count == 2 and refusal.next_eligible_at == refusal.last_failure_at + 600
    assert worker._retry_states[later].reason == younger
    assert worker._retry_states[newest].reason == "whole_day_ready"

    visit()  # Only a selected whole-day visit skips cleanup.
    assert served[4:] == [(later, 600 if younger == "whole_day_ready" else 599)]
    assert refusal.attempt_count == 2


@pytest.mark.parametrize("action, cold, explicit, error, failures", [
    ("stage_page", True, False, _lock_error(_PARENT_LOCK), 0),
    ("reclaim_partition", False, False, _lock_error(_PARENT_LOCK), 0),
    ("reclaim_partition", True, True, _lock_error(_PARENT_LOCK), 0),
    ("reclaim_partition", True, False, _lock_error("SELECT 1 FOR UPDATE NOWAIT"), 0),
    ("reclaim_partition", True, False, _lock_error("LOCK TABLE market.fact_versions"), 0),
    ("reclaim_partition", True, False, _lock_error("LOCK TABLE public.portal_storage_targets IN SHARE MODE NOWAIT"), 0),
    ("reclaim_partition", True, False, _lock_error("LOCK TABLE ONLY market.cold_fact_pages IN ACCESS SHARE MODE NOWAIT"), 0),
    ("reclaim_partition", True, False, _lock_error(_PARENT_LOCK, "57014"), 1),
    ("reclaim_partition", True, False, module.MarketStorageLifecycleBusyError("shared lock"), 0),
    ("reclaim_partition", True, False, module.ColdStagePressure("storage pressure"), 0),
    ("reclaim_partition", True, False, RuntimeError("evidence changed"), 1),
])
def test_other_refusals_keep_full_cooldown(tmp_path, monkeypatch, action, cold, explicit, error, failures):
    day = date(2026, 9, 21)
    plan = _plan([_item(action, day)]) | {"cold_layout": cold}
    worker = module.CanonicalFactRetentionExecutor(
        repository=SimpleNamespace(plan=lambda **kw: plan, database=object()))

    def refuse(**kwargs):
        assert kwargs["automatic_cold"] == (cold and not explicit)
        raise error

    monkeypatch.setattr(module, "monotonic", lambda: 30.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_execute_step", refuse)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)
    visit = worker.run(policy=policy, storage_root=tmp_path, execute=True,
                       after_storage_day=day - timedelta(days=1) if explicit else None)
    assert visit["failure_count"] == failures
    assert visit["retry_schedule"][0]["next_eligible_in_seconds"] == 600


@pytest.mark.parametrize("ready", [False, True])
def test_handoff_retry_joins_behind_an_older_due_failure(tmp_path, monkeypatch, ready):
    day, later = date(2026, 9, 21), date(2026, 9, 22)
    plans = []

    def plan(**kwargs):
        plans.append(kwargs["after_storage_day"])
        return _plan([_item("verify_page", later)]) | {"cold_layout": True}

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    monkeypatch.setattr(module, "monotonic", lambda: 45.)
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_execute_step", lambda **kw: {"status": "page_verified"})
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)
    worker._retry_states[later] = module._RetryState(later, 0, 0, 20, 1, "relation_busy")
    worker._schedule_retry(day=day, reason="relation_busy", policy=policy, now=30., handoff_busy=True)
    if ready:
        youngest = later + timedelta(days=1)
        worker._retry_states[youngest] = module._RetryState(youngest, 0, 0, 35, 0, "whole_day_ready")
    worker.run(policy=policy, storage_root=tmp_path, execute=True)
    assert plans == [later - timedelta(days=1)]
    assert worker._retry_states[day].next_eligible_at == 30.


@pytest.mark.parametrize("mixed", [False, True])
def test_reclaim_rechecks_only_a_sole_order_hint_on_a_fresh_visit(tmp_path, monkeypatch, mixed):
    oldest, gap, waiting, later = (date(2026, 11, day) for day in (25, 27, 28, 30))
    remaining = [oldest, gap, waiting, later]
    clock, attempted, cleaned = [100.], [], []
    order = module.COLD_RETIREMENT_ORDER_BLOCKER

    def plan(*, after_storage_day, **kwargs):
        actions = []
        for day in remaining:
            if after_storage_day is not None and day <= after_storage_day:
                continue
            blockers = [order] if day != remaining[0] else []
            if mixed and day == waiting:
                blockers.append("archive_mount_read_only")
            actions.append(dict(_item("reclaim_partition", day, eligible=not blockers), blockers=blockers))
        return _plan(actions) | {"cold_layout": True, "oldest_header_day": remaining[0].isoformat()}

    def step(*, item, **kwargs):
        day = date.fromisoformat(item["storage_day"])
        assert day == remaining.pop(0)
        attempted.append(day)
        return {"status": "partition_reclaimed"}

    def prune(*args, **kwargs):
        if attempted and not cleaned:
            cleaned.append(oldest)
            return {"status": "cold_identity_pruned", "storage_day": oldest.isoformat(),
                    "rows_removed": 1, "day_complete": True}

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    worker._retry_states[oldest] = module._RetryState(oldest, 0, 0, 400, 2, "relation_busy")
    worker._retry_states[waiting] = module._RetryState(waiting, 0, 0, 90, 0, "whole_day_ready")
    worker._retry_states[later] = module._RetryState(later, 0, 0, 680, 0, order)
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(worker, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)

    def visit(steps=1):
        return worker.run(policy=replace(policy, max_steps_per_run=steps), storage_root=tmp_path, execute=True)

    assert visit()["planning_pages"] == 2  # Even a mixed blocker rewinds to the cooling oldest.
    hint = worker._retry_states[waiting]
    assert not attempted and hint.next_eligible_at == 700 and hint.attempt_count == 0
    clock[0] = 400.
    visit(steps=2)  # The cleanup step cannot reopen a later hint in this visit.
    assert attempted == cleaned == [oldest]
    assert worker._retry_states[later].next_eligible_at == 680
    if mixed:
        assert hint.reason == "fresh_plan_not_eligible" and hint.next_eligible_at == 700
        return
    # The unrepresented intermediate day still blocks this hint. Rewind,
    # reclaim it, and recheck the same waiting day on the next visit.
    clock[0] += 60
    assert visit()["planning_pages"] == 2
    assert attempted == [oldest, gap] and hint.reason == order
    assert hint.attempt_count == 0 and hint.first_failure_at == 0
    clock[0] += 60
    visit()
    assert attempted == [oldest, gap, waiting] and waiting not in worker._retry_states


@pytest.mark.parametrize("mode", ["manual", "hot", "already", "failed", "counted", "other", "due", "fair"])
def test_reclaim_order_hint_preserves_cooldowns_and_due_priority(tmp_path, monkeypatch, mode):
    day, waiting, other = (date(2026, 11, n) for n in (25, 26, 27))
    clock, served = [100.], []
    order = module.COLD_RETIREMENT_ORDER_BLOCKER

    def plan(*, after_storage_day, **kwargs):
        actions = [_item("verify_partition" if d == other else "reclaim_partition", d)
                   for d in (day, waiting, other) if after_storage_day is None or after_storage_day < d]
        return _plan(actions) | {"cold_layout": mode != "hot"}

    def step(*, item, **kwargs):
        served.append(date.fromisoformat(item["storage_day"]))
        if mode == "failed":
            raise module.MarketStorageLifecycleBusyError("busy")
        if served[-1] == other:
            return {"status": "partition_verified"}
        return {"status": "already_reclaimed" if mode == "already" else "partition_reclaimed"}

    worker = module.CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=None))
    worker._retry_states[day] = module._RetryState(day, 0, 0, 90, 0, "whole_day_ready")
    hint = module._RetryState(waiting, 0, 0, 70 if mode == "due" else 600, int(mode == "counted"),
                             "time_budget" if mode == "other" else order)
    worker._retry_states[waiting] = hint
    worker._retry_states[other] = module._RetryState(other, 0, 0, 100 if mode == "fair" else 650,
                                                    1 if mode == "fair" else 0,
                                                    "relation_busy" if mode == "fair" else order)
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *a, **k: None)
    monkeypatch.setattr(worker, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=1)
    args = dict(policy=policy, storage_root=tmp_path, execute=True)
    worker.run(**args, after_storage_day=day - timedelta(days=1) if mode == "manual" else None)
    assert served == [day]
    if mode == "fair":
        clock[0] += 60
        assert hint.next_eligible_at <= clock[0]
        worker.run(**args)
        assert served == [day, other]
    else:
        assert hint.next_eligible_at == (70 if mode == "due" else 600)
        assert worker._retry_states[other].next_eligible_at == 650
