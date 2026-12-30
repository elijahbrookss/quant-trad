from dataclasses import replace
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
from portal.backend.service.market import canonical_retention as module
from portal.backend.service.market.canonical_retention import CanonicalFactRetentionExecutor

DAY = date(2026, 8, 1)


def _item(action="stage_page", day=DAY, eligible=True):
    return {"storage_day": day.isoformat(), "action": action, "eligible": eligible,
            "eligible_before": "2026-08-05", "blockers": [] if eligible else ["canonical_dependency_proof_required"]}


def _plan(actions=(), next_day=None):
    return {"actions": list(actions), "next_after_storage_day": next_day.isoformat() if next_day else None}


def _executor(plans):
    calls = []

    def plan(**kwargs):
        calls.append(kwargs)
        return plans[min(len(calls) - 1, len(plans) - 1)]

    return CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan)), calls


def test_only_sealing_counts_receive_separate_timeout_and_live_run_budget(tmp_path, monkeypatch):
    executor, _ = _executor([])
    executor.repository.database = object()
    remaining = [600]
    seen = {}
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)

    class Archive(SimpleNamespace):
        def seal_partition(self, day, **kwargs):
            seen.update(kwargs)
            assert day == DAY and self.statement_timeout_ms == 5000
            assert kwargs["remaining_run_seconds"]() == 600
            remaining[0] = 3
            assert kwargs["remaining_run_seconds"]() == 3
            return {"expected_rows": 17}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository",
                        lambda **kwargs: Archive(**kwargs))
    result = executor._execute_step(
        item=_item("seal_partition"), policy=CanonicalFactRetentionPolicy(),
        storage_root=tmp_path, check_budget=lambda: None,
        remaining_seconds=lambda: remaining[0],
    )
    assert seen["count_statement_timeout_ms"] == 60_000
    assert result["status"] == "partition_sealed"


@pytest.mark.parametrize("action", ["stage_page", "verify_page"])
def test_page_work_keeps_default_statement_timeout(tmp_path, monkeypatch, action):
    executor, _ = _executor([])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)

    class Archive(SimpleNamespace):
        def stage_next_page(self, day):
            assert self.statement_timeout_ms == 5000
            return {"status": "page_staged"}

        def verify_next_page(self, day):
            assert self.statement_timeout_ms == 5000
            return {"status": "page_verified"}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository",
                        lambda **kwargs: Archive(**kwargs))
    executor._execute_step(item=_item(action), policy=CanonicalFactRetentionPolicy(),
        storage_root=tmp_path, check_budget=lambda: None, remaining_seconds=600)


@pytest.mark.parametrize("execute,enabled,status", [(False, False, "dry_run"), (False, True, "dry_run"), (True, False, "disabled")])
def test_dry_run_and_separate_enablement_never_construct_a_writer(tmp_path, monkeypatch, execute, enabled, status):
    executor, calls = _executor([_plan([_item()])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: pytest.fail("no mutation"))
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=enabled),
                          storage_root=tmp_path / "missing", execute=execute)
    assert result["status"] == status and result["outcomes"] == []
    assert len(calls) == 1 and list(tmp_path.iterdir()) == []


def test_step_budget_and_next_phase_are_driven_by_replanned_progress(tmp_path, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    executor, calls = _executor([_plan([_item("seal_partition")]), _plan([_item("stage_page")]),
                                 _plan([_item("verify_page")])])
    seen = []

    def step(**kwargs):
        seen.append(kwargs["item"]["action"])
        return {"status": "done"}

    monkeypatch.setattr(executor, "_execute_step", step)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
                          storage_root=tmp_path, execute=True)
    assert seen == ["seal_partition", "stage_page"]
    assert result["status"] == "bounded" and result["stop_reason"] == "step_budget"
    assert result["next_after_storage_day"] == DAY.isoformat()
    assert result["retry_schedule"][0]["attempt_count"] == 0
    clock[0] = 61.0
    executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
                 storage_root=tmp_path, execute=True)
    assert seen[-1] == "verify_page" and calls[-1]["after_storage_day"] == DAY - timedelta(days=1)


@pytest.mark.parametrize("action", ["stage_page", "verify_partition", "reclaim_partition"])
def test_selected_action_executes_exactly_one_fresh_matching_plan_item(tmp_path, monkeypatch, action):
    executor, calls = _executor([_plan([_item(action), _item(day=DAY + timedelta(days=1))])])
    seen = []
    committed = module._SELECTED_SUCCESS[action]
    monkeypatch.setattr(
        executor, "_execute_step",
        lambda **kwargs: seen.append(kwargs["item"]) or {"status": committed},
    )
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, storage_day=DAY, expected_action=action, execute=True,
    )
    assert calls == [{
        "policy": calls[0]["policy"], "storage_root": tmp_path,
        "after_storage_day": DAY - timedelta(days=1),
    }]
    assert seen == [_item(action)]
    assert result["schema_version"] == "market.canonical_retention_selected_run.v1"
    assert result["stop_reason"] == "selected_action_complete"
    assert result["outcomes"] == [{
        "status": committed, "action": action, "storage_day": DAY.isoformat(),
    }]


@pytest.mark.parametrize(
    "planned,expected,error",
    [
        ([], "stage_page", "matching_actions=0"),
        ([_item("verify_page")], "stage_page", "actual_action=verify_page"),
        ([_item("stage_page", eligible=False)], "stage_page", "eligible=False"),
        ([_item("stage_page"), _item("stage_page")], "stage_page", "matching_actions=2"),
    ],
)
def test_selected_action_refuses_changed_or_ineligible_selection_before_mutation(
        tmp_path, monkeypatch, planned, expected, error):
    executor, _ = _executor([_plan(planned)])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: pytest.fail("no mutation"))
    with pytest.raises(RuntimeError, match=error):
        executor.run_selected(
            policy=CanonicalFactRetentionPolicy(execution_enabled=True),
            storage_root=tmp_path, storage_day=DAY, expected_action=expected, execute=True,
        )


def test_scheduled_verification_passes_current_page_scope_to_resume(tmp_path, monkeypatch):
    item = {**_item("verify_partition"), "page_count": 2042}
    executor, _ = _executor([_plan([item])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    observed = []

    class Archive(SimpleNamespace):
        def verify_partition(self, day, **kwargs):
            observed.append((day, kwargs["expected_page_count"], kwargs["limits"].max_pages))
            return {"status": "partition_verified"}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", lambda **kwargs: Archive(**kwargs))
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1,
                                         max_verification_pages=5000)
    result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert observed == [(DAY, 2042, 5000)]
    assert result["outcomes"][0]["status"] == "partition_verified"


def test_selected_verification_uses_one_exact_page_scope_without_updating_policy(tmp_path, monkeypatch):
    verify = {**_item("verify_partition"), "page_count": 1043}
    executor, _ = _executor([_plan([verify])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    observed = []

    class Archive(SimpleNamespace):
        def verify_partition(self, day, **kwargs):
            observed.append((day, kwargs["limits"], kwargs["expected_page_count"]))
            return {"status": "partition_verified"}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", lambda **kwargs: Archive(**kwargs))
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_verification_objects=32_768)
    scope = dict(policy=policy, storage_root=tmp_path, storage_day=DAY, expected_action="verify_partition")
    assert executor.run_selected(**scope, verification_pages=1043)["expected_verification_pages"] == 1043
    assert not observed
    result = executor.run_selected(**scope, verification_pages=1043, execute=True)
    assert result["status"] == "completed" and result["expected_verification_pages"] == 1043
    assert observed == [(DAY, module.ArchiveVerificationLimits(
        max_pages=1043, max_objects=32_768, max_bytes=policy.max_verification_bytes,
    ), 1043)]
    assert policy.max_verification_pages == 1000
    with pytest.raises(RuntimeError, match="selected_page_scope_changed"):
        executor.run_selected(**scope, verification_pages=1044, execute=True)
    with pytest.raises(ValueError, match="selected_request_invalid"):
        executor.run_selected(**(scope | {"expected_action": "reclaim_partition"}), verification_pages=1043, execute=True)
    executor.repository.plan = lambda **_: _plan([{**verify, "page_count": 2}])
    executor.run_selected(**scope, execute=True)
    assert observed[-1] == (DAY, module.ArchiveVerificationLimits(
        max_pages=1000, max_objects=32_768, max_bytes=policy.max_verification_bytes,
    ), 2)


@pytest.mark.parametrize("action", ["verify_partition", "reclaim_partition"])
def test_selected_budget_refusal_stops_before_book_publication_or_retirement(tmp_path, monkeypatch, action):
    reclaim = action == "reclaim_partition"
    blockers = ["archive_verification_object_budget_exceeded", "archive_verification_byte_budget_exceeded"]
    item = dict(_item(action, eligible=False), page_count=int(reclaim), manifest_set_hash="a" * 64,
                book_segments=2, book_verified=2 if reclaim else 0, blockers=blockers)
    executor, _ = _executor([_plan([item])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: pytest.fail("blocked before any archive work"))
    request = dict(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_verification_objects=1,
                                                       max_verification_bytes=1),
                   storage_root=tmp_path, storage_day=DAY, expected_action=action)
    if reclaim:
        request.update(verification_pages=1, manifest_set_hash="a" * 64)
        with pytest.raises(RuntimeError, match="selected_manifest_set_changed"):
            executor.run_selected(**(request | {"manifest_set_hash": "b" * 64}), execute=True)
    with pytest.raises(RuntimeError, match="selected_action_changed"):
        executor.run_selected(**request)
    result = executor.run_selected(**request, execute=True)
    assert result["status"] == "failed" and result["failure_count"] == 1
    assert result["prerequisite_commit_count"] == 0 and not item["eligible"]
    outcome, = result["outcomes"]
    assert all(reason in outcome["error"] for reason in blockers)
    blockers.append("cold_fact_retirement_requires_oldest_day" if reclaim else "archive_free_reserve_reached")
    with pytest.raises(RuntimeError, match="selected_action_changed"):
        executor.run_selected(**request, execute=True)


def test_selected_action_never_uses_retry_schedule_or_runs_a_second_step(tmp_path, monkeypatch):
    executor, calls = _executor([_plan([_item("stage_page")]), _plan([_item("reclaim_partition")])])
    executor._retry_states[DAY] = module._RetryState(DAY, 0, 0, 0, 7, "old failure")
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "page_acknowledged"})
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=64),
        storage_root=tmp_path, storage_day=DAY, expected_action="stage_page", execute=True,
    )
    assert len(calls) == 1
    assert result["outcomes"][0]["status"] == "page_acknowledged"
    assert executor._retry_states[DAY].attempt_count == 7


def test_selected_action_disposes_retained_routine_evidence_before_execution(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item("stage_page")])])
    disposed = []

    class Cache:
        def dispose(self):
            disposed.append(self)

    cache = Cache()
    executor._retained_checkpoint_evidence = cache
    executor._retained_checkpoint_scope = (
        str(tmp_path.resolve()), DAY.isoformat(), "stage_page",
    )

    def execute(**kwargs):
        assert disposed == [cache]
        assert executor._retained_checkpoint_evidence is None
        return {"status": "page_acknowledged"}

    monkeypatch.setattr(executor, "_execute_step", execute)
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, storage_day=DAY,
        expected_action="stage_page", execute=True,
    )
    assert result["outcomes"][0]["status"] == "page_acknowledged"


def test_selected_action_records_one_failure_without_retrying(tmp_path, monkeypatch):
    executor, calls = _executor([_plan([_item("reclaim_partition")])])
    attempts = []

    def fail(**kwargs):
        attempts.append(kwargs["item"])
        raise RuntimeError("handoff proof refused")

    monkeypatch.setattr(executor, "_execute_step", fail)
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=64),
        storage_root=tmp_path, storage_day=DAY,
        expected_action="reclaim_partition", execute=True,
    )
    assert len(calls) == 1 and attempts == [_item("reclaim_partition")]
    assert result["status"] == "failed" and result["failure_count"] == 1
    assert result["outcomes"] == [{
        "action": "reclaim_partition", "storage_day": DAY.isoformat(),
        "status": "failed", "error": "handoff proof refused",
    }]
    assert result["stop_reason"] == "selected_action_stopped"


@pytest.mark.parametrize(
    "action,actual",
    [("stage_page", "source_exhausted"),
     ("stage_page", "page_prerequisite_budget"),
     ("reclaim_partition", "already_reclaimed")],
)
def test_selected_action_requires_the_exact_intended_committed_outcome(
        tmp_path, monkeypatch, action, actual):
    executor, calls = _executor([_plan([_item(action)])])
    raw = {"status": actual}
    if actual == "page_prerequisite_budget":
        raw.update(
            reason="canonical_archive_page_prerequisite_budget",
            prerequisite_commit_count=2,
            prerequisite_commits=[{"status": "book_prefix_verified"},
                                  {"status": "trade_prefix_verified"}],
        )
    monkeypatch.setattr(executor, "_execute_step", lambda **_: raw)
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, storage_day=DAY, expected_action=action, execute=True,
    )
    assert len(calls) == 1
    assert result["status"] == "failed" and result["failure_count"] == 1
    assert result["outcomes"][0]["status"] == "failed"
    assert result["outcomes"][0]["actual_status"] == actual
    assert f"actual_status={actual}" in result["outcomes"][0]["error"]
    if actual == "page_prerequisite_budget":
        assert result["outcomes"][0]["prerequisite_commit_count"] == 2
        assert len(result["outcomes"][0]["prerequisite_commits"]) == 2
        assert result["outcomes"][0]["reason"] == "canonical_archive_page_prerequisite_budget"


def test_selected_action_dry_run_validates_exact_fresh_selection(tmp_path):
    item = _item("stage_page")
    executor, calls = _executor([_plan([item])])
    result = executor.run_selected(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, storage_day=DAY,
        expected_action="stage_page", execute=False,
    )
    assert len(calls) == 1 and result["status"] == "dry_run"
    assert result["selected_action"] == item and result["outcomes"] == []

    changed, _ = _executor([_plan([_item("verify_page")])])
    with pytest.raises(RuntimeError, match="actual_action=verify_page"):
        changed.run_selected(
            policy=CanonicalFactRetentionPolicy(execution_enabled=True),
            storage_root=tmp_path, storage_day=DAY,
            expected_action="stage_page", execute=False,
        )


def test_selected_action_rejects_generic_or_unsupported_actions_before_planning(tmp_path):
    executor, calls = _executor([_plan([_item()])])
    with pytest.raises(ValueError, match="selected_request_invalid"):
        executor.run_selected(
            policy=CanonicalFactRetentionPolicy(execution_enabled=True),
            storage_root=tmp_path, storage_day=DAY, expected_action="verify_page", execute=True,
        )
    assert calls == []


def test_blocked_candidate_page_cannot_starve_a_later_eligible_day(tmp_path, monkeypatch):
    executor, calls = _executor([_plan([_item(eligible=False)], next_day=DAY),
                                 _plan([_item(day=DAY + timedelta(days=1))])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "done"})
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
                          storage_root=tmp_path, execute=True)
    assert calls[1]["after_storage_day"] == DAY
    assert result["planning_pages"] == 2 and len(result["outcomes"]) == 1


def test_step_failure_is_visible_and_does_not_starve_next_day(tmp_path, monkeypatch, caplog):
    executor, calls = _executor([_plan([_item()]), _plan([_item(day=DAY + timedelta(days=1))])])

    def step(**kwargs):
        if kwargs["item"]["storage_day"] == DAY.isoformat():
            raise RuntimeError("checksum mismatch")
        return {"status": "page_acknowledged"}

    monkeypatch.setattr(executor, "_execute_step", step)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
                          storage_root=tmp_path, execute=True)
    assert result["status"] == "degraded" and result["failure_count"] == 1
    assert result["outcomes"][0]["error"] == "checksum mismatch"
    assert calls[1]["after_storage_day"] == DAY
    assert "canonical_retention_step_failed" in caplog.text


def test_failed_oldest_retry_is_delayed_then_selected_without_starving_later_days(
        tmp_path, monkeypatch, caplog):
    executor, calls = _executor([
        _plan([_item()]),
        _plan([_item(day=DAY + timedelta(days=1))]),
        _plan([_item(day=DAY + timedelta(days=2))]),
        _plan([_item()]),
        _plan([_item(day=DAY + timedelta(days=1))]),
        _plan([_item("reclaim_partition", day=DAY + timedelta(days=2))]),
        _plan([_item("reclaim_partition")]),
    ])
    clock = [0.0]
    attempts = []
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    def step(**kwargs):
        day = date.fromisoformat(kwargs["item"]["storage_day"])
        attempts.append(day)
        if day == DAY and attempts.count(DAY) == 1:
            raise RuntimeError("dependency batch timeout")
        if kwargs["item"]["action"] == "reclaim_partition":
            return {"status": "partition_reclaimed", "reclaimed_bytes": 4096}
        return {"status": "page_acknowledged"}

    monkeypatch.setattr(executor, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_steps_per_run=2, max_run_seconds=10,
    )
    with caplog.at_level("INFO"):
        failed = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        clock[0] = 5.0
        cooling = executor.run(
            policy=replace(policy, max_steps_per_run=1), storage_root=tmp_path, execute=True,
        )
        clock[0] = 10.0
        retried = executor.run(
            policy=replace(policy, max_steps_per_run=1), storage_root=tmp_path, execute=True,
        )
        clock[0] = 15.0
        followthrough_cooling = executor.run(
            policy=replace(policy, max_steps_per_run=1), storage_root=tmp_path, execute=True,
        )
        clock[0] = 20.0
        later_completed = executor.run(
            policy=replace(policy, max_steps_per_run=1), storage_root=tmp_path, execute=True,
        )
        clock[0] = 21.0
        completed = executor.run(
            policy=replace(policy, max_steps_per_run=1), storage_root=tmp_path, execute=True,
        )

    assert [row for row in failed["retry_schedule"] if row["storage_day"] == DAY.isoformat()] == [{
        "storage_day": DAY.isoformat(), "attempt_count": 1,
        "reason": "RuntimeError:none",
        "age_seconds": 0.0, "next_eligible_in_seconds": 10.0,
    }]
    assert cooling["outcomes"][0]["storage_day"] == (DAY + timedelta(days=2)).isoformat()
    assert retried["outcomes"][0]["storage_day"] == DAY.isoformat()
    assert [row for row in retried["retry_schedule"] if row["storage_day"] == DAY.isoformat()] == [{
        "storage_day": DAY.isoformat(), "attempt_count": 1,
        "reason": "partition_followthrough",
        "age_seconds": 10.0, "next_eligible_in_seconds": 10.0,
    }]
    assert followthrough_cooling["outcomes"][0]["storage_day"] == (DAY + timedelta(days=1)).isoformat()
    assert completed["outcomes"][0]["status"] == "partition_reclaimed"
    assert later_completed["outcomes"][0]["storage_day"] == (DAY + timedelta(days=2)).isoformat()
    assert all(row["storage_day"] != DAY.isoformat() for row in completed["retry_schedule"])
    assert all(row["attempt_count"] == 0 for row in completed["retry_schedule"])
    assert attempts == [DAY, DAY + timedelta(days=1), DAY + timedelta(days=2), DAY,
                        DAY + timedelta(days=1), DAY + timedelta(days=2), DAY]
    assert calls[-1]["after_storage_day"] == DAY - timedelta(days=1)
    assert caplog.text.count("canonical_retention_retry_selected") == 4
    assert "canonical_retention_retry_cleared" in caplog.text


def test_due_retry_keeps_partition_for_one_bounded_run_before_cooling(tmp_path, monkeypatch):
    executor, _ = _executor([
        _plan([_item()]),
        _plan([_item(day=DAY + timedelta(days=1))]),
        _plan([_item()]),
        _plan([_item()]),
    ])
    clock = [0.0]
    attempts = []
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    def step(**kwargs):
        day = date.fromisoformat(kwargs["item"]["storage_day"])
        attempts.append(day)
        if attempts == [DAY]:
            raise RuntimeError("dependency batch timeout")
        return {"status": "page_acknowledged"}

    monkeypatch.setattr(executor, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_steps_per_run=2, max_run_seconds=10,
    )
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    clock[0] = 10.0
    retried = executor.run(policy=policy, storage_root=tmp_path, execute=True)

    assert [item["storage_day"] for item in retried["outcomes"]] == [DAY.isoformat()] * 2
    assert [row for row in retried["retry_schedule"] if row["storage_day"] == DAY.isoformat()] == [{
        "storage_day": DAY.isoformat(), "attempt_count": 1,
        "reason": "partition_followthrough",
        "age_seconds": 10.0, "next_eligible_in_seconds": 10.0,
    }]
    assert attempts == [DAY, DAY + timedelta(days=1), DAY, DAY]


def test_worker_restart_discards_retry_hint_and_resumes_from_committed_oldest_progress(
        tmp_path, monkeypatch):
    failed_executor, _ = _executor([_plan([_item()])])
    monkeypatch.setattr(
        failed_executor, "_execute_step",
        lambda **_: (_ for _ in ()).throw(RuntimeError("dependency batch timeout")),
    )
    failed = failed_executor.run(
        policy=CanonicalFactRetentionPolicy(
            execution_enabled=True, max_steps_per_run=1, max_run_seconds=10,
        ),
        storage_root=tmp_path, execute=True,
    )
    assert failed["retry_schedule"][0]["storage_day"] == DAY.isoformat()

    restarted, calls = _executor([_plan([_item()])])
    monkeypatch.setattr(restarted, "_execute_step", lambda **_: {"status": "page_acknowledged"})
    result = restarted.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
        storage_root=tmp_path, execute=True,
    )
    assert calls[0]["after_storage_day"] is None
    assert result["outcomes"][0]["status"] == "page_acknowledged"
    assert len(result["retry_schedule"]) == 1
    assert result["retry_schedule"][0]["attempt_count"] == 0
    assert result["retry_schedule"][0]["reason"] == "partition_followthrough"


@pytest.mark.parametrize("oldest_outcome", ["failed", "busy", "progress"])
def test_due_retries_receive_service_despite_an_older_day_consuming_each_run(
        tmp_path, monkeypatch, oldest_outcome):
    """A full bounded run must not repeatedly exclude the other due days."""
    days = [DAY + timedelta(days=index) for index in range(3)]
    clock = [30.0]
    def plan(**kwargs):
        after = kwargs["after_storage_day"]
        return _plan([_item(day=day) for day in days if after is None or day > after])
    executor = CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan))
    executor._retry_states = {
        day: module._RetryState(day, 0.0, 0.0, 10.0, 1, "original failure")
        for day in days
    }
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    served = []
    def step(**kwargs):
        day = date.fromisoformat(kwargs["item"]["storage_day"])
        served.append(day)
        # The oldest day is already due again at the next natural invocation.
        clock[0] += 10.0
        if day == days[0] and oldest_outcome == "failed":
            raise RuntimeError("persistent catalog query failure")
        if day == days[0] and oldest_outcome == "busy":
            raise module.MarketStorageLifecycleBusyError("busy lifecycle")
        return {"status": "page_acknowledged"}
    monkeypatch.setattr(executor, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_steps_per_run=1, max_run_seconds=10,
    )
    for _ in range(4):
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert len(result["outcomes"]) == 1
        clock[0] += 11.0
    assert served == [days[0], days[1], days[2], days[0]]
    assert all(state.first_failure_at == 0.0 for state in executor._retry_states.values())


def test_retry_fairness_preserves_cooldown_and_fresh_plan_refusal(tmp_path, monkeypatch):
    later = DAY + timedelta(days=1)
    clock = [20.0]
    executor, _ = _executor([_plan([_item(eligible=False), _item(day=later)])])
    executor._retry_states = {
        DAY: module._RetryState(DAY, 0.0, 0.0, 10.0, 3, "original failure"),
        later: module._RetryState(later, 0.0, 0.0, 100.0, 1, "cooling failure"),
    }
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: pytest.fail("no admitted due step"))
    executor.run(policy=CanonicalFactRetentionPolicy(
        execution_enabled=True, max_steps_per_run=1, max_run_seconds=10,
    ), storage_root=tmp_path, execute=True)
    assert executor._retry_states[DAY].attempt_count == 3
    assert executor._retry_states[DAY].reason == "fresh_plan_not_eligible"
    assert executor._retry_states[later].next_eligible_at == 100.0


def test_time_budget_after_planning_prevents_starting_a_mutation(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item()])])
    clock = iter([0, 0, 0, 2, 2])
    monkeypatch.setattr(module, "monotonic", lambda: next(clock))
    monkeypatch.setattr(executor, "_execute_step", lambda **_: pytest.fail("past run budget"))
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=1),
                          storage_root=tmp_path, execute=True)
    assert result["stop_reason"] == "time_budget" and result["outcomes"] == []


def test_new_executor_restarts_scan_not_committed_storage_progress(tmp_path, monkeypatch):
    executor, calls = _executor([_plan([_item("reclaim_partition")])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "partition_reclaimed", "reclaimed_bytes": 4096})
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
                          storage_root=tmp_path, execute=True)
    assert calls[0]["after_storage_day"] is None
    assert result["outcomes"][0]["reclaimed_bytes"] == 4096
    assert result["next_after_storage_day"] == DAY.isoformat()


def test_fresh_mount_and_headroom_are_rechecked_even_with_an_eligible_plan(tmp_path):
    executor = CanonicalFactRetentionExecutor(repository=SimpleNamespace(_filesystem=lambda _: {"status": "unavailable"}))
    with pytest.raises(RuntimeError, match="archive_admission_failed"):
        executor._require_archive(policy=CanonicalFactRetentionPolicy(), storage_root=tmp_path, action="reclaim_partition")


def test_worker_stop_request_preserves_resume_cursor_and_starts_no_more_work(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item()])])
    stopped = False

    def step(**kwargs):
        nonlocal stopped
        stopped = True
        kwargs["check_budget"]()

    monkeypatch.setattr(executor, "_execute_step", step)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True), storage_root=tmp_path,
                          execute=True, cancelled=lambda: stopped)
    assert result["stop_reason"] == "stop_requested" and result["failure_count"] == 0
    assert result["outcomes"][0]["status"] == "deferred"
    assert result["next_after_storage_day"] == (DAY - timedelta(days=1)).isoformat()


def test_stage_page_commits_bounded_prerequisites_then_publishes_and_replans(tmp_path, monkeypatch):
    executor, plans = _executor([_plan([_item()]), _plan([_item("verify_page")])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    calls, verification_calls = [], []

    class Archive:
        def __init__(self, **kwargs):
            self.check_budget = kwargs["check_budget"]

        def stage_next_page(self, day):
            self.check_budget()
            calls.append(day)
            if len(calls) <= 2:
                return {"status": "book_prefix_verified", "storage_day": day.isoformat(),
                        "chunk_id": f"prefix-{len(calls)}"}
            if len(calls) == 3:
                return {"status": "page_acknowledged", "storage_day": day.isoformat(), "page_ordinal": 7}
            pytest.fail("the same-page loop must stop at publication")

        def verify_next_page(self, day):
            verification_calls.append(day)
            return {"status": "page_verified", "storage_day": day.isoformat(), "page_ordinal": 7}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
                          storage_root=tmp_path, execute=True)
    assert len(plans) == 2 and calls == [DAY, DAY, DAY] and verification_calls == [DAY]
    assert result["prerequisite_commit_count"] == 2
    assert result["outcomes"] == [{
        "status": "page_acknowledged", "storage_day": DAY.isoformat(), "page_ordinal": 7,
        "prerequisite_commit_count": 2,
        "prerequisite_commits": [
            {"status": "book_prefix_verified", "chunk_id": "prefix-1"},
            {"status": "book_prefix_verified", "chunk_id": "prefix-2"},
        ],
        "action": "stage_page",
    }, {
        "status": "page_verified", "storage_day": DAY.isoformat(), "page_ordinal": 7,
        "action": "verify_page",
    }]


def test_stage_page_prerequisite_allowance_is_hard_bounded(tmp_path, monkeypatch):
    executor, plans = _executor([_plan([_item()])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    monkeypatch.setattr(module, "_MAX_PAGE_PREREQUISITE_COMMITS", 3)
    calls = []

    class Archive:
        def __init__(self, **kwargs):
            self.check_budget = kwargs["check_budget"]

        def stage_next_page(self, day):
            self.check_budget()
            calls.append(day)
            return {"status": "trade_prefix_verified", "storage_day": day.isoformat(),
                    "chunk_id": f"prefix-{len(calls)}"}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
                          storage_root=tmp_path, execute=True)
    assert len(plans) == 1 and calls == [DAY, DAY, DAY]
    assert result["prerequisite_commit_count"] == 3
    assert result["outcomes"][0]["status"] == "page_prerequisite_budget"
    assert result["outcomes"][0]["reason"] == "canonical_archive_page_prerequisite_budget"
    assert len(result["outcomes"][0]["prerequisite_commits"]) == 3


@pytest.mark.parametrize(
    "cause,expected_status,expected_stop_reason,expected_calls",
    [
        ("cancel", "deferred", "stop_requested", 1),
        ("deadline", "deferred", "time_budget", 1),
        ("refusal", "failed", "step_budget", 2),
    ],
)
def test_stage_page_retains_committed_prerequisites_when_later_inner_call_stops(
    tmp_path, monkeypatch, cause, expected_status, expected_stop_reason, expected_calls,
):
    executor, _ = _executor([_plan([_item()])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    clock, stopped, calls = [0.0], [False], []
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    class Archive:
        def __init__(self, **kwargs):
            self.check_budget = kwargs["check_budget"]

        def stage_next_page(self, day):
            calls.append(day)
            if len(calls) == 1:
                if cause == "cancel":
                    stopped[0] = True
                elif cause == "deadline":
                    clock[0] = 2.0
                return {"status": "book_prefix_verified", "storage_day": day.isoformat(),
                        "chunk_id": "committed-prefix"}
            raise RuntimeError("current admission refusal")

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1, max_run_seconds=1),
        storage_root=tmp_path, execute=True, cancelled=lambda: stopped[0],
    )
    outcome = result["outcomes"][0]
    assert len(calls) == expected_calls
    assert outcome["status"] == expected_status and result["stop_reason"] == expected_stop_reason
    assert outcome["prerequisite_commit_count"] == 1
    assert outcome["prerequisite_commits"] == [
        {"status": "book_prefix_verified", "chunk_id": "committed-prefix"}
    ]
    assert result["prerequisite_commit_count"] == 1
    if cause == "refusal":
        assert outcome["error"] == "current admission refusal"


def test_staging_repository_is_reused_only_within_one_bounded_run(tmp_path, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    executor, _ = _executor([_plan([_item()])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    monkeypatch.setattr(module, "_MAX_PAGE_PREREQUISITE_COMMITS", 2)
    instances, calls = [], []

    class Archive:
        def __init__(self, **kwargs):
            instances.append(self)
            self.check_budget = kwargs["check_budget"]

        def stage_next_page(self, day):
            self.check_budget()
            calls.append(self)
            return {"status": "book_prefix_verified", "storage_day": day.isoformat()}

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1)
    for _ in range(2):
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert result["stop_reason"] == "step_budget" and len(result["outcomes"]) == 1
        assert result["outcomes"][0]["status"] == "page_prerequisite_budget"
        assert result["outcomes"][0]["prerequisite_commit_count"] == 2
        assert executor._archive is None
        clock[0] += policy.max_run_seconds + 1
    assert len(instances) == 2
    assert calls == [instances[0], instances[0], instances[1], instances[1]]


def test_verification_repository_is_recreated_but_sparse_checkpoint_evidence_crosses_normal_yield(
        tmp_path, monkeypatch):
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    executor, _ = _executor([
        _plan([_item("verify_page")]),
        _plan([_item("verify_page")]),
    ])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    instances, calls, enabled, adopted, archives_disposed, caches_disposed = [], [], [], [], [], []

    class Cache:
        row_count = 3
        retained_bytes = 123
        hit_count = 4
        miss_count = 2
        eviction_count = 0

        def dispose(self):
            caches_disposed.append(self)

    class Archive:
        def __init__(self, **kwargs):
            instances.append(self)
            self.cache = None

        def verify_next_page(self, day):
            if self.cache is None:
                self.cache = Cache()
            calls.append((self, day))
            return {"status": "page_verified", "storage_day": day.isoformat(),
                    "page_ordinal": len(calls)}

        def enable_dependency_evidence_reuse(self):
            enabled.append(self)

        def take_checkpoint_source_evidence_cache(self):
            cache, self.cache = self.cache, None
            return cache

        def adopt_checkpoint_source_evidence_cache(self, cache):
            assert self.cache is None
            self.cache = cache
            adopted.append((self, cache))
            return True

        def dispose_dependency_evidence(self):
            archives_disposed.append(self)
            assert self.cache is None

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1)
    first = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    retained = executor._retained_checkpoint_evidence
    clock[0] += policy.max_run_seconds + 1
    second = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert first["stop_reason"] == second["stop_reason"] == "step_budget"
    assert len(instances) == 2
    assert calls == [(instances[0], DAY), (instances[1], DAY)]
    assert enabled == instances and archives_disposed == instances
    assert adopted == [(instances[1], retained)]
    assert executor._archive is None
    assert executor._retained_checkpoint_evidence is retained
    assert caches_disposed == []

    executor._dispose_archive(reason="test_cleanup")
    assert caches_disposed == [retained]
    assert executor._retained_checkpoint_evidence is None


def test_sparse_checkpoint_evidence_is_disposed_on_scope_change(tmp_path, monkeypatch):
    later = DAY + timedelta(days=1)
    executor, _ = _executor([
        _plan([_item("verify_page")]),
        _plan([_item("verify_page", day=later)]),
    ])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    caches, disposed = [], []

    class Cache:
        row_count = 1
        retained_bytes = 1
        hit_count = miss_count = eviction_count = 0

        def dispose(self):
            disposed.append(self)

    class Archive:
        def __init__(self, **kwargs):
            self.cache = None

        def verify_next_page(self, day):
            if self.cache is None:
                self.cache = Cache()
                caches.append(self.cache)
            return {"status": "page_verified", "storage_day": day.isoformat()}

        def enable_dependency_evidence_reuse(self):
            pass

        def take_checkpoint_source_evidence_cache(self):
            cache, self.cache = self.cache, None
            return cache

        def dispose_dependency_evidence(self):
            pass

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1)
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert len(caches) == 2
    assert disposed == [caches[0]]
    assert executor._retained_checkpoint_scope[1] == later.isoformat()
    executor._dispose_archive(reason="test_cleanup")
    assert disposed == caches


def test_stop_request_disposes_retained_sparse_checkpoint_evidence(tmp_path):
    executor, _ = _executor([_plan([_item("verify_page")])])
    disposed = []

    class Cache:
        def dispose(self):
            disposed.append(self)

    cache = Cache()
    executor._retained_checkpoint_evidence = cache
    executor._retained_checkpoint_scope = (str(tmp_path.resolve()), DAY.isoformat(), "verify_page")
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, execute=True, cancelled=lambda: True,
    )
    assert result["stop_reason"] == "stop_requested"
    assert disposed == [cache]
    assert executor._retained_checkpoint_evidence is None


@pytest.mark.parametrize("cause,retained", [("time_budget", True), ("stop_requested", False)])
def test_page_interruption_retains_sparse_checkpoint_evidence_only_for_routine_timeout(
        tmp_path, monkeypatch, cause, retained):
    executor, _ = _executor([_plan([_item("stage_page")])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    disposed = []

    class Cache:
        row_count = 1
        retained_bytes = 1
        hit_count = miss_count = eviction_count = 0

        def dispose(self):
            disposed.append(self)

    cache = Cache()

    class Archive:
        def __init__(self, **kwargs):
            self.cache = cache
            self.check_budget = kwargs["check_budget"]

        def stage_next_page(self, day):
            error = (module.CanonicalRetentionBudgetExceeded if cause == "time_budget"
                     else module.CanonicalRetentionStopRequested)
            raise error("bounded page interruption")

        def enable_dependency_evidence_reuse(self):
            pass

        def take_checkpoint_source_evidence_cache(self):
            value, self.cache = self.cache, None
            return value

        def dispose_dependency_evidence(self):
            if self.cache is not None:
                self.cache.dispose()
                self.cache = None

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
        storage_root=tmp_path, execute=True,
    )
    assert result["stop_reason"] == cause
    assert result["outcomes"][0]["status"] == "deferred"
    if retained:
        assert executor._retained_checkpoint_evidence is cache and disposed == []
        executor._dispose_archive(reason="test_cleanup")
    else:
        assert executor._retained_checkpoint_evidence is None and disposed == [cache]


def test_retained_sparse_checkpoint_evidence_is_disposed_when_adoption_refuses(
        tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item("verify_page")])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    disposed = []

    class Cache:
        row_count = 1
        retained_bytes = 1

        def dispose(self):
            disposed.append(self)

    cache = Cache()
    executor._retained_checkpoint_evidence = cache
    executor._retained_checkpoint_scope = (
        str(tmp_path.resolve()), DAY.isoformat(), "verify_page",
    )

    class Archive:
        def __init__(self, **kwargs):
            pass

        def adopt_checkpoint_source_evidence_cache(self, value):
            assert value is cache
            return False

        def enable_dependency_evidence_reuse(self):
            pass

        def verify_next_page(self, day):
            return {"status": "page_verified", "storage_day": day.isoformat()}

        def take_checkpoint_source_evidence_cache(self):
            return None

        def dispose_dependency_evidence(self):
            pass

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
        storage_root=tmp_path, execute=True,
    )
    assert result["stop_reason"] == "step_budget"
    assert disposed == [cache]
    assert executor._retained_checkpoint_evidence is None


@pytest.mark.parametrize("failure", ["busy", "error"])
def test_adopted_sparse_checkpoint_evidence_is_disposed_on_page_failure(
        tmp_path, monkeypatch, failure):
    executor, _ = _executor([_plan([_item("verify_page")])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    disposed = []

    class Cache:
        row_count = 1
        retained_bytes = 1

        def dispose(self):
            disposed.append(self)

    cache = Cache()
    executor._retained_checkpoint_evidence = cache
    executor._retained_checkpoint_scope = (
        str(tmp_path.resolve()), DAY.isoformat(), "verify_page",
    )

    class Archive:
        def __init__(self, **kwargs):
            self.cache = None

        def adopt_checkpoint_source_evidence_cache(self, value):
            self.cache = value
            return True

        def enable_dependency_evidence_reuse(self):
            pass

        def verify_next_page(self, day):
            if failure == "busy":
                raise module.MarketStorageLifecycleBusyError("page busy")
            raise RuntimeError("page proof failed")

        def dispose_dependency_evidence(self):
            if self.cache is not None:
                self.cache.dispose()
                self.cache = None

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
        storage_root=tmp_path, execute=True,
    )
    expected = "deferred" if failure == "busy" else "failed"
    assert result["outcomes"][0]["status"] == expected
    assert disposed == [cache]
    assert executor._retained_checkpoint_evidence is None


def test_scan_completion_disposes_retained_sparse_checkpoint_evidence(tmp_path):
    executor, _ = _executor([_plan([])])
    disposed = []

    class Cache:
        def dispose(self):
            disposed.append(self)

    cache = Cache()
    executor._retained_checkpoint_evidence = cache
    executor._retained_checkpoint_scope = (
        str(tmp_path.resolve()), DAY.isoformat(), "verify_page",
    )
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True),
        storage_root=tmp_path, execute=True,
    )
    assert result["stop_reason"] == "scan_complete"
    assert disposed == [cache]
    assert executor._retained_checkpoint_evidence is None


def test_dependency_evidence_is_disposed_when_the_page_action_changes(tmp_path, monkeypatch):
    executor, _ = _executor([
        _plan([_item("stage_page")]),
        _plan([_item("verify_page")]),
    ])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    instances, calls, enabled, disposed = [], [], [], []

    class Archive:
        def __init__(self, **kwargs):
            instances.append(self)

        def stage_next_page(self, day):
            calls.append((self, "stage_page", day))
            return {"status": "page_acknowledged", "storage_day": day.isoformat()}

        def verify_next_page(self, day):
            calls.append((self, "verify_page", day))
            return {"status": "page_verified", "storage_day": day.isoformat()}

        def enable_dependency_evidence_reuse(self):
            enabled.append(self)

        def dispose_dependency_evidence(self):
            disposed.append(self)

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
        storage_root=tmp_path, execute=True,
    )
    assert result["stop_reason"] == "step_budget"
    assert len(instances) == 2
    assert calls == [
        (instances[0], "stage_page", DAY),
        (instances[1], "verify_page", DAY),
    ]
    assert enabled == instances
    assert disposed == instances
    assert executor._archive is None and executor._archive_action is None


def test_dependency_evidence_is_disposed_after_page_failure(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item("verify_page")])])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    disposed = []

    class Archive:
        def __init__(self, **kwargs):
            pass

        def verify_next_page(self, day):
            raise RuntimeError("page proof failed")

        def dispose_dependency_evidence(self):
            disposed.append(self)

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
        storage_root=tmp_path, execute=True,
    )
    assert result["failure_count"] == 1
    assert result["outcomes"][0]["error"] == "page proof failed"
    assert len(disposed) == 1 and executor._archive is None


def test_deferred_page_discards_evidence_before_later_page(tmp_path, monkeypatch):
    later = DAY + timedelta(days=1)
    executor, _ = _executor([
        _plan([_item("verify_page")]),
        _plan([_item("verify_page", day=later)]),
    ])
    executor.repository.database = object()
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    instances, disposed = [], []

    class Archive:
        def __init__(self, **kwargs):
            instances.append(self)

        def verify_next_page(self, day):
            if self is instances[0]:
                raise module.MarketStorageLifecycleBusyError("page busy")
            return {"status": "page_verified", "storage_day": day.isoformat()}

        def dispose_dependency_evidence(self):
            disposed.append(self)

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository", Archive)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=2),
        storage_root=tmp_path, execute=True,
    )
    assert [item["status"] for item in result["outcomes"]] == ["deferred", "page_verified"]
    assert len(instances) == 2
    assert disposed == instances


def test_non_page_preflight_discards_page_evidence_first(tmp_path, monkeypatch):
    executor, _ = _executor([])
    disposed = []

    class Archive:
        def dispose_dependency_evidence(self):
            disposed.append(self)

    archive = Archive()
    executor._archive = archive

    def refuse(**kwargs):
        assert kwargs["action"] == "seal_partition"
        raise RuntimeError("preflight refused")

    monkeypatch.setattr(executor, "_require_archive", refuse)
    with pytest.raises(RuntimeError, match="preflight refused"):
        executor._execute_step(
            item=_item("seal_partition"), policy=CanonicalFactRetentionPolicy(),
            storage_root=tmp_path, check_budget=lambda: None, remaining_seconds=60,
        )
    assert disposed == [archive] and executor._archive is None


@pytest.mark.parametrize("cause", ["time_budget", "stop_requested"])
def test_sql_cancellation_at_run_boundary_defers_and_revisits_same_day(
    tmp_path, monkeypatch, caplog, cause,
):
    from sqlalchemy.exc import DBAPIError

    executor, calls = _executor([_plan([_item()])])
    clock = [0.0]
    stopped = [False]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    error = RuntimeError("canceling statement due to statement timeout")
    error.pgcode = "57014"

    def step(**kwargs):
        if cause == "time_budget":
            clock[0] = 1.0
        else:
            stopped[0] = True
        raise DBAPIError("SELECT fixture", {}, error)

    monkeypatch.setattr(executor, "_execute_step", step)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=1)
    with caplog.at_level("INFO"):
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True,
                              cancelled=lambda: stopped[0])
    assert result["stop_reason"] == cause and result["failure_count"] == 0
    assert result["outcomes"][0]["status"] == "deferred"
    expected_cursor = DAY if cause == "time_budget" else DAY - timedelta(days=1)
    assert result["next_after_storage_day"] == expected_cursor.isoformat()
    if cause == "time_budget":
        assert result["retry_schedule"][0]["attempt_count"] == 0
    else:
        assert result["retry_schedule"] == []
    assert "canonical_retention_step_deferred" in caplog.text
    assert "sqlstate=57014" in caplog.text
    assert "canonical_retention_step_failed" not in caplog.text
    assert executor._archive is None

    clock[0] = 2.0
    stopped[0] = False
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "page_acknowledged"})
    result = executor.run(policy=replace(policy, max_steps_per_run=1),
                          storage_root=tmp_path, execute=True)
    assert calls[-1]["after_storage_day"] == DAY - timedelta(days=1)
    assert result["outcomes"][0]["status"] == "page_acknowledged"


@pytest.mark.parametrize("sqlstate,expired", [("57014", False), ("XX000", True), (None, True)])
def test_sql_or_data_failure_is_not_hidden_by_run_budget(tmp_path, monkeypatch, caplog, sqlstate, expired):
    from sqlalchemy.exc import DBAPIError

    executor, _ = _executor([_plan([_item()])])
    clock = [0.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    original = RuntimeError("actual query or data failure")
    original.pgcode = sqlstate
    error = DBAPIError("SELECT fixture", {}, original) if sqlstate else original

    def step(**kwargs):
        clock[0] = 2.0 if expired else 0.5
        raise error

    monkeypatch.setattr(executor, "_execute_step", step)
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True,
                          max_run_seconds=1, max_steps_per_run=1), storage_root=tmp_path, execute=True)
    assert result["status"] == "degraded" and result["failure_count"] == 1
    assert result["outcomes"][0]["status"] == "failed"
    assert "actual query or data failure" in result["outcomes"][0]["error"]
    assert result["next_after_storage_day"] == DAY.isoformat()
    assert "canonical_retention_step_failed" in caplog.text


@pytest.mark.parametrize(
    "mode,expected_stop,expected_retained",
    [
        ("deadline", "time_budget", True),
        ("stop", "stop_requested", False),
        ("early_sql_cancel", "step_budget", False),
    ],
)
def test_sql_cancellation_retains_sparse_evidence_only_at_routine_deadline(
        tmp_path, monkeypatch, mode, expected_stop, expected_retained):
    from sqlalchemy.exc import DBAPIError

    executor, _ = _executor([_plan([_item("stage_page")])])
    clock, stopped, disposed = [0.0], [False], []
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    class Cache:
        row_count = 1
        retained_bytes = 1

        def dispose(self):
            disposed.append(self)

    cache = Cache()

    class Archive:
        def __init__(self):
            self.cache = cache

        def take_checkpoint_source_evidence_cache(self):
            value, self.cache = self.cache, None
            return value

        def dispose_dependency_evidence(self):
            if self.cache is not None:
                self.cache.dispose()
                self.cache = None

    executor._archive = Archive()
    executor._archive_action = "stage_page"
    executor._archive_scope = (str(tmp_path.resolve()), DAY.isoformat(), "stage_page")
    error = RuntimeError("canceling statement due to statement timeout")
    error.pgcode = "57014"

    def fail(**kwargs):
        if mode == "deadline":
            clock[0] = 2.0
        elif mode == "stop":
            stopped[0] = True
        else:
            clock[0] = 0.5
        raise DBAPIError("SELECT fixture", {}, error)

    monkeypatch.setattr(executor, "_execute_step", fail)
    result = executor.run(
        policy=CanonicalFactRetentionPolicy(
            execution_enabled=True, max_run_seconds=1, max_steps_per_run=1,
        ),
        storage_root=tmp_path, execute=True, cancelled=lambda: stopped[0],
    )
    assert result["stop_reason"] == expected_stop
    if mode == "early_sql_cancel":
        assert result["failure_count"] == 1
    if expected_retained:
        assert executor._retained_checkpoint_evidence is cache and disposed == []
        executor._dispose_archive(reason="test_cleanup")
    else:
        assert executor._retained_checkpoint_evidence is None and disposed == [cache]


@pytest.mark.parametrize("seconds", [1, 10, 60])
def test_final_handoff_policy_reaches_reclaimer_without_expanding_statement_bound(tmp_path, monkeypatch, seconds):
    executor, _ = _executor([])
    executor.repository.database = object()
    seen = []
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)
    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository",
                        lambda **kwargs: SimpleNamespace(**kwargs))

    class Reclaimer:
        def __init__(self, **kwargs):
            seen.append(kwargs)

        def reclaim_partition(self, day, **kwargs):
            assert day == DAY and kwargs["execute"] is True
            return {"status": "partition_reclaimed"}

    monkeypatch.setattr(module, "PostgresCanonicalFactReclamationRepository", Reclaimer)
    policy = CanonicalFactRetentionPolicy(max_handoff_seconds=seconds,
                                          pinned_ranges_statement_timeout_ms=4321)
    executor._execute_step(item=_item("reclaim_partition"), policy=policy,
        storage_root=tmp_path, check_budget=lambda: None, remaining_seconds=600)
    assert seen[0]["enabled"] is True
    assert seen[0]["limits"].max_handoff_seconds == seconds
    assert seen[0]["limits"].statement_timeout_ms == 1000
    assert seen[0]["limits"].pinned_ranges_statement_timeout_ms == 4321
    assert seen[0]["limits"].count_statement_timeout_ms == 60_000


@pytest.mark.parametrize("execution,pinned,remaining,expected", [
    (5000, 4321, 10, 4321),
    (3000, 5000, 10, 3000),
    (5000, 5000, 2, 2000),
])
def test_pinned_range_timeout_composes_separate_query_execution_and_run_bounds(
    tmp_path, monkeypatch, execution, pinned, remaining, expected,
):
    executor, _ = _executor([])
    executor.repository.database = object()
    actual_reclaimer = module.PostgresCanonicalFactReclamationRepository
    seen = {}
    monkeypatch.setattr(executor, "_require_archive", lambda **_: None)

    class Archive(SimpleNamespace):
        def _check_budget(self):
            self.check_budget()

    monkeypatch.setattr(module, "PostgresCanonicalFactArchiveRepository",
                        lambda **kwargs: Archive(**kwargs))

    class Reclaimer:
        def __init__(self, **kwargs):
            self.inner = actual_reclaimer(**kwargs)
            seen["limits"] = kwargs["limits"]

        def reclaim_partition(self, *_args, **_kwargs):
            seen["effective"] = self.inner._pinned_ranges_timeout_ms()
            return {"status": "partition_reclaimed"}

    monkeypatch.setattr(module, "PostgresCanonicalFactReclamationRepository", Reclaimer)
    policy = CanonicalFactRetentionPolicy(
        execution_statement_timeout_ms=execution,
        pinned_ranges_statement_timeout_ms=pinned,
    )
    executor._execute_step(item=_item("reclaim_partition"), policy=policy,
        storage_root=tmp_path, check_budget=lambda: None, remaining_seconds=remaining)
    assert seen["limits"].statement_timeout_ms == 1000
    assert seen["limits"].pinned_ranges_statement_timeout_ms == expected
    assert seen["effective"] == expected


def test_progress_observer_reports_existing_boundaries_without_owning_execution(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item("reclaim_partition")])])
    monkeypatch.setattr(executor, "_execute_step",
                        lambda **_: {"status": "partition_reclaimed", "reclaimed_bytes": 7})
    reports = []
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
                          storage_root=tmp_path, execute=True, progress=reports.append)
    assert result["outcomes"][0]["reclaimed_bytes"] == 7
    assert [item["stage"] for item in reports] == ["planning", "executing", "step_finished", "finished"]
    assert reports[1]["storage_day"] == DAY.isoformat()
    assert reports[2]["status"] == "partition_reclaimed"
    assert reports[-1]["completed_steps"] == 1


def test_progress_observer_failure_cannot_change_retention_semantics(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([_item()])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "page_acknowledged"})
    result = executor.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1),
                          storage_root=tmp_path, execute=True,
                          progress=lambda _: (_ for _ in ()).throw(RuntimeError("observer failed")))
    assert result["failure_count"] == 0
    assert result["outcomes"][0]["status"] == "page_acknowledged"


@pytest.mark.parametrize("hot_pressure", [False, True])
@pytest.mark.parametrize("oldest_also_due", [False, True])
def test_due_younger_cold_retirement_retry_resumes_oldest_verification(
        tmp_path, monkeypatch, hot_pressure, oldest_also_due):
    from tests.test_market_data.test_fact_retention_plan import _filesystem, _inventory, _row

    oldest = _row(age=33, state="sealed", archived_rows=2, page_count=2)
    younger = _row(age=32, state="verified")
    oldest_day, younger_day = oldest["storage_day"], younger["storage_day"]
    header_days = [oldest_day, younger_day]
    cursors = []

    def plan(*, after_storage_day, policy, **_):
        cursors.append(after_storage_day)
        rows = [row for row in (oldest, younger) if row["storage_day"] in header_days
                and (after_storage_day is None or row["storage_day"] > after_storage_day)]
        return module.canonical_fact_retention_repository._build_plan(
            policy=policy, filesystem=_filesystem(),
            inventory={**_inventory(rows), "cold_layout": True,
                       "oldest_header_day": header_days[0], "legacy_header_present": False},
        )

    executor = CanonicalFactRetentionExecutor(repository=SimpleNamespace(plan=plan, database=object()))
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, max_steps_per_run=1,
        hot_payload_budget_bytes=1 if hot_pressure else None,
    )
    clock = [1000.0]
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda *args, **kwargs: None)
    executor._schedule_retry(day=younger_day, reason="previous_out_of_order_attempt",
                             policy=policy, now=0.0)
    if oldest_also_due:
        executor._schedule_retry(day=oldest_day, reason="partition_followthrough",
                                 policy=policy, now=1.0, count_attempt=False)

    def step(**kwargs):
        action = kwargs["item"]
        assert action["storage_day"] == header_days[0].isoformat()
        if action["action"] == "verify_page":
            oldest.update(verified_page_count=2)
            return {"status": "page_verified"}
        if action["action"] == "verify_partition":
            oldest.update(state="verified")
            return {"status": "partition_verified"}
        assert action["action"] == "reclaim_partition"
        header_days.pop(0)
        return {"status": "partition_reclaimed"}

    monkeypatch.setattr(executor, "_execute_step", step)
    for status in ("page_verified", "partition_verified", "partition_reclaimed", "partition_reclaimed"):
        result = executor.run(policy=policy, storage_root=tmp_path, execute=True)
        assert [outcome["status"] for outcome in result["outcomes"]] == [status]
        if status == "page_verified":
            assert cursors == [oldest_day, oldest_day - timedelta(days=1)]
            retries = {row["storage_day"]: row for row in result["retry_schedule"]}
            assert retries[younger_day.isoformat()]["attempt_count"] == 1
        clock[0] += 1000.0
    assert header_days == []


def test_only_progressing_hidden_page_resumes_on_next_normal_tick(tmp_path, monkeypatch):
    executor, calls = _executor([_plan([_item("reclaim_partition")])])
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_steps_per_run=1)
    monkeypatch.setattr(module, "monotonic", lambda: 100.0)
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "cold_page_admitted"})
    first = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert first["retry_schedule"][0]["next_eligible_in_seconds"] == 0

    def fail(**kwargs):
        raise RuntimeError("cold integrity failure")

    monkeypatch.setattr(executor, "_execute_step", fail)
    second = executor.run(policy=policy, storage_root=tmp_path, execute=True)
    assert calls[-1]["after_storage_day"] == DAY - timedelta(days=1)
    assert second["failure_count"] == 1
    assert second["retry_schedule"][0]["next_eligible_in_seconds"] == policy.max_run_seconds


def test_selected_book_progress_does_not_claim_whole_day_success(tmp_path, monkeypatch):
    executor, _ = _executor([_plan([{**_item("verify_partition"), "page_count": 0}])])
    monkeypatch.setattr(executor, "_execute_step", lambda **_: {"status": "book_segments_published", "segments": 64})
    result = executor.run_selected(policy=CanonicalFactRetentionPolicy(execution_enabled=True),
                                   storage_root=tmp_path, storage_day=DAY, expected_action="verify_partition",
                                   execute=True)
    assert result["status"] == "deferred"
    assert result["failure_count"] == 0
    assert result["prerequisite_commit_count"] == 64


def _scoped_pages(monkeypatch, item):
    plans = [dict(_plan([item]), cold_layout=True)]
    worker, plans_seen = _executor(plans)
    worker.use_saved_history_policy = True
    worker.repository.database = object()
    monkeypatch.setattr(module, "saved_canonical_policy", lambda db, **kw: (kw["policy"], {"revision": 1}))
    monkeypatch.setattr(module, "prune_oldest_retired_identities", lambda db, **kw: None)
    return worker, plans_seen


def test_between_pages_charges_turn_to_original_wall_and_leaves_next_statement(tmp_path, monkeypatch):
    item = dict(_item(), archived_rows=0, expected_rows=12)
    worker, plans_seen = _scoped_pages(monkeypatch, item)
    clock = [0]
    remaining = []
    turns = []
    monkeypatch.setattr(module, "monotonic", lambda: clock[0])

    def commit(**kw):
        remaining.append(kw["remaining_seconds"]())
        clock[0] += [465, 60, 10, 4][len(remaining) - 1]
        return {"status": "page_acknowledged", "row_count": 1}

    def turn(plan, witness):
        assert plan["cold_layout"] and witness == {"revision": 1}
        turns.append((len(plans_seen), clock[0]))
        # At exactly 135 seconds left there is capacity for one 60s turn,
        # a fresh 15s plan and one full 60s statement.
        clock[0] += 60

    monkeypatch.setattr(worker, "_execute_step", commit)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600,
        max_plan_seconds=15, execution_statement_timeout_ms=60_000, max_steps_per_run=4)
    result = worker.run(policy=policy, storage_root=tmp_path, execute=True, _between_pages=turn)
    assert turns == [(1, 465)] and remaining == [600, 75, 15, 5]
    assert result["elapsed_seconds"] == 599 and result["stop_reason"] == "step_budget"
    assert len(plans_seen) == len(result["outcomes"]) == 4


@pytest.mark.parametrize("status,final", [
    ("page_verified", False), ("cold_page_admitted", False),
    ("page_verified", True), ("cold_page_admitted", True),
    ("book_segments_published", True), ("partition_sealed", True),
])
def test_only_partial_verification_and_staging_share_the_visit(tmp_path, monkeypatch, status, final):
    action = {"page_verified": "verify_page", "partition_sealed": "seal_partition"}.get(status, "verify_partition")
    item = dict(_item(action), page_count=2, verified_page_count=int(final))
    worker, plans_seen = _scoped_pages(monkeypatch, item)
    turns = []
    monkeypatch.setattr(worker, "_execute_step", lambda **kw: dict(status=status, last_hidden_page=final))
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=2)
    result = worker.run(policy=policy, storage_root=tmp_path, execute=True,
        _between_pages=lambda *a: turns.append(len(plans_seen)))
    assert turns == ([] if final else [1])
    if final and status in {"cold_page_admitted", "page_verified"}:
        assert len(plans_seen) == 1 and result["retry_schedule"][0]["reason"] == "whole_day_ready"


def test_stop_between_pages_keeps_committed_authority(tmp_path, monkeypatch):
    worker, plans_seen = _scoped_pages(monkeypatch, dict(_item(), archived_rows=0, expected_rows=4))
    monkeypatch.setattr(worker, "_execute_step", lambda **kw: dict(status="page_acknowledged", row_count=1))
    turns = []
    result = worker.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600),
        storage_root=tmp_path, execute=True, cancelled=lambda: bool(turns),
        _between_pages=lambda *a: turns.append(len(plans_seen)))
    assert len(plans_seen) == 1 and turns == [1]
    assert len(result["outcomes"]) == 1 and result["outcomes"][0]["status"] == "page_acknowledged"
    assert result["failure_count"] == 0 and result["stop_reason"] == "stop_requested"


@pytest.mark.parametrize("error,status", [
    (RuntimeError("fault"), "failed"),
    (module.MarketStorageLifecycleBusyError("busy"), "deferred"),
])
def test_prior_failure_or_deferral_preserves_retry_and_precludes_delivery(tmp_path, monkeypatch, error, status):
    worker, _ = _scoped_pages(monkeypatch, dict(_item(), archived_rows=0, expected_rows=4))
    next_day = DAY + timedelta(days=1)

    def plan(**kw):
        day = DAY if kw["after_storage_day"] is None else next_day
        return dict(_plan([dict(_item(day=day), archived_rows=0, expected_rows=4)]), cold_layout=True)

    def step(**kw):
        if kw["item"]["storage_day"] == DAY.isoformat():
            raise error
        return dict(status="page_acknowledged", row_count=1)

    monkeypatch.setattr(worker.repository, "plan", plan)
    monkeypatch.setattr(worker, "_execute_step", step)
    result = worker.run(policy=CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600,
        max_steps_per_run=3), storage_root=tmp_path, execute=True,
        _between_pages=lambda *a: pytest.fail("service after a failed or deferred page"))
    assert [item["status"] for item in result["outcomes"]] == [status, "page_acknowledged", "page_acknowledged"]
    assert any(item["storage_day"] == DAY.isoformat() for item in result["retry_schedule"])


@pytest.mark.parametrize("miss", ["lifecycle_busy", "55P03", "57014"])
def test_cleanup_lock_miss_keeps_turn_and_next_cleanup_but_statement_timeout_yields(
    tmp_path, monkeypatch, miss,
):
    worker, _ = _scoped_pages(monkeypatch, dict(_item(), archived_rows=0, expected_rows=4))
    events = []

    def prune(db, **kw):
        events.append("cleanup")
        if len(events) > 1:
            return dict(status="cold_identity_pruned", storage_day=DAY.isoformat(), rows_removed=1, day_complete=True)
        if miss == "lifecycle_busy":
            raise module.MarketStorageLifecycleBusyError("cold_fact_identity_prune_lifecycle_busy")
        error = RuntimeError(miss)
        reason = "canceling statement due to statement timeout" if miss == "57014" else "could not obtain lock"
        error.orig = SimpleNamespace(pgcode=miss, diag=SimpleNamespace(message_primary=reason))
        raise error

    def page(**kw):
        events.append("page")
        return dict(status="page_acknowledged", row_count=1)

    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(worker, "_execute_step", page)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600, max_steps_per_run=2)
    result = worker.run(policy=policy, storage_root=tmp_path, execute=True,
                        _between_pages=lambda *a: events.append("turn"))
    assert events == (["cleanup", "page", "page"] if miss == "57014" else ["cleanup", "page", "turn", "cleanup"])
    assert result["failure_count"] == 0


@pytest.mark.parametrize("retry", [
    "larger", "probe", "empty", "positive", "busy", "55P03", "confirm", "delete", "fence",
])
def test_committed_pages_keep_turns_after_prelock_timeout_unless_retry_times_out_past_probe(tmp_path, monkeypatch, retry):
    from sqlalchemy.exc import OperationalError

    from portal.backend.service.storage.repos.cold_retirement import _FIRST_REMAINING_ID, _prune_candidates

    worker, _ = _scoped_pages(monkeypatch, dict(_item(), archived_rows=0, expected_rows=10))
    events = []
    success = retry in ("empty", "positive")
    worker._prune_rows = 2 if retry == "larger" else 1

    def timeout(statement, params):
        cause = RuntimeError()
        cause.pgcode = "57014"
        cause.diag = SimpleNamespace(message_primary="canceling statement due to statement timeout")
        raise OperationalError(str(statement), params, cause)

    def prune(db, *, max_rows, deadline):
        events.append("probe")
        assert max_rows == worker._prune_rows and len(events) <= 2
        if len(events) == 1 or retry == "probe":
            _prune_candidates(SimpleNamespace(execute=timeout), DAY, max_rows)
        if retry == "busy":
            raise module.MarketStorageLifecycleBusyError("cold_fact_identity_prune_lifecycle_busy")
        if retry == "55P03":
            cause = RuntimeError("lock unavailable")
            cause.pgcode = "55P03"
            raise OperationalError("SELECT locked", {}, cause)
        if success:
            return dict(status="cold_identity_pruned", storage_day=DAY.isoformat(),
                        rows_removed=int(retry == "positive"), day_complete=retry == "empty")
        timeout({"confirm": _FIRST_REMAINING_ID, "delete": "DELETE FROM market.fact_identities",
                 "fence": "SELECT pg_try_advisory_xact_lock(1)"}[retry], {})

    def page(**kwargs):
        events.append("page")
        return {"status": "page_acknowledged", "row_count": 1}

    monkeypatch.setattr(module, "prune_oldest_retired_identities", prune)
    monkeypatch.setattr(worker, "_execute_step", page)
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, max_run_seconds=600,
                                         max_steps_per_run=3 + int(success))
    result = worker.run(policy=policy, storage_root=tmp_path, execute=True,
                        _between_pages=lambda *args: events.append("turn"))
    attempts = 1 if retry == "larger" else 2
    expected = ["page"] * 3 if retry in ("confirm", "delete", "fence") else ["page", "turn", "page", "turn", "page"]
    assert events == ["probe"] * attempts + expected
    assert worker._prune_rows == 1 and result["failure_count"] == 0
