from __future__ import annotations

from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
import json
from types import SimpleNamespace

import pytest

from core.market_storage_lifecycle import MarketStorageLifecyclePolicy
from portal.backend.service.market.market_storage_lifecycle import (
    MarketStorageLifecycleService,
)


@pytest.mark.parametrize("kind", ["raw_manifest", "book_checkpoint"])
def test_hot_backlog_uses_only_the_target_records_actual_scope(kind):
    from portal.backend.service.storage.repos.market_lifecycle import PostgresMarketStorageLifecycleRepository
    calls = []
    target = {"session_id": "session-a"}
    if kind == "raw_manifest":
        target["definition_id"] = "definition-a"
    class Session:
        def execute(self, statement, params):
            calls.append((str(statement), params))
            return SimpleNamespace(mappings=lambda: SimpleNamespace(one_or_none=lambda: target), scalar_one=lambda: True)
    assert PostgresMarketStorageLifecycleRepository.canonical_backlog_present(Session(), target_kind=kind, target_id="target")
    query, params = calls[1]
    assert json.loads(params["l2"]) == {"_qt_l2_evidence": target}
    assert json.loads(params["bbo"]) == {"_qt_bbo_evidence": {"source_position": target}}
    assert ("coverage.definition_id=:definition_id" in query) is (kind == "raw_manifest")
    if kind == "book_checkpoint":
        assert "definition_id" not in calls[0][0]
        assert "definition_id" not in params
        assert json.loads(params["collector"]) == {"stream_session_id": "session-a"}


class _LifecycleRepository:
    def __init__(self) -> None:
        self.lock_entered = False

    def list_compaction_manifests(self, **_kwargs):
        base = datetime(2026, 8, 1, 12, 0, tzinfo=UTC)
        return [
            {
                "id": f"manifest-{ordinal}",
                "definition_id": "definition-a",
                "session_id": "session-a",
                "connection_epoch": 3,
                "first_receive_ordinal": ordinal,
                "last_receive_ordinal": ordinal,
                "first_received_at": base + timedelta(seconds=ordinal),
                "last_received_at": base + timedelta(seconds=ordinal),
                "object_key": f"raw/{ordinal}.parquet",
                "object_sha256": str(ordinal) * 64,
                "byte_count": 1024,
                "record_count": 1,
            }
            for ordinal in (1, 2)
        ]

    def operation_completed(self, **_kwargs):
        return False

    def list_archive_expiration_candidates(self, **_kwargs):
        effective = datetime(2025, 1, 1, tzinfo=UTC)
        return [
            {
                "target_id": "manifest-unpinned",
                "target_kind": "raw_manifest",
                "object_key": "raw/unpinned.parquet",
                "object_sha256": "a" * 64,
                "byte_count": 4096,
                "effective_at": effective,
                "channels": ["market_trades"],
                "replacement_manifest_id": None,
                "compacted_at": None,
                "explicit_pin_count": 0,
                "dataset_pin_count": 0,
            },
            {
                "target_id": "manifest-pinned",
                "target_kind": "raw_manifest",
                "object_key": "raw/pinned.parquet",
                "object_sha256": "b" * 64,
                "byte_count": 8192,
                "effective_at": effective,
                "channels": ["level2"],
                "replacement_manifest_id": None,
                "compacted_at": None,
                "explicit_pin_count": 1,
                "dataset_pin_count": 2,
            },
        ]

    @contextmanager
    def lifecycle_lock(self, **_kwargs):
        self.lock_entered = True
        yield


class _PinnedDuringExecutionRepository(_LifecycleRepository):
    def __init__(self) -> None:
        super().__init__()
        self.events: list[dict] = []

    def archive_target_status(self, **_kwargs):
        return {
            "expired": False,
            "pinned": True,
            "explicit_pin_count": 1,
            "dataset_pin_count": 0,
        }

    def append_event(self, **kwargs):
        self.events.append(dict(kwargs))

    @contextmanager
    def archive_expiration_lock(self, **_kwargs):
        yield


def _service(repository: _LifecycleRepository) -> MarketStorageLifecycleService:
    return MarketStorageLifecycleService(
        lifecycle_repository=repository,
        market_repository=object(),
        canonical_repository=SimpleNamespace(plan=lambda **_: {"actions": [], "execution_available": False}),
    )


def test_lifecycle_plan_is_bounded_stable_and_pin_aware() -> None:
    repository = _LifecycleRepository()
    policy = MarketStorageLifecyclePolicy()

    plan = _service(repository).plan(
        policy=policy,
        now=datetime(2026, 8, 5, tzinfo=UTC),
    )

    assert plan["summary"]["archive_compaction_count"] == 1
    compaction = plan["archive_compactions"][0]
    assert compaction["source_manifest_ids"] == ["manifest-1", "manifest-2"]
    assert compaction["target_id"].startswith("rams_")
    assert len(compaction["target_id"]) == 69
    assert "," not in compaction["target_id"]

    unpinned, pinned = plan["archive_expirations"]
    assert unpinned["eligible"] is True
    assert pinned["eligible"] is False
    assert pinned["blockers"] == [
        "explicit_retention_pin",
        "frozen_dataset_pin",
    ]
    assert plan["summary"]["estimated_reclaim_bytes"] == 4096


@pytest.mark.parametrize(
    ("observed_at", "minimum_age", "expected_count"),
    [
        ("2026-08-01T12:50:00+00:00", 15, 0),
        ("2026-08-01T13:14:59.999999+00:00", 15, 0),
        ("2026-08-01T13:15:00+00:00", 15, 1),
        ("2026-08-01T08:15:00-05:00", 15, 1),
        ("2026-08-01T13:15:00+00:00", 30, 0),
        ("2026-08-01T13:30:00+00:00", 30, 1),
        ("2026-08-01T12:59:59+00:00", 0, 0),
        ("2026-08-01T13:00:00+00:00", 0, 1),
    ],
)
def test_compaction_waits_for_hour_close_and_configured_age(
    observed_at, minimum_age, expected_count
):
    plan = _service(_LifecycleRepository()).plan(
        policy=MarketStorageLifecyclePolicy(compaction_min_age_minutes=minimum_age),
        now=datetime.fromisoformat(observed_at),
    )
    assert len(plan["archive_compactions"]) == expected_count


def test_compaction_defers_growing_hour_without_banning_later_replacements():
    repository = _LifecycleRepository()
    rows = repository.list_compaction_manifests()
    base = datetime(2026, 8, 1, 12, tzinfo=UTC)
    # A previous compaction plus a new small segment must not be rewritten
    # again while this receive-hour is still accumulating records.
    rows[0].update(id="previous-replacement", last_receive_ordinal=373,
                   record_count=373, last_received_at=base + timedelta(minutes=19))
    rows[1].update(first_receive_ordinal=374, last_receive_ordinal=434,
                   record_count=61, first_received_at=base + timedelta(minutes=20),
                   last_received_at=base + timedelta(minutes=25))
    cutoffs = []

    def eligible_rows(*, older_than):
        cutoffs.append(older_than)
        return [row for row in rows if row["last_received_at"] < older_than]

    repository.list_compaction_manifests = eligible_rows
    service = _service(repository)
    policy = MarketStorageLifecyclePolicy()
    assert service.plan(policy=policy, now=base + timedelta(minutes=50))[
        "archive_compactions"
    ] == []
    assert cutoffs[-1] == base + timedelta(minutes=35)

    ready = service.plan(policy=policy, now=base + timedelta(minutes=75))[
        "archive_compactions"
    ]
    assert len(ready) == 1
    assert ready[0]["source_manifest_ids"] == ["previous-replacement", "manifest-2"]
    assert ready[0]["source_record_count"] == 434

    # Delayed publication of an older segment may still require a later merge.
    # The eligibility delay must not make that history unreadable or ineligible.
    rows[:] = [dict(rows[0], id="completed-replacement", last_receive_ordinal=434,
                    record_count=434, last_received_at=base + timedelta(minutes=25)),
               dict(rows[1], id="delayed-segment", first_receive_ordinal=435,
                    last_receive_ordinal=435, record_count=1,
                    first_received_at=base + timedelta(minutes=59),
                    last_received_at=base + timedelta(minutes=59))]
    later = service.plan(policy=policy, now=base + timedelta(minutes=80))[
        "archive_compactions"
    ]
    assert len(later) == 1
    assert later[0]["source_manifest_ids"] == ["completed-replacement", "delayed-segment"]
    assert later[0]["source_record_count"] == 435
    assert later[0]["operation_id"] != ready[0]["operation_id"]


def test_lifecycle_run_is_dry_by_default_and_never_takes_mutation_lock() -> None:
    repository = _LifecycleRepository()
    policy = MarketStorageLifecyclePolicy()

    result = _service(repository).run(policy=policy)

    assert result["status"] == "dry_run"
    assert result["outcomes"] == []
    assert repository.lock_entered is False


def test_lifecycle_execution_requires_explicit_policy_gate() -> None:
    repository = _LifecycleRepository()
    with pytest.raises(ValueError, match="execution_not_enabled"):
        _service(repository).run(
            policy=MarketStorageLifecyclePolicy(execution_enabled=False),
            execute=True,
        )
    assert repository.lock_entered is False


def test_lifecycle_dry_run_passes_requested_storage_root_to_canonical_plan(tmp_path):
    observed = {}
    service = _service(_LifecycleRepository())

    def plan(**kwargs):
        observed.update(kwargs)
        return {"actions": [], "execution_available": False}

    service.canonical_repository = SimpleNamespace(plan=plan)
    policy = MarketStorageLifecyclePolicy()
    result = service.run(policy=policy, storage_root=tmp_path)
    assert observed["policy"] is policy.canonical_retention
    assert observed["storage_root"] == tmp_path
    assert result["plan"]["canonical_retention"]["execution_available"] is False


def test_canonical_inventory_never_runs_inside_raw_exclusive_fence(tmp_path):
    repository = _LifecycleRepository()
    service = _service(repository)
    repository.list_compaction_manifests = lambda **_: []
    repository.list_archive_expiration_candidates = lambda **_: []

    def plan(**_kwargs):
        assert repository.lock_entered is False
        return {"actions": [], "execution_available": False}

    service.canonical_repository = SimpleNamespace(plan=plan)
    result = service.run(policy=MarketStorageLifecyclePolicy(execution_enabled=True),
                         execute=True, storage_root=tmp_path)
    assert result["status"] == "completed" and result["outcomes"] == []
    assert repository.lock_entered is True


def test_canonical_execution_runs_after_raw_exclusive_fence_is_released(tmp_path):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from contextlib import contextmanager
    repository = _LifecycleRepository()
    service = _service(repository)
    repository.list_compaction_manifests = lambda **_: []
    repository.list_archive_expiration_candidates = lambda **_: []

    @contextmanager
    def lock(**_):
        repository.lock_entered = True
        try:
            yield
        finally:
            repository.lock_entered = False

    repository.lifecycle_lock = lock
    observed = []

    def execute(**kwargs):
        assert not repository.lock_entered
        observed.append(kwargs)
        return {"outcomes": [{"status": "partition_reclaimed", "reclaimed_bytes": 4096}]}

    service.canonical_executor = SimpleNamespace(run=execute)
    policy = MarketStorageLifecyclePolicy(execution_enabled=True,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True))
    result = service.run(policy=policy, execute=True, storage_root=tmp_path)
    assert observed[0]["execute"] is True and result["outcomes"][0]["reclaimed_bytes"] == 4096


@pytest.mark.parametrize("canonical_failed", [False, True])
def test_raw_admission_busy_defers_without_planning_or_mutation_and_runs_canonical(
    tmp_path, monkeypatch, canonical_failed,
):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.market import market_storage_lifecycle as module
    from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError

    repository = _LifecycleRepository()
    service = _service(repository)

    @contextmanager
    def busy(**_kwargs):
        raise MarketStorageLifecycleBusyError("raw admission busy")
        yield

    def raw_forbidden(*_args, **_kwargs):
        pytest.fail("Raw planning, object admission and mutation require the exclusive fence")

    repository.lifecycle_lock = busy
    repository.list_compaction_manifests = raw_forbidden
    repository.list_archive_expiration_candidates = raw_forbidden
    monkeypatch.setattr(module, "FilesystemRawArchiveObjectStore", raw_forbidden)
    for name in ("_execute_compaction", "_execute_archive_expiration",
                 "_execute_chunk_compression", "_execute_chunk_expiration"):
        monkeypatch.setattr(service, name, raw_forbidden)
    calls = []
    canonical_outcome = {"action": "stage_page", "status": "failed" if canonical_failed else "page_acknowledged"}

    def canonical(**kwargs):
        assert not repository.lock_entered
        calls.append(kwargs)
        return {"status": "degraded" if canonical_failed else "completed",
                "outcomes": [canonical_outcome], "failure_count": int(canonical_failed)}

    service.canonical_executor = SimpleNamespace(run=canonical)
    policy = MarketStorageLifecyclePolicy(execution_enabled=True,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True))
    turn = object()
    result = service.run(policy=policy, execute=True, storage_root=tmp_path, _between_pages=turn)
    assert len(calls) == 1 and calls[0]["policy"] is policy.canonical_retention
    # The canonical executor decides whether a page actually earned a turn.
    assert calls[0].get("_between_pages") is turn
    assert calls[0]["execute"] is True and calls[0]["storage_root"] == tmp_path
    assert result["status"] == ("degraded" if canonical_failed else "deferred")
    assert result["failure_count"] == int(canonical_failed)
    assert result["plan"]["policy"] == policy.to_dict()
    assert result["plan"]["raw_phase"] == {
        "status": "deferred", "reason": "lifecycle_busy", "applied_action_count": 0,
    }
    assert result["plan"]["archive_compactions"] == result["plan"]["archive_expirations"] == []
    assert result["outcomes"] == [
        {"action": "raw_lifecycle_admission", "status": "deferred", "reason": "lifecycle_busy"},
        canonical_outcome,
    ]


def test_raw_admission_busy_keeps_disabled_canonical_executor_disabled(tmp_path):
    from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError

    repository = _LifecycleRepository()
    service = _service(repository)

    @contextmanager
    def busy(**_kwargs):
        raise MarketStorageLifecycleBusyError("raw admission busy")
        yield

    repository.lifecycle_lock = busy
    service.canonical_executor = SimpleNamespace(run=lambda **_: pytest.fail("Canonical execution is disabled"))
    result = service.run(policy=MarketStorageLifecyclePolicy(execution_enabled=True), execute=True, storage_root=tmp_path)
    assert result["status"] == "deferred" and result["failure_count"] == 0
    assert result["canonical_retention"]["status"] == "disabled"


@pytest.mark.parametrize("failure_type", [RuntimeError, ValueError])
def test_raw_admission_unrelated_errors_still_propagate(tmp_path, failure_type):
    repository = _LifecycleRepository()
    service = _service(repository)
    failure = failure_type("admission failed")

    @contextmanager
    def broken(**_kwargs):
        raise failure
        yield

    repository.lifecycle_lock = broken
    service.canonical_executor = SimpleNamespace(run=lambda **_: pytest.fail("Admission failed"))
    with pytest.raises(failure_type) as caught:
        service.run(policy=MarketStorageLifecyclePolicy(execution_enabled=True), execute=True, storage_root=tmp_path)
    assert caught.value is failure


@pytest.mark.parametrize("failure_stage", ["planning", "second_action", "unlock"])
def test_raw_busy_after_admission_still_propagates_even_after_an_applied_action(
    tmp_path, monkeypatch, failure_stage,
):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.market import market_storage_lifecycle as module
    from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError

    repository = _LifecycleRepository()
    service = _service(repository)
    failure = MarketStorageLifecycleBusyError("busy after admission")

    @contextmanager
    def lock(**_kwargs):
        repository.lock_entered = True
        try:
            yield
        finally:
            repository.lock_entered = False
            if failure_stage == "unlock":
                raise failure

    repository.lifecycle_lock = lock
    applied = []

    def plan(**_kwargs):
        assert repository.lock_entered
        if failure_stage == "planning":
            raise failure
        return {"planning_failures": [], "archive_compactions":
                [{"eligible": True, "ordinal": n} for n in (1, 2)] if failure_stage == "second_action" else [],
                "archive_expirations": [], "chunk_compressions": [], "chunk_expirations": []}

    def compaction(*, item, store):
        assert repository.lock_entered
        if item["ordinal"] == 2:
            raise failure
        applied.append(item["ordinal"])
        return {"status": "completed"}

    service._assemble_plan = plan
    service._execute_compaction = compaction
    monkeypatch.setattr(module, "FilesystemRawArchiveObjectStore", lambda _: object())
    service.canonical_executor = SimpleNamespace(run=lambda **_: pytest.fail("Raw phase failed"))
    policy = MarketStorageLifecyclePolicy(execution_enabled=True,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True))
    with pytest.raises(MarketStorageLifecycleBusyError) as caught:
        service.run(policy=policy, execute=True, storage_root=tmp_path)
    assert caught.value is failure and not repository.lock_entered
    assert applied == ([1] if failure_stage == "second_action" else [])


@pytest.mark.parametrize("raw_busy", [False, True])
def test_canonical_busy_is_not_treated_as_raw_admission_busy(tmp_path, raw_busy):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError

    repository = _LifecycleRepository()
    service = _service(repository)
    repository.list_compaction_manifests = lambda **_: []
    repository.list_archive_expiration_candidates = lambda **_: []

    @contextmanager
    def lock(**_kwargs):
        if raw_busy:
            raise MarketStorageLifecycleBusyError("raw admission busy")
        repository.lock_entered = True
        try:
            yield
        finally:
            repository.lock_entered = False

    failure = MarketStorageLifecycleBusyError("canonical busy")

    def canonical(**_kwargs):
        assert not repository.lock_entered
        raise failure

    repository.lifecycle_lock = lock
    service.canonical_executor = SimpleNamespace(run=canonical)
    policy = MarketStorageLifecyclePolicy(execution_enabled=True,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True))
    with pytest.raises(MarketStorageLifecycleBusyError) as caught:
        service.run(policy=policy, execute=True, storage_root=tmp_path)
    assert caught.value is failure


def test_exact_canonical_action_invokes_only_selected_canonical_executor(tmp_path):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy

    repository = _LifecycleRepository()
    service = _service(repository)
    repository.list_compaction_manifests = lambda **_: pytest.fail("no raw planning")
    repository.list_archive_expiration_candidates = lambda **_: pytest.fail("no raw planning")
    observed = []

    def execute(**kwargs):
        observed.append(kwargs)
        return {"schema_version": "market.canonical_retention_selected_run.v1",
                "status": "completed", "outcomes": [{"status": "page_acknowledged"}],
                "failure_count": 0}

    service.canonical_executor = SimpleNamespace(run_selected=execute)
    policy = MarketStorageLifecyclePolicy(
        execution_enabled=True,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True),
    )
    day = date(2026, 9, 3)
    result = service.run_canonical_action(
        policy=policy, storage_root=tmp_path, storage_day=day,
        expected_action="stage_page", execute=True,
    )
    assert result["outcomes"] == [{"status": "page_acknowledged"}]
    assert observed == [{
        "policy": policy.canonical_retention,
        "storage_root": tmp_path,
        "storage_day": day,
        "expected_action": "stage_page",
        "execute": True,
        "cancelled": None,
        "progress": None,
        "verification_pages": None,
    }]


def test_archive_expiration_rechecks_new_retention_pin_before_deletion() -> None:
    repository = _PinnedDuringExecutionRepository()
    item = {
        "operation_id": "operation-a",
        "target_kind": "raw_manifest",
        "target_id": "manifest-a",
        "cutoff_at": "2026-08-01T00:00:00+00:00",
        "reason": "retention elapsed",
        "object_key": "raw/a.parquet",
        "object_sha256": "a" * 64,
        "replacement_manifest_id": None,
    }

    outcome = _service(repository)._execute_archive_expiration(
        item=item,
        store=object(),
    )

    assert outcome == {
        "action": "archive_expire",
        "operation_id": "operation-a",
        "status": "skipped",
        "reason": "pinned",
    }
    assert len(repository.events) == 1
    assert repository.events[0]["event_type"] == "skipped"
    assert repository.events[0]["reason"] == "retention pin appeared after planning"


@pytest.mark.parametrize("backlog", [None, False])
def test_canonical_archive_hold_blocks_planning_without_user_or_dataset_pins(backlog):
    repository = _LifecycleRepository()
    rows = repository.list_archive_expiration_candidates()
    rows[0]["canonical_dependency_count"] = 1
    rows[0]["canonical_backlog_present"] = backlog
    repository.list_archive_expiration_candidates = lambda **_: rows
    plan = _service(repository).plan(policy=MarketStorageLifecyclePolicy(), now=datetime(2026, 8, 5, tzinfo=UTC))
    held = next(item for item in plan["archive_expirations"] if item["target_id"] == "manifest-unpinned")
    assert held["eligible"] is False
    assert held["blockers"] == ["canonical_archive_dependency"]


def test_unverified_backlog_without_a_canonical_hold_cannot_authorize_expiration():
    repository = _LifecycleRepository()
    rows = repository.list_archive_expiration_candidates()
    rows[0]["canonical_backlog_present"] = None
    repository.list_archive_expiration_candidates = lambda **_: rows
    with pytest.raises(RuntimeError, match="market_storage_lifecycle_backlog_unverified.*manifest-unpinned"):
        _service(repository).plan(policy=MarketStorageLifecyclePolicy(), now=datetime(2026, 8, 5, tzinfo=UTC))


@pytest.mark.parametrize("kind", ["raw_manifest", "book_checkpoint"])
@pytest.mark.parametrize("session_held", [False, True])
def test_unreferenced_object_counts_only_its_immutable_book_session_hold(kind, session_held):
    from portal.backend.service.storage.repos.market_lifecycle import PostgresMarketStorageLifecycleRepository
    statements = []

    def execute(statement, params):
        sql = str(statement)
        statements.append(sql)
        assert params.get("target_id", params.get("id")) == "object-id"
        return SimpleNamespace(scalar_one=lambda: 0 if len(statements) == 1 else session_held)

    count = PostgresMarketStorageLifecycleRepository.canonical_dependency_count(
        SimpleNamespace(execute=execute), target_kind=kind, target_id="object-id")
    assert count == int(session_held)
    assert len(statements) == 2
    assert "prefixes.definition_id=scope.definition_id" in statements[1]
    assert "prefixes.session_id=scope.session_id" in statements[1]
    assert "stream_definitions" not in statements[1]
    assert ("checkpoints.source_manifest_ids" in statements[1]) == (kind == "book_checkpoint")


def test_exact_canonical_holds_skip_the_extra_session_lookup():
    from portal.backend.service.storage.repos.market_lifecycle import PostgresMarketStorageLifecycleRepository
    statements = []

    def execute(statement, params):
        statements.append(str(statement))
        return SimpleNamespace(scalar_one=lambda: 2)

    assert PostgresMarketStorageLifecycleRepository.canonical_dependency_count(
        SimpleNamespace(execute=execute), target_kind="raw_manifest", target_id="held") == 2
    assert len(statements) == 1


def test_hot_canonical_backlog_blocks_raw_expiration_before_any_cold_hold_exists():
    repository = _LifecycleRepository()
    rows = repository.list_archive_expiration_candidates()
    rows[0]["canonical_backlog_present"] = True
    repository.list_archive_expiration_candidates = lambda **_: rows
    plan = _service(repository).plan(policy=MarketStorageLifecyclePolicy(), now=datetime(2026, 8, 5, tzinfo=UTC))
    held = next(item for item in plan["archive_expirations"] if item["target_id"] == "manifest-unpinned")
    assert held["eligible"] is False
    assert held["blockers"] == ["canonical_hot_backlog"]


def test_lifecycle_policy_rejects_unknown_or_unsafe_values() -> None:
    with pytest.raises(ValueError, match="unsupported fields=unknown"):
        MarketStorageLifecyclePolicy.from_mapping({"unknown": True})
    with pytest.raises(ValueError, match="interval_seconds must be >= 60"):
        MarketStorageLifecyclePolicy.from_mapping({"interval_seconds": 10})


def test_lifecycle_rejects_retired_legacy_fact_table_controls() -> None:
    for field_name in (
        "hot_compression_enabled",
        "hot_expiration_enabled",
        "raw_trade_hot_days",
        "raw_l2_hot_days",
        "derived_hot_days",
        "max_chunk_operations_per_run",
    ):
        with pytest.raises(ValueError, match=f"unsupported fields={field_name}"):
            MarketStorageLifecyclePolicy.from_mapping({field_name: 1})


@pytest.mark.parametrize("code,primary,limited", [
    ("57014", "canceling statement due to statement timeout", True),
    ("53400", "temporary file size exceeds temp_file_limit (16kB)", True),
    ("57014", "canceling statement due to user request", False),
    ("42501", "permission denied to set parameter temp_file_limit", False),
])
def test_archive_witness_limits_do_not_reclassify_cancellation_or_permissions(monkeypatch, code, primary, limited):
    from sqlalchemy.exc import DBAPIError
    from portal.backend.service.storage.repos import market_lifecycle
    original = RuntimeError(primary)
    original.pgcode = code
    original.diag = SimpleNamespace(message_primary=primary)
    failure = DBAPIError("query", {}, original)
    exited = []

    @contextmanager
    def session():
        try:
            yield SimpleNamespace(execute=lambda *_args, **_kwargs: None)
        finally:
            exited.append(True)

    monkeypatch.setattr(market_lifecycle, "db", SimpleNamespace(session=session))
    expected = market_lifecycle.MarketArchiveWitnessLimitExceeded if limited else DBAPIError
    with pytest.raises(expected) as caught:
        with market_lifecycle.PostgresMarketStorageLifecycleRepository()._archive_witness_session(operation="test-target"):
            raise failure
    assert exited == [True]
    if limited:
        assert "operation=test-target" in str(caught.value)
        assert caught.value.__cause__ is failure
    else:
        assert caught.value is failure


def test_expiration_query_limit_preserves_sources_and_does_not_starve_canonical_work(tmp_path):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.storage.repos.market_lifecycle import MarketArchiveWitnessLimitExceeded
    repository = _LifecycleRepository()
    service = _service(repository)

    def limited(**_kwargs):
        raise MarketArchiveWitnessLimitExceeded("test witness budget")

    @contextmanager
    def lock(**_kwargs):
        repository.lock_entered = True
        try:
            yield
        finally:
            repository.lock_entered = False

    repository.list_archive_expiration_candidates = limited
    repository.lifecycle_lock = lock
    calls = []

    def canonical(**kwargs):
        assert not repository.lock_entered
        assert "_between_pages" not in kwargs
        calls.append("canonical")
        return {"outcomes": [{"action": "stage_page", "status": "page_acknowledged"}]}

    service.canonical_executor = SimpleNamespace(run=canonical)
    service._execute_archive_expiration = lambda **_: pytest.fail("Unproven expiration must not execute")
    policy = MarketStorageLifecyclePolicy(execution_enabled=True, archive_compaction_enabled=False,
        canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True))
    with pytest.raises(MarketArchiveWitnessLimitExceeded):
        service.plan(policy=policy, storage_root=tmp_path)
    result = service.run(policy=policy, execute=True, storage_root=tmp_path, _between_pages=object())
    assert result["status"] == "degraded" and result["failure_count"] == 1
    assert result["plan"]["archive_expirations"] == []
    assert result["plan"]["planning_failures"] == [result["outcomes"][0]]
    assert result["outcomes"][0]["action"] == "archive_expiration_plan"
    assert result["outcomes"][1]["status"] == "page_acknowledged" and calls == ["canonical"]
