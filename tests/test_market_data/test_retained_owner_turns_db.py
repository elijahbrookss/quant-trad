"""Real supervisor and receipts in disposable PostgreSQL. No collector enrollment."""
from contextlib import nullcontext
from dataclasses import replace
from datetime import timedelta
from threading import Event
from time import monotonic, sleep
from types import SimpleNamespace

import pytest
from sqlalchemy import event, text

from portal.backend.db.storage_target_models import StoragePolicyRecord, StorageTargetRecord
from portal.backend.service.market.market_storage_lifecycle import (
    MarketStorageLifecycleService, MarketStorageLifecycleSupervisor,
)
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.service.storage.header_admission import lock_header_storage
from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository
from portal.backend.service.storage.repos import market_lifecycle
from portal.backend.service.storage_management import StorageConflict
from tests.test_market_data.test_book_quote_decision_db import _cut, _successor, quotes
from tests.test_market_data.test_fact_storage_tiers_db import _placement, storage
from tests.test_market_data.test_retained_response_db import _response_source
from tests.test_market_data.test_retained_step_db import _counts, _policy

pytestmark = pytest.mark.db


@pytest.fixture(autouse=True)
def lifecycle_database(storage, monkeypatch):
    monkeypatch.setattr(market_lifecycle, "db", storage.database)


def _supervisor(storage, root, settings, f):
    policy = settings.market_data_lifecycle
    policy = replace(policy, interval_seconds=60, archive_compaction_enabled=False, archive_expiration_enabled=False,
                     canonical_retention=replace(policy.canonical_retention, execution_statement_timeout_ms=60_000,
                                                 max_run_seconds=600))
    settings.market_data_lifecycle = policy
    repo = PostgresCanonicalFactRetentionRepository(database=storage.database)
    service = MarketStorageLifecycleService(canonical_repository=repo, use_saved_history_policy=True)
    return MarketStorageLifecycleSupervisor(policy=policy, service=service, storage_root=root,
                                            retained_definitions=(f.claim.definition_id,))


@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
def test_existing_owner_closes_due_second_before_first_successor(storage, tmp_path, monkeypatch, quotes):
    f = quotes
    old, initial = f.claim.session_id, _cut(f.spans[-1])
    _successor(storage, f, tmp_path, monkeypatch)
    assert not f.service.retain_book_quotes(session_id=old, storage_root=tmp_path,
                                            ordinal=1, decision=initial)["versions"]
    settings, _ = _policy(storage, tmp_path, monkeypatch)
    worker = _supervisor(storage, tmp_path, settings, f)
    results = []
    finished = Event()
    step = MarketStructureService.advance_book_quotes

    def observe(self, **kwargs):
        receipt = step(self, **kwargs)
        if receipt is not None:
            results.append(receipt)
            if len(results) == 2:
                finished.set()
        return receipt

    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", observe)
    worker.start()
    try:
        assert finished.wait(10), worker.snapshot()
    finally:
        worker.stop(timeout_seconds=5)
    assert worker.snapshot()["last_canonical_run"]["failure_count"] == 0
    assert results == [
        f.service.retain_book_quotes(session_id=old, storage_root=tmp_path, ordinal=2),
        f.service.retain_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path, ordinal=1)]
    assert [row["inserted"] for row in results] == [4, 4]


def test_interrupted_publication_leaves_no_claim_then_retries_busy_original(storage, tmp_path, monkeypatch):
    f, *_ = _response_source(storage, tmp_path, monkeypatch, ends=(4,), source_day=storage.today)
    settings, _ = _policy(storage, tmp_path, monkeypatch)
    worker = _supervisor(storage, tmp_path, settings, f)
    entering, proceed, blocked, denied, done = (Event() for _ in range(5))
    step = MarketStructureService.advance_book_quotes
    outputs = []
    waiters = []

    def observe(self, **kwargs):
        entering.set()
        assert proceed.wait(5)
        try:
            result = step(self, **kwargs)
        except StorageConflict as exc:
            if str(exc) == "storage_journal_busy":
                denied.set()
            raise
        if result is not None:
            outputs.append(result)
            done.set()
        return result

    def capture_pid(connection, cursor, sql, *args):
        if proceed.is_set() and "pg_advisory_xact_lock_shared" in sql:
            waiters.append(cursor.connection.get_backend_pid())
            blocked.set()

    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", observe)
    event.listen(storage.database._engine, "before_cursor_execute", capture_pid)
    worker.start()
    try:
        assert entering.wait(10), worker.snapshot()
        with market_lifecycle.market_storage_lifecycle_repository.lifecycle_lock(owner_id="isolated-expiry"):
            proceed.set()
            assert blocked.wait(3)
            with storage.database.session() as tx:
                deadline = monotonic() + 2
                while not tx.scalar(text("""
                    SELECT EXISTS(SELECT FROM pg_locks WHERE pid=:pid AND locktype='advisory' AND NOT granted)
                """), {"pid": waiters[0]}):
                    assert monotonic() < deadline
                    sleep(0.01)
            # Neither renewal nor shutdown can require the held lifecycle lock.
            f.repo.heartbeat(f.claim, lease_seconds=90)
            worker.stop(timeout_seconds=4)
            assert not worker.snapshot()["last_error"]
            assert _counts(storage) == (1, 0, 0, 0)
    finally:
        proceed.set()
        worker.stop(timeout_seconds=4)
        event.remove(storage.database._engine, "before_cursor_execute", capture_pid)

    entering.clear()
    proceed.clear()
    worker = _supervisor(storage, tmp_path, settings, f)
    worker.start()
    try:
        assert entering.wait(10), worker.snapshot()
        with storage.database.session() as tx:
            lock_header_storage(tx)
            proceed.set()
            assert denied.wait(5)
            assert _counts(storage) == (1, 0, 0, 0)
        assert done.wait(10), worker.snapshot()
    finally:
        proceed.set()
        worker.stop(timeout_seconds=4)
    assert not worker.snapshot()["last_error"]
    assert _counts(storage) == (1, 1, 1, 1)
    assert outputs == [f.service.retain_book_quotes(session_id=f.claim.session_id, ordinal=1, storage_root=tmp_path)]


@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
@pytest.mark.parametrize("change", ["pause", "reserve"])
def test_timer_requires_current_turn_admission_but_explicit_completion_is_preserved(
    storage, tmp_path, monkeypatch, quotes, change,
):
    f = quotes
    initial = _cut(f.spans[-1])
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    assert not f.service.retain_book_quotes(**owner, ordinal=1, decision=initial)["versions"]
    settings, saved = _policy(storage, tmp_path, monkeypatch)
    worker = _supervisor(storage, tmp_path, settings, f)
    run, admit = worker.run_once, worker._admit_retained_turn
    refused, errors = Event(), []

    def change_after_visit():
        result = run()
        assert result["canonical_retention"]["storage_policy"]["policy_hash"] == saved.fingerprint
        with storage.database.session() as tx:
            lock_header_storage(tx)
            if change == "pause":
                tx.get(StoragePolicyRecord, 1).policy = replace(saved, movement_enabled=False).to_dict()
            else:
                tx.get(StorageTargetRecord, "activation-fixture").reserved_bytes = 2**60
        return result

    def check(witness):
        try:
            admit(witness)
        except (StorageConflict, RuntimeError) as exc:
            errors.append(str(exc))
            refused.set()
            raise

    with monkeypatch.context() as patch:
        patch.setattr(worker, "run_once", change_after_visit)
        patch.setattr(worker, "_admit_retained_turn", check)
        patch.setattr(MarketStructureService, "advance_book_quotes",
                      lambda *a, **kw: pytest.fail("ineligible automatic timer"))
        worker.start()
        try:
            assert refused.wait(10), worker.snapshot()
        finally:
            worker.stop(timeout_seconds=4)
    assert ("history_policy_changed" if change == "pause" else "archive_free_reserve_reached") in errors[0]
    assert _counts(storage)[2:] == (1, 1)
    assert f.service.advance_book_quotes(**owner)["inserted"] == 4
    assert _counts(storage)[2:] == (2, 2)


def test_changed_policy_revision_fences_source_even_after_turn_admission(storage, tmp_path, monkeypatch):
    f, *_ = _response_source(storage, tmp_path, monkeypatch, ends=(4,), source_day=storage.today)
    settings, _ = _policy(storage, tmp_path, monkeypatch)
    worker = _supervisor(storage, tmp_path, settings, f)
    advance = MarketStructureService.advance_book_quotes
    refused = Event()

    def revise(self, **kwargs):
        with storage.database.session() as tx:
            lock_header_storage(tx)
            tx.get(StoragePolicyRecord, 1).revision += 1
        try:
            return advance(self, **kwargs)
        except StorageConflict as exc:
            assert "history_policy_changed" in str(exc)
            refused.set()
            raise

    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", revise)
    worker.start()
    try:
        assert refused.wait(10), worker.snapshot()
    finally:
        worker.stop(timeout_seconds=4)
    assert _counts(storage) == (1, 0, 0, 0)


@pytest.mark.parametrize("raw_busy", [False, True])
def test_committed_pages_and_delivery_alternate_inside_one_visit(storage, tmp_path, monkeypatch, raw_busy):
    f, *_ = _response_source(storage, tmp_path, monkeypatch, ends=(1, 4), source_day=storage.today)
    day = storage.today - timedelta(days=45)
    with monkeypatch.context() as patch:
        _placement(patch, day)
        facts = [replace(storage.fact, observation_key=f"ordinary-{i}",
                         observation_time=storage.fact.observation_time - timedelta(seconds=i)) for i in range(3)]
        assert storage.repo.ingest_facts(series_id=storage.series_id, source_id=storage.source_id,
                                         facts=facts).inserted_count == 3
    settings, _ = _policy(storage, tmp_path, monkeypatch)
    settings.storage = SimpleNamespace(history_cache_bytes=0)
    policy = settings.market_data_lifecycle
    settings.market_data_lifecycle = replace(
        policy, canonical_retention=replace(policy.canonical_retention, max_page_rows=1, max_steps_per_run=4))
    worker = _supervisor(storage, tmp_path, settings, f)
    advance, run = MarketStructureService.advance_book_quotes, worker.run_once
    pages, receipts, visits = [], [], []
    lifecycle = market_lifecycle.market_storage_lifecycle_repository

    def probe(self, **kwargs):
        assert worker.snapshot()["current_phase"]["name"] == "retained_delivery"
        # Without the competing reader, also prove this worker released the
        # exclusive raw fence. In both cases the page must already be visible.
        with nullcontext() if raw_busy else lifecycle.lifecycle_lock(owner_id="probe"):
            with storage.database.session() as tx:
                lock_header_storage(tx)
                pages.append(tx.scalar(text(
                    "SELECT sum(row_count) FROM market.fact_archive_manifests WHERE storage_day=:day"
                ), {"day": day}))
        receipt = advance(self, **kwargs)
        receipts.append(receipt)
        return receipt

    def visit():
        try:
            result = run()
            visits.append(result)
            return result
        finally:
            worker._stop.set()  # Exclude the ordinary idle interval.

    monkeypatch.setattr(worker, "run_once", visit)
    monkeypatch.setattr(MarketStructureService, "advance_book_quotes", probe)
    # A real independent reader prevents exclusive expiry but permits shared
    # source checks. Keep it until both page publication and delivery finish.
    with lifecycle.dataset_snapshot_session(database=storage.database) if raw_busy else nullcontext():
        worker.start()
        try:
            worker._thread.join(timeout=15)
            assert not worker._thread.is_alive(), worker.snapshot()
        finally:
            worker.stop(timeout_seconds=5)
    assert len(visits) == 1, worker.snapshot()
    if raw_busy:
        assert visits[0]["plan"]["raw_phase"] == {
            "status": "deferred", "reason": "lifecycle_busy", "applied_action_count": 0,
        }
    else:
        assert visits[0]["plan"]["raw_phase"] == {"status": "admitted"}
    assert not visits[0]["failure_count"], (visits[0]["canonical_retention"]["outcomes"], worker.snapshot()["last_error"])
    assert [row["status"] for row in visits[0]["canonical_retention"]["outcomes"]] == [
        "partition_sealed", "page_acknowledged", "page_acknowledged", "page_acknowledged"]
    assert pages == [1, 2]
    # Two immutable input pins, each paired with its completion receipt.
    assert _counts(storage) == (2, 2, 2, 2)
    assert receipts == [f.service.retain_book_quotes(
        session_id=f.claim.session_id, storage_root=tmp_path, ordinal=i) for i in (1, 2)]
