"""Real supervisor and receipts in disposable PostgreSQL. No collector enrollment."""
from dataclasses import replace
from threading import Event
from time import monotonic, sleep

import pytest
from sqlalchemy import event, text

from portal.backend.service.market.market_storage_lifecycle import (
    MarketStorageLifecycleService, MarketStorageLifecycleSupervisor,
)
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.service.storage.header_admission import lock_header_storage
from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository
from portal.backend.service.storage.repos import market_lifecycle
from portal.backend.service.storage_management import StorageConflict
from tests.test_market_data.test_book_quote_decision_db import _cut, _successor, quotes
from tests.test_market_data.test_fact_storage_tiers_db import storage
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
