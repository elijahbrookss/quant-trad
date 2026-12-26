"""A mixed or segment-only day transfers once, including its terminal controls."""
from datetime import timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, IntegrityError

from market_data.book_segments import event_id
from market_data.canonical_storage import record_from_storage_row
from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
from portal.backend.db.cold_retirement_schema import prepare_cold_dependency_bindings
from portal.backend.service.storage.repos import book_segments, market_data
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_storage_tiers_db import BASE, _ingest, _placement, storage
from tests.test_market_data.test_source_only_book_db import managed, _capture, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


def _check_reference(storage, identity):
    with storage.database.session() as session:
        session.execute(text("CREATE TEMP TABLE probe(fact_version_id text) ON COMMIT DROP"))
        session.execute(text("CREATE TRIGGER ref AFTER INSERT ON probe FOR EACH ROW "
                             "EXECUTE FUNCTION market.require_hot_or_cold_fact()"))
        session.execute(text("INSERT INTO probe VALUES(:id)"), {"id": identity})


def _prepare_day(storage, managed, tmp_path, monkeypatch, ordinary, *, split=False, capture=None, day=None):
    f = managed
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    day = day or storage.today - timedelta(days=16)
    _placement(monkeypatch, day)
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store,
                                                     read_cache_factory=lambda: None)
    monkeypatch.setattr(market_data, "canonical_fact_storage_repository", reader)
    if ordinary:
        _ingest(storage)
    if capture is not None:
        capture(f, tmp_path)
    else:
        if split:
            _capture(f, tmp_path, [SNAPSHOT])
            _capture(f, tmp_path, [UPDATE], ordinal=1)
        else:
            _capture(f, tmp_path, [SNAPSHOT, UPDATE])
        _capture(f, tmp_path, [(3, "heartbeats", 2, None, [])], ordinal=2 if split else 1, terminal=True)
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    original = f.service.replay_book_session(**scope)
    with storage.database.session() as session:
        identity = session.scalar(text("""
            SELECT control.system_identifier::text || '/' || db.oid::text
            FROM pg_control_system() AS control CROSS JOIN pg_database AS db
            WHERE db.datname=current_database()
        """))
        _configure_fixture_catalog(session.connection(), identity, f.store.root)
        prepare_cold_dependency_bindings(session.connection())
        session.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                        {"layout": COLD_HISTORY_LAYOUT_VERSION})
        keys = [r.fact_version_id for r in book_segments.session_records(session, session_id=f.claim.session_id)]
        if ordinary:
            keys.append(session.scalar(text("SELECT id FROM market.fact_identities LIMIT 1")))
        before = reader.read_rows_by_ids(session, keys)
    return day, reader, keys, before, original, scope


@pytest.mark.parametrize("ordinary", [True, False])
def test_day_owns_all_serving_formats_or_keeps_them_hot(storage, managed, tmp_path, monkeypatch, ordinary):
    f = managed
    day, reader, keys, before, original, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, ordinary)
    _check_reference(storage, keys[0])
    with pytest.raises(IntegrityError, match="book_position_missing"):
        _check_reference(storage, event_id(f.claim.session_id, 1, 3, 0))
    archive = PostgresCanonicalFactArchiveRepository(database=storage.database, object_store=f.store,
                                                      temporary_directory=tmp_path / "staging")
    result = _archive_day(archive, day)
    assert result["status"] == "partition_verified"
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    def advance():
        return reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"]
    if ordinary:
        assert advance() == "cold_page_admitted"
    with storage.database.session() as session:
        digest = session.scalar(text("SELECT digest FROM market.book_segments WHERE terminal"))
        assert session.scalar(text("SELECT count(*) FROM market.book_segment_certificates")) == 2
    target = f.store.local_path(book_segments.object_key(digest))
    # Simulate a missing terminal file only in the test's own disposable archive.
    hidden = target.with_suffix(".unavailable")
    target.rename(hidden)
    try:
        with pytest.raises((FileNotFoundError, RuntimeError), match="unavailable|No such file|missing"):
            advance()
        with storage.database.session() as session:
            assert not session.scalar(text("SELECT EXISTS(SELECT FROM market.cold_fact_retired_days)"))
            assert reader.read_rows_by_ids(session, keys) == before
    finally:
        hidden.rename(target)
    with storage.database.session() as other:
        other.execute(text(f"SELECT 1 FROM {book_segments.body_relation(day)} LIMIT 1")).one()
        with pytest.raises(DBAPIError) as conflict:
            advance()
        assert conflict.value.orig.pgcode == "55P03"
        assert not other.scalar(text("SELECT EXISTS(SELECT FROM market.cold_fact_retired_days)"))
        assert reader.read_rows_by_ids(other, keys) == before
    assert advance() == "partition_reclaimed"
    _check_reference(storage, keys[0])
    with storage.database.session() as session:
        assert session.scalar(text("SELECT to_regclass(:n)"), {"n": book_segments.body_relation(day)}) is None
        after = reader.read_rows_by_ids(session, keys)
        for key in keys:
            differences = {f for f in set(after[key]) | set(before[key])
                           if after[key].get(f) != before[key].get(f)}
            # The generic hot reader also exposes its physical partition date.
            assert differences <= ({"storage_day"} if ordinary and key == keys[-1] else set())
            assert record_from_storage_row(before[key]) == record_from_storage_row(after[key])
    assert original == f.service.replay_book_session(**scope)

@pytest.mark.parametrize("ordinary", [True, False])
def test_existing_worker_plans_and_finishes_book_days(storage, managed, tmp_path, monkeypatch, ordinary):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.market.canonical_retention import CanonicalFactRetentionExecutor
    from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository

    day, reader, keys, before, original, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, ordinary)
    policy = CanonicalFactRetentionPolicy(
        execution_enabled=True, hot_days=14, max_steps_per_run=16, max_run_seconds=600,
        execution_statement_timeout_ms=60_000, max_handoff_seconds=60,
        max_verification_objects=32768, max_verification_pages=5000, max_verification_bytes=4*1024**3)
    from dataclasses import replace
    from portal.backend.service.storage.repos.fact_retention import require_hot_window_elapsed
    with storage.database.session() as session:
        with pytest.raises(RuntimeError, match="hot_window_not_elapsed"):
            require_hot_window_elapsed(session, {"storage_day": day}, policy=replace(
                policy, hot_days_by_fact_type={"market.l2_book": 20}))
    planner = PostgresCanonicalFactRetentionRepository(database=storage.database)
    worker = CanonicalFactRetentionExecutor(repository=planner)
    statuses = []
    for _ in range(8):
        result = worker.run(policy=policy, storage_root=tmp_path, execute=True)
        assert not result["failure_count"], result["outcomes"]
        statuses.extend(item["status"] for item in result["outcomes"])
        with storage.database.session() as session:
            if session.scalar(text("SELECT 1 FROM market.cold_fact_pruned_days WHERE storage_day=:day"),
                              {"day": day}):
                break
    else:
        pytest.fail(f"worker never finished book identity cleanup: {statuses}")
    assert "partition_verified" in statuses and "partition_reclaimed" in statuses
    with storage.database.session() as session:
        assert session.scalar(text("SELECT to_regclass(:n)"), {"n": book_segments.body_relation(day)}) is None
        after = reader.read_rows_by_ids(session, keys)
        for key in keys:
            assert record_from_storage_row(before[key]) == record_from_storage_row(after[key])
    assert original == managed.service.replay_book_session(**scope)


@pytest.mark.parametrize("change_receipt", [False, True])
def test_publication_continues_only_the_committed_predecessor(
        storage, managed, tmp_path, monkeypatch, change_receipt):
    from portal.backend.service.market import book_projection
    from portal.backend.service.storage.repos import book_segment_retention

    day, *_ = _prepare_day(storage, managed, tmp_path, monkeypatch, False, split=True)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    restored_positions = []
    restore = book_projection._restore_previous
    publish = book_segment_retention.publish_next

    def track(scope, segment, product, previous, *, capture=None, restored=None):
        assert capture is None and restored is None
        restored_positions.append(segment.first_receive_ordinal)
        return restore(scope, segment, product, previous)

    def step(archive, session, day, continuation):
        if continuation is not None and change_receipt:
            receipt, reducer = continuation
            continuation = dict(receipt, prefix_hash="changed"), reducer
        return publish(archive, session, day, continuation)

    monkeypatch.setattr(book_projection, "_restore_previous", track)
    monkeypatch.setattr(book_segment_retention, "publish_next", step)
    assert _archive_day(archive, day)["status"] == "partition_verified"
    assert restored_positions == ([1, 2, 3] if change_receipt else [1, 2])


def test_publication_changed_destination_rolls_back_and_resumes(storage, managed, tmp_path, monkeypatch):
    day, reader, keys, before, *_ = _prepare_day(storage, managed, tmp_path, monkeypatch, False)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    store_type = type(managed.store)
    put = store_type.put_verified
    targets = []

    def corrupt_second_copy(store, **kwargs):
        result = put(store, **kwargs)
        targets.append(store.local_path(kwargs["object_key"]))
        if len(targets) == 2:
            with targets[-1].open("ab") as stream:
                stream.write(b"!")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(store_type, "put_verified", corrupt_second_copy)
        with pytest.raises(RuntimeError, match="book_publication_bytes_changed"):
            _archive_day(archive, day)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.book_segment_certificates")) == 1
        assert not session.scalar(text("SELECT EXISTS(SELECT FROM market.cold_fact_retired_days)"))
        assert reader.read_rows_by_ids(session, keys) == before
    # Quarantine the corrupt test copy. The next visit must rebuild the prefix
    # from its checkpoint and republish only the uncommitted terminal span.
    targets[-1].rename(targets[-1].with_suffix(".bad"))
    assert archive.verify_partition(day)["status"] == "partition_verified"


def test_checkpoint_at_segment_end_requires_persisted_opening(storage, managed, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos.market_structure import BookCertificationScope

    day, reader, keys, before, *_ = _prepare_day(storage, managed, tmp_path, monkeypatch, False, split=True)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    load = BookCertificationScope.checkpoint

    def wrong_revision(scope, checkpoint_id):
        row, opening = load(scope, checkpoint_id)
        return row, dict(opening, revision=2)

    with monkeypatch.context() as patch:
        patch.setattr(BookCertificationScope, "checkpoint", wrong_revision)
        with pytest.raises(RuntimeError, match="checkpoint_validity_mismatch"):
            _archive_day(archive, day)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.book_segment_certificates")) == 1
        assert reader.read_rows_by_ids(session, keys) == before
    assert archive.verify_partition(day)["status"] == "partition_verified"


def test_session_replay_crosses_retirement_without_changing_inputs(storage, managed, tmp_path, monkeypatch):
    day, _, _, _, original, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, True, split=True)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    assert _archive_day(archive, day)["status"] == "partition_verified"
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "cold_page_admitted"

    def stream(session):
        return book_segments.session_segments(session, session_id=managed.claim.session_id, store=managed.store)

    with storage.database.session() as session:
        expected = list(stream(session))
        assert len(expected) == 3 and expected[-1].evidence["terminal"]
    with storage.database.session() as session:
        rows = stream(session)
        assert next(rows) == expected[0]
        assert reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
        assert list(rows) == expected[1:]
    assert managed.service.replay_book_session(**scope) == original

    load = book_segments._manifest_row

    def substitute(*args, **kwargs):
        return dict(load(*args, **kwargs), digest="0" * 64)

    monkeypatch.setattr(book_segments, "_manifest_row", substitute)
    with storage.database.session() as session, pytest.raises(RuntimeError, match="book_replay_manifest_changed"):
        next(stream(session))


@pytest.mark.parametrize("segments", [63, 64, 65])
def test_worker_resumes_mixed_day_across_certificate_boundary(
        storage, managed, tmp_path, monkeypatch, segments):
    """A committed prefix is neither a verified day nor permission to drop a body."""
    from dataclasses import replace

    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.service.market.canonical_retention import (
        CanonicalFactRetentionExecutor, CanonicalRetentionStopRequested,
    )
    from portal.backend.service.storage.repos import book_segment_retention
    from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository
    from scripts.db.canonical_cold_payload_reference import inspect_references, transition

    def capture(f, root):
        _capture(f, root, [SNAPSHOT])
        for i in range(1, segments):
            update = (i + 1, "l2_data", i, "update", [("bid", "99", str(11 + i))])
            _capture(f, root, [update], ordinal=i, terminal=i == segments - 1)

    day, reader, keys, before, replay, scope = _prepare_day(
        storage, managed, tmp_path, monkeypatch, True, capture=capture)
    older = day - timedelta(days=1)
    with monkeypatch.context() as placement:
        _placement(placement, older)
        assert _ingest(storage, replace(storage.fact, observation_key="older")).inserted_count == 1
    engine = storage.database._engine
    pin = inspect_references(engine)
    for child in pin.children:
        pin = transition(engine, pin, action="add", day=child.day)
        pin = transition(engine, pin, action="validate", day=child.day, validation_ms=1000)
    adopted = transition(engine, pin, action="switch")
    assert adopted.source == "fact_hot_payloads_id_storage_day_fkey"
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    _archive_day(archive, older)
    reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    for status in ("cold_page_admitted", "partition_reclaimed"):
        assert reclaimer.reclaim_partition(older, eligible_before=day, execute=True)["status"] == status
    archive.seal_partition(day)
    assert archive.stage_next_page(day)["status"] == "page_acknowledged"

    # One action per visit exposes the exact durable resume point.
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, hot_days=14, max_steps_per_run=1,
                                          max_run_seconds=600, max_handoff_seconds=60)
    planner = PostgresCanonicalFactRetentionRepository(database=storage.database)
    worker = CanonicalFactRetentionExecutor(repository=planner)

    def visit():
        run = worker.run(policy=policy, storage_root=tmp_path, execute=True)
        assert not run["failure_count"], run["outcomes"]
        outcome, = run["outcomes"]
        return outcome

    def hot_prefix():
        with storage.database.session() as session:
            assert session.scalar(text("SELECT state FROM market.fact_retention_partitions WHERE storage_day=:day"),
                                  {"day": day}) == "sealed"
            assert session.scalar(text("SELECT count(*) FROM market.book_segment_certificates")) == 64
            assert reader.read_rows_by_ids(session, keys) == before

    cleanup = visit()
    assert cleanup["storage_day"] == str(older) and cleanup["day_complete"] and cleanup["rows_removed"] == 1
    assert visit()["status"] == "page_verified"
    if segments >= 64:
        result = visit()
        assert result["status"] == "book_segments_published" and result["segments"] == 64
        hot_prefix()
    if segments == 65:
        publish = book_segment_retention.publish_next

        def interrupt(*args, **kwargs):
            assert publish(*args, **kwargs)
            raise CanonicalRetentionStopRequested("before final certificate commit")

        with monkeypatch.context() as stop:
            stop.setattr(book_segment_retention, "publish_next", interrupt)
            outcome = visit()
            assert outcome["status"] == "deferred" and outcome["reason"] == "before final certificate commit"
        hot_prefix()
        worker = CanonicalFactRetentionExecutor(repository=planner)
    assert visit()["status"] == "partition_verified"
    assert visit()["status"] == "cold_page_admitted"
    assert visit()["status"] == "partition_reclaimed"
    cleanup = visit()
    assert cleanup["storage_day"] == str(day) and cleanup["day_complete"] and cleanup["rows_removed"] == 1
    assert inspect_references(engine).source_oid == adopted.source_oid
    with storage.database.session() as session:
        assert set(session.scalars(text("SELECT storage_day FROM market.cold_fact_pruned_days"))) == {older, day}
        assert session.scalar(text("SELECT count(*) FROM market.book_segment_certificates")) == segments
        after = reader.read_rows_by_ids(session, keys)
        for key in keys:
            assert record_from_storage_row(before[key]) == record_from_storage_row(after[key])
    assert managed.service.replay_book_session(**scope) == replay
