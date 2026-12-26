"""The installed cold catalog keeps serving its old IDs across the book schema change."""
from contextlib import contextmanager
from datetime import timedelta
from hashlib import sha256

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import IntegrityError, OperationalError

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.book_segments import event_id
from market_data.cold_history import ColdHistoryReader, publish_cold_page
from portal.backend.db import cold_retirement_schema as refs
from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
from portal.backend.db.session import Database
from portal.backend.service.storage.repos.cold_history import PostgresColdHistory
from scripts.db import manual_migration_book_segments_v1 as bridge
from scripts.db.canonical_cold_database_fence import _database, close_database_fence, reopen_database_fence
from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog, _fence_connections
from tests.test_market_data.test_canonical_fact_archive import _row
from tests.test_market_data.test_fact_storage_tiers_db import _ingest, storage
from tests.test_market_data.test_mixed_book_retirement_db import _check_reference
from tests.test_market_data.test_source_only_book_db import _make_book, _capture, SNAPSHOT

pytestmark = pytest.mark.db


def _legacy(storage, tmp_path):
    # Match the installed 8dcc1846 function bytes and schema delta.
    assert sha256(bridge._PRIOR.encode()).hexdigest() == "e51d840e572e6f2691891c73ff8ed8ed513e04f8c0676f8824d143e146ee9931"
    _ingest(storage)
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    with storage.database.session() as session:
        conn = session.connection()
        database = _database(conn, storage.database._engine.url.database)
        expected = f"{database['system_identifier']}/{database['database_oid']}"
        _configure_fixture_catalog(conn, expected, store.root)
        refs.prepare_cold_dependency_bindings(conn)
        conn.execute(text("UPDATE market.fact_storage_state SET layout_version=:l"),
                     {"l": COLD_HISTORY_LAYOUT_VERSION})
        conn.execute(text(f"""
            CREATE OR REPLACE FUNCTION market.require_hot_or_cold_fact() RETURNS trigger
            LANGUAGE plpgsql SECURITY INVOKER SET search_path=pg_catalog AS $qt${bridge._PRIOR}$qt$
        """))
        conn.exec_driver_sql("DROP TABLE market.book_quote_decisions, market.book_segment_bodies, market.book_segment_certificates, "
                             "market.book_segments, market.book_segment_sessions")
        for table in refs.BOOK_ID_TABLES:
            conn.exec_driver_sql(f"ALTER TABLE market.{table} DROP CONSTRAINT ck_{table}_reserved_book_id")
        hot = conn.scalar(text("SELECT id FROM market.fact_identities"))
        visible = _row(series_id=storage.series_id, commit=120)
        staged = _row(series_id=storage.series_id, revision=2, commit=121)
        cold = PostgresColdHistory(ColdHistoryReader(store))
        for row, day in ((visible, None), (staged, storage.today - timedelta(days=1))):
            page = publish_cold_page([row], object_store=store, temporary_directory=tmp_path)
            cold.admit(session, page, staged_storage_day=day)
    return expected, hot, visible["id"], staged["id"]


@contextmanager
def _fence(storage):
    with _fence_connections(storage) as (conn, control):
        with conn.begin():
            db = _database(conn, storage.database._engine.url.database)
        fence = close_database_fence(conn, control, expected_database=db, timeout_seconds=60, record=lambda *_: None)
        yield conn, fence

        def outcome(c):
            if c.scalar(text("SELECT to_regclass('market.book_segment_sessions')")):
                refs.assert_cold_dependency_bindings(c)
                return "committed"
            refs._assert_reference_bindings(c, bridge._PRIOR)
            return "original"
        with conn.begin():
            expected = outcome(conn)
        reopen_database_fence(fence, control, expected_outcome=expected,
                              read_outcome=outcome, record=lambda *_: None)


def test_fenced_change_reversal_and_first_binding(storage, tmp_path, monkeypatch):
    identity, hot, cold, staged = _legacy(storage, tmp_path)
    engine = storage.database._engine

    def parity():
        _check_reference(storage, hot)
        _check_reference(storage, cold)
        with pytest.raises(IntegrityError, match="canonical_archive_fact_reference_missing"):
            _check_reference(storage, staged)

    parity()
    with engine.begin() as conn:
        bridge.reserve_ids(conn, expected_database=identity)
    with _fence(storage) as (conn, fence):
        with pytest.raises(RuntimeError, match="book_namespace_validation_required"), conn.begin():
            bridge.change_schema(conn, fence=fence)
    for table in refs.BOOK_ID_TABLES:
        with engine.begin() as conn:
            bridge.validate_ids(conn, expected_database=identity, table=table)
    with _fence(storage) as (conn, fence):
        with pytest.raises(RuntimeError, match="interrupted"), conn.begin():
            bridge.change_schema(conn, fence=fence)
            raise RuntimeError("interrupted")
        with conn.begin():
            refs._assert_reference_bindings(conn, bridge._PRIOR)
            bridge.change_schema(conn, fence=fence)
        with conn.begin():
            bridge.change_schema(conn, fence=fence, reverse=True)
    parity()
    with _fence(storage) as (conn, fence), conn.begin():
        bridge.change_schema(conn, fence=fence)
    restarted = Database(storage.dsn)
    try:
        assert restarted.ensure_schema(), str(restarted.last_error)
    finally:
        restarted._reset_engine()
    parity()
    book = _make_book(storage, tmp_path, monkeypatch, segmented=True)
    with _fence(storage) as (conn, fence):
        with pytest.raises(RuntimeError, match="rollback_closed"), conn.begin():
            bridge.change_schema(conn, fence=fence, reverse=True)
    _capture(book, tmp_path, [SNAPSHOT], terminal=True)
    _check_reference(storage, event_id(book.claim.session_id, 1, 1, 0))
    with pytest.raises(IntegrityError, match="canonical_archive_book_position_missing"):
        _check_reference(storage, event_id(book.claim.session_id, 1, 1, 1))
    parity()


def test_namespace_requires_pinned_source_and_exact_validated_checks(storage, tmp_path):
    identity, *_ = _legacy(storage, tmp_path)
    engine = storage.database._engine
    with pytest.raises(RuntimeError, match="wrong_database"), engine.begin() as conn:
        bridge.reserve_ids(conn, expected_database="wrong")
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as auto:
        with pytest.raises(RuntimeError, match="transaction_required"), auto.begin():
            bridge.reserve_ids(auto, expected_database=identity)
    with pytest.raises(ValueError, match="retained_fence_required"), engine.begin() as conn:
        bridge.change_schema(conn, fence=None)
    with engine.begin() as busy:
        busy.exec_driver_sql("LOCK TABLE market.fact_identities IN ACCESS SHARE MODE")
        with pytest.raises(OperationalError) as exc, engine.begin() as conn:
            bridge.reserve_ids(conn, expected_database=identity)
        assert exc.value.orig.pgcode == "55P03"
    with pytest.raises(RuntimeError, match="constraint_invalid"), engine.begin() as conn:
        conn.exec_driver_sql("ALTER TABLE market.fact_identities "
                             "ADD CONSTRAINT ck_fact_identities_reserved_book_id CHECK (true)")
        bridge.reserve_ids(conn, expected_database=identity)
    with engine.begin() as conn:
        conn.exec_driver_sql("""
            INSERT INTO market.cold_fact_locators
            SELECT 'l2p1_collision',page_id,100,series_id,key_digest,revision,row_hash,market_commit_seq
            FROM market.cold_fact_locators LIMIT 1
        """)
    with engine.begin() as conn:
        bridge.reserve_ids(conn, expected_database=identity)
    # NOT VALID fences new admissions immediately. A second attempt never
    # scans a table that was already validated by an earlier transaction.
    with pytest.raises(IntegrityError, match="reserved_book_id"), engine.begin() as conn:
        conn.exec_driver_sql("""
            INSERT INTO market.fact_identities
            SELECT 'l2p1_unsafe',storage_day,series_id,'new-key',revision
            FROM market.fact_identities LIMIT 1
        """)
    statements = []
    with engine.connect() as conn:
        event.listen(conn, "before_cursor_execute", lambda c, cur, sql, *_: statements.append(sql))
        for _ in range(2):
            with conn.begin():
                bridge.validate_ids(conn, expected_database=identity, table="fact_identities")
    assert sum(" VALIDATE CONSTRAINT " in s for s in statements) == 1
    with pytest.raises(IntegrityError, match="reserved_book_id"), engine.begin() as conn:
        bridge.validate_ids(conn, expected_database=identity, table="cold_fact_locators")
    with engine.begin() as conn:
        assert refs.book_namespace_validated(conn, "fact_identities")
        assert not refs.book_namespace_validated(conn, "cold_fact_locators")
        refs._assert_reference_bindings(conn, bridge._PRIOR)
