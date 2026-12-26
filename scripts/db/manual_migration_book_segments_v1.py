"""One-time managed-book schema upgrade for an authoritative cold database.

Use explicit transactions, then the existing retained database fence. This
operation never binds a session or changes a raw mapping or authority receipt.
"""
from sqlalchemy import text

from portal.backend.db import cold_retirement_schema as refs
from portal.backend.db.cold_history_models import (
    COLD_HISTORY_LAYOUT_VERSION, _assert_hdd_placement, assert_cold_history_immutability,
    guard_cold_runtime_placement,
)
from portal.backend.db.fact_storage_schema import assert_fact_storage_contract
from portal.backend.db.market_data_models import (
    BookSegmentSessionRecord, BookSegmentRecord, BookSegmentCertificateRecord, BookSegmentBodyRecord,
    BookQuoteDecisionRecord,
)
from scripts.db.canonical_cold_database_fence import DatabaseFence, native_transaction_mode

_PRIOR = refs._FUNCTION_TEMPLATE.format(guard="BEGIN\n")
_DIRECTORY = (BookSegmentSessionRecord.__table__, BookSegmentRecord.__table__,
              BookSegmentCertificateRecord.__table__, BookQuoteDecisionRecord.__table__)
_BODY = BookSegmentBodyRecord.__table__


def _source(conn, expected_database):
    if not conn.in_transaction() or not native_transaction_mode(conn):
        raise RuntimeError("book_bridge_transaction_required")
    conn.exec_driver_sql("SET LOCAL lock_timeout='500ms'")
    identity = conn.scalar(text("""
        SELECT (pg_control_system()).system_identifier::text || '/' || oid::text
        FROM pg_database WHERE datname=current_database()
    """))
    if identity != expected_database:
        raise RuntimeError("book_bridge_wrong_database")
    layout = conn.execute(text("""
        SELECT layout_version,state,completed_at IS NOT NULL FROM market.fact_storage_state LIMIT 2
    """)).all()
    if layout != [(COLD_HISTORY_LAYOUT_VERSION, "ready", True)]:
        raise RuntimeError("book_bridge_requires_active_cold_layout")


def reserve_ids(conn, *, expected_database):
    """Briefly fence admissions. New rows must comply before old rows are scanned."""
    _source(conn, expected_database)
    conn.exec_driver_sql("SET LOCAL statement_timeout='5s'")
    conn.exec_driver_sql("LOCK TABLE market.fact_identities, market.cold_fact_locators "
                         "IN ACCESS EXCLUSIVE MODE NOWAIT")
    refs._assert_reference_bindings(conn, _PRIOR)
    for table in refs.BOOK_ID_TABLES:
        if refs.book_namespace_validated(conn, table) is None:
            conn.exec_driver_sql(f"ALTER TABLE market.{table} ADD CONSTRAINT ck_{table}_reserved_book_id "
                                 "CHECK (left(id,5) <> 'l2p1_') NOT VALID")


def validate_ids(conn, *, expected_database, table):
    """One independently committed scan per table, outside the application fence."""
    if table not in refs.BOOK_ID_TABLES:
        raise ValueError("book_bridge_unknown_table")
    _source(conn, expected_database)
    conn.exec_driver_sql(f"LOCK TABLE market.{table} IN SHARE UPDATE EXCLUSIVE MODE NOWAIT")
    validated = refs.book_namespace_validated(conn, table)
    if validated is None:
        raise RuntimeError(f"book_namespace_reservation_required: relation=market.{table}")
    if not validated:
        conn.exec_driver_sql(f"ALTER TABLE market.{table} VALIDATE CONSTRAINT ck_{table}_reserved_book_id")
    if not refs.book_namespace_validated(conn, table):
        raise RuntimeError(f"book_namespace_validation_required: relation=market.{table}")


def _install(conn):
    # Follow the verified locator placement, including implicit unique indexes.
    conn.exec_driver_sql("""
        SELECT set_config('default_tablespace',spcname,true)
        FROM pg_tablespace WHERE oid=(
            SELECT COALESCE(NULLIF(c.reltablespace,0),db.dattablespace)
            FROM pg_class c CROSS JOIN pg_database db
            WHERE c.oid='market.cold_fact_locators'::regclass AND db.datname=current_database())
    """).scalar_one()
    for table in (*_DIRECTORY, _BODY):
        if table is _BODY:
            conn.exec_driver_sql("SET LOCAL default_tablespace=''")
        table.create(conn)
        conn.exec_driver_sql(f"""
            CREATE TRIGGER trg_reject_mutation_{table.name}
            BEFORE UPDATE OR DELETE ON {table.fullname} FOR EACH ROW
            EXECUTE FUNCTION market.reject_immutable_mutation()
        """)
    _assert_hdd_placement(conn, tuple(t.name for t in _DIRECTORY), "book_history_placement_required")


def _remove_empty(conn):
    # The very first binding is irreversible, even before its first frame.
    conn.exec_driver_sql("SET LOCAL row_security=off")
    for table in (*_DIRECTORY, _BODY):
        conn.exec_driver_sql(f"LOCK TABLE {table.fullname} IN ACCESS EXCLUSIVE MODE NOWAIT")
        if conn.exec_driver_sql(f"SELECT EXISTS (SELECT FROM {table.fullname})").scalar_one():
            raise RuntimeError(f"book_bridge_rollback_closed: relation={table.fullname}")
    for table in reversed((*_DIRECTORY, _BODY)):
        table.drop(conn)


def change_schema(conn, *, fence: DatabaseFence, reverse=False):
    """Change the trigger body and empty model tables as one fenced commit."""
    if not isinstance(fence, DatabaseFence) or fence.database["allow_connections"] or type(reverse) is not bool:
        raise ValueError("book_bridge_retained_fence_required")
    fence.assert_quiet(conn)
    _source(conn, f"{fence.database['system_identifier']}/{fence.database['database_oid']}")
    conn.exec_driver_sql("SET LOCAL statement_timeout='20s'")
    conn.exec_driver_sql("SELECT pg_advisory_xact_lock(9021001)")
    guard_cold_runtime_placement(conn, locators=True, archive_evidence=True)
    assert_cold_history_immutability(conn)
    for table in refs.BOOK_ID_TABLES:
        if not refs.book_namespace_validated(conn, table):
            raise RuntimeError(f"book_namespace_validation_required: relation=market.{table}")
    if reverse:
        refs.assert_cold_dependency_bindings(conn)
        _remove_empty(conn)
    else:
        refs._assert_reference_bindings(conn, _PRIOR)
        _install(conn)
    conn.execute(text(
        f"CREATE OR REPLACE FUNCTION {refs._FUNCTION}() RETURNS trigger LANGUAGE plpgsql "
        f"SECURITY INVOKER SET search_path=pg_catalog AS $qt${_PRIOR if reverse else refs._BODY}$qt$"
    ))
    if reverse:
        refs._assert_reference_bindings(conn, _PRIOR)
    else:
        assert_fact_storage_contract(conn)
    fence.assert_quiet(conn)
