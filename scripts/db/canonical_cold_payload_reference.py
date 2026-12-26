"""One-time PostgreSQL 15 hot payload reference transition. No serving entrypoint.

The operator owns the reviewed database pin, compatible application release and
resource admission. Each call commits at most one child operation or a single
parent switch. Read the catalog again after any ambiguous commit outcome.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta

from sqlalchemy import text

from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
from portal.backend.db.fact_identity_schema import _assert_payload_identity_reference
from portal.backend.db.fact_storage_schema import fact_partition_name
from portal.backend.service.storage.repos.market_lifecycle import _LIFECYCLE_LOCK_NAME


_ROOT = "market.fact_hot_payloads"
_REGISTRY = "market.fact_identities"
_ID = "fact_hot_payloads_id_fkey"
_DAY = "fact_hot_payloads_id_storage_day_fkey"


@dataclass(frozen=True)
class Child:
    day: date
    oid: int
    active: int
    prepared: int | None
    validated: bool


@dataclass(frozen=True)
class Inventory:
    database: str
    payload: int
    registry: int
    source: str
    source_oid: int
    children: tuple[Child, ...]

    @property
    def target(self):
        return _DAY if self.source == _ID else _ID


def _require(condition, detail):
    if not condition:
        raise RuntimeError(f"cold_payload_reference_{detail}")


def _definition(name):
    keys = "id, storage_day" if name == _DAY else "id"
    return f"FOREIGN KEY ({keys}) REFERENCES {_REGISTRY}({keys}) ON DELETE RESTRICT"


def _scope(conn):
    _require(not getattr(conn.connection.driver_connection, "autocommit", True), "transaction_required")
    conn.exec_driver_sql("""
        SET LOCAL search_path=pg_catalog,public;
        SET LOCAL datestyle='ISO,YMD';
        SET LOCAL lock_timeout='100ms';
        SET LOCAL statement_timeout='750ms';
        SET LOCAL idle_in_transaction_session_timeout='3s';
        SET LOCAL jit=off
    """)
    row = conn.exec_driver_sql("""
        SELECT (pg_control_system()).system_identifier::text||'/'||oid::text,
               current_setting('server_version_num')::int / 10000,
               current_setting('session_replication_role')
        FROM pg_database WHERE datname=current_database()
    """).one()
    _require(row[1:] == (15, "origin"), "unsupported_session")
    return row[0]


def _inventory(conn, database):
    layout = conn.exec_driver_sql("SELECT layout_version,state FROM market.fact_storage_state LIMIT 2").all()
    _require(layout == [(COLD_HISTORY_LAYOUT_VERSION, "ready")], "layout")
    _assert_payload_identity_reference(conn)
    payload, registry, source, root, definition = conn.exec_driver_sql("""
        SELECT p.oid,r.oid,f.conname,f.oid,pg_get_constraintdef(f.oid)
        FROM pg_constraint f JOIN pg_class p ON p.oid=f.conrelid JOIN pg_class r ON r.oid=f.confrelid
        WHERE p.oid='market.fact_hot_payloads'::regclass AND f.contype='f'
          AND pg_get_partkeydef(p.oid)='RANGE (storage_day)' AND r.relkind='r'
          AND NOT (p.relrowsecurity OR r.relrowsecurity OR p.relforcerowsecurity OR r.relforcerowsecurity)
          AND p.relpersistence='p' AND r.relpersistence='p'
          AND pg_has_role(p.relowner,'USAGE') AND pg_has_role(r.relowner,'USAGE')
    """).one()
    _require(source in (_ID, _DAY) and definition == _definition(source), "unexpected_parent")
    target = _DAY if source == _ID else _ID
    children = []
    rows = conn.exec_driver_sql("""
        SELECT c.relname,c.oid,pg_get_expr(c.relpartbound,c.oid),f.oid,t.oid,t.convalidated,
               c.relnamespace='market'::regnamespace AND c.relkind='r' AND c.relpersistence='p'
               AND NOT (c.relrowsecurity OR c.relforcerowsecurity OR i.inhdetachpending)
               AND pg_has_role(c.relowner,'USAGE')
               AND EXISTS (SELECT FROM pg_trigger g WHERE g.tgrelid=c.oid
                         AND g.tgname='trg_assert_fact_hot_payload_valid' AND g.tgenabled='A'
                         AND g.tgfoid='market.assert_fact_hot_payload_valid()'::regprocedure AND g.tgtype=7),
               t.conname,pg_get_constraintdef(t.oid),
               t.conparentid=0 AND NOT t.condeferrable
                 AND t.confrelid='market.fact_identities'::regclass
                 AND (SELECT count(*) FROM pg_trigger g WHERE g.tgconstraint=t.oid
                      AND g.tgisinternal AND g.tgenabled='O')=4
        FROM pg_inherits i JOIN pg_class c ON c.oid=i.inhrelid
        LEFT JOIN pg_constraint f ON f.conrelid=c.oid AND f.conparentid=%s
        LEFT JOIN pg_constraint t ON t.conrelid=c.oid AND t.contype='f' AND t.oid<>f.oid
        WHERE i.inhparent='market.fact_hot_payloads'::regclass ORDER BY c.relname
    """, (root,))
    for name, oid, bound, active, pending, valid, good_child, key, sql, good_target in rows:
        day = datetime.strptime(name[-8:], "%Y%m%d").date()
        expected = f"FOR VALUES FROM ('{day}') TO ('{day + timedelta(days=1)}')"
        _require(good_child and active and name == fact_partition_name(day) and bound == expected, "partition")
        _require(not children or children[-1].day < day, "duplicate_partition_or_reference")
        if pending is not None:
            expected = _definition(target) + ("" if valid else " NOT VALID")
            _require(good_target and key == target and sql == expected, "unexpected_standalone")
        children.append(Child(day, oid, active, pending, bool(valid)))
    _require(children, "missing_partitions")
    return Inventory(database, payload, registry, source, root, tuple(children))


def inspect_references(engine):
    with engine.begin() as conn:
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        return _inventory(conn, _scope(conn))


def transition(engine, expected, *, action, day=None, validation_ms=None):
    """Use the exact reviewed Inventory. The result is the next committed pin.

    add, validate or abandon one child per transaction. switch adopts every
    prepared OID. To reverse a committed switch, prepare the opposite key first.
    """
    _require(type(expected) is Inventory and action in ("add", "validate", "abandon", "switch"), "request")
    validating = action == "validate"
    if validating:
        _require(type(validation_ms) is int and 1 <= validation_ms <= 120_000, "validation_limit")
    else:
        _require(validation_ms is None, "unexpected_limit")
    if action == "switch":
        _require(day is None and all(c.validated for c in expected.children), "incomplete_preparation")
    else:
        _require(type(day) is date and any(c.day == day for c in expected.children), "unknown_day")
    with engine.begin() as conn:
        database = _scope(conn)
        _require(database == expected.database, "wrong_database")
        lock = "pg_try_advisory_xact_lock_shared" if validating else "pg_try_advisory_xact_lock"
        _require(conn.scalar(text(f"SELECT {lock}(hashtextextended(:name,0))"),
                             {"name": _LIFECYCLE_LOCK_NAME}), "lifecycle_busy")
        if action == "switch":
            conn.exec_driver_sql(f"LOCK TABLE {_ROOT}, {_REGISTRY} IN ACCESS EXCLUSIVE MODE NOWAIT")
        else:
            child = "market." + fact_partition_name(day)
            # Keep the parent compatible with attaching tomorrow's partition
            # throughout the scan. The final switch checks fresh membership.
            conn.exec_driver_sql(f"LOCK TABLE ONLY {_ROOT} IN ACCESS SHARE MODE NOWAIT")
            if validating:
                conn.exec_driver_sql(f"LOCK TABLE {child} IN SHARE UPDATE EXCLUSIVE MODE NOWAIT")
                conn.exec_driver_sql(f"LOCK TABLE {_REGISTRY} IN ROW SHARE MODE NOWAIT")
            else:
                mode = "SHARE ROW EXCLUSIVE" if action == "add" else "ACCESS EXCLUSIVE"
                conn.exec_driver_sql(f"LOCK TABLE {child}, {_REGISTRY} IN {mode} MODE NOWAIT")
        current = _inventory(conn, database)
        _require(current == expected, "inventory_changed")
        key = current.target
        create = f"ADD CONSTRAINT {key} {_definition(key)}"
        if action == "switch":
            conn.exec_driver_sql(f"ALTER TABLE {_ROOT} {create}")
            inherited = conn.exec_driver_sql("""
                SELECT child.conrelid,child.oid
                FROM pg_constraint parent JOIN pg_constraint child ON child.conparentid=parent.oid
                WHERE parent.conrelid='market.fact_hot_payloads'::regclass
                  AND parent.conname=%s AND parent.convalidated AND child.convalidated
            """, (key,)).all()
            _require(set(inherited) == {(c.oid, c.prepared) for c in current.children}, "reuse_failed")
            conn.exec_driver_sql(f"ALTER TABLE {_ROOT} DROP CONSTRAINT {current.source}")
            result = _inventory(conn, database)
            adopted = tuple(Child(c.day, c.oid, c.prepared, None, False) for c in current.children)
            _require(result.source == key and result.children == adopted, "adoption_failed")
            return result
        item = next(c for c in current.children if c.day == day)
        if action == "validate":
            _require(item.prepared, "missing_preparation")
            if item.validated:
                return current
            conn.exec_driver_sql("SET LOCAL max_parallel_workers_per_gather=0")
            limit = conn.exec_driver_sql("SELECT setting::bigint FROM pg_settings WHERE name='temp_file_limit'").scalar_one()
            if not 0 <= limit <= 128 * 1024:
                conn.exec_driver_sql("SET LOCAL temp_file_limit='128MB'")
            conn.exec_driver_sql(f"SET LOCAL statement_timeout='{validation_ms}ms'")
            conn.exec_driver_sql(f"ALTER TABLE ONLY {child} VALIDATE CONSTRAINT {key}")
            conn.exec_driver_sql("SET LOCAL statement_timeout='750ms'")
        elif action == "add":
            if item.prepared:
                return current
            conn.exec_driver_sql(f"ALTER TABLE ONLY {child} {create} NOT VALID")
        else:
            if not item.prepared:
                return current
            conn.exec_driver_sql(f"ALTER TABLE ONLY {child} DROP CONSTRAINT {key}")
        result = _inventory(conn, database)
        changed = next(c for c in result.children if c.day == day)
        _require(result.source_oid == current.source_oid and changed.active == item.active, "authority_changed")
        if validating:
            _require(changed.prepared == item.prepared and changed.validated, "validation_failed")
        else:
            _require(bool(changed.prepared) == (action == "add") and not changed.validated, "preparation_failed")
        return result
