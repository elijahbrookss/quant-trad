from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError

from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
from portal.backend.db.cold_retirement_schema import prepare_cold_dependency_bindings
from portal.backend.db.fact_storage_schema import assert_fact_storage_contract, ensure_fact_payload_partition
from portal.backend.service.storage.repos.market_lifecycle import PostgresMarketStorageLifecycleRepository
from scripts.db.canonical_cold_payload_reference import inspect_references, transition
from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog
from tests.test_market_data.test_fact_storage_tiers_db import _ingest, _read, storage


pytestmark = pytest.mark.db


@pytest.fixture
def cold_engine(storage, tmp_path, monkeypatch):
    (tmp_path / "objects").mkdir()
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    engine = storage.database._engine
    with pytest.raises(RuntimeError, match="reference_layout"):
        inspect_references(engine)
    with engine.begin() as conn:
        cluster = conn.scalar(text("""
            SELECT (pg_control_system()).system_identifier::text || '/' || oid::text
            FROM pg_database WHERE datname=current_database()
        """))
        _configure_fixture_catalog(conn, cluster, tmp_path)
        prepare_cold_dependency_bindings(conn)
        conn.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                     {"layout": COLD_HISTORY_LAYOUT_VERSION})
        assert_fact_storage_contract(conn)
    return engine


def test_pin_refusals_and_abandonment(cold_engine, storage):
    engine = cold_engine
    pin = inspect_references(engine)
    day = storage.today
    with pytest.raises(RuntimeError, match="wrong_database"):
        transition(engine, replace(pin, database="wrong"), action="add", day=day)
    with pytest.raises(RuntimeError, match="validation_limit"):
        transition(engine, pin, action="validate", day=day, validation_ms=0)
    with pytest.raises(RuntimeError, match="incomplete_preparation"):
        transition(engine, pin, action="switch")
    with engine.begin() as writer:
        PostgresMarketStorageLifecycleRepository.acquire_publication_lock(writer)
        with pytest.raises(RuntimeError, match="lifecycle_busy"):
            transition(engine, pin, action="add", day=day)
    with engine.begin() as writer:
        writer.exec_driver_sql("LOCK TABLE market.fact_identities IN ROW EXCLUSIVE MODE NOWAIT")
        with pytest.raises(DBAPIError) as busy:
            transition(engine, pin, action="add", day=day)
        assert busy.value.orig.pgcode == "55P03"
    assert inspect_references(engine) == pin

    def interrupt(conn, cursor, statement, *args):
        if " VALIDATE CONSTRAINT " in statement:
            conn.exec_driver_sql("SELECT pg_sleep(0.1)")

    for validate in (False, True):
        added = transition(engine, pin, action="add", day=day)
        assert transition(engine, added, action="add", day=day) == added
        with pytest.raises(RuntimeError, match="inventory_changed"):
            transition(engine, pin, action="add", day=day)
        if validate:
            event.listen(engine, "before_cursor_execute", interrupt)
            try:
                with pytest.raises(DBAPIError) as cancelled:
                    transition(engine, added, action="validate", day=day, validation_ms=5)
                assert cancelled.value.orig.pgcode == "57014"
            finally:
                event.remove(engine, "before_cursor_execute", interrupt)
            assert inspect_references(engine) == added
            added = transition(engine, added, action="validate", day=day, validation_ms=1000)
        assert transition(engine, added, action="abandon", day=day) == pin
        assert transition(engine, pin, action="abandon", day=day) == pin
    with pytest.raises(RuntimeError, match="transaction_required"):
        transition(engine.execution_options(isolation_level="AUTOCOMMIT"), pin, action="add", day=day)
    assert inspect_references(engine) == pin


def test_validating_one_child_allows_rollover_and_reversal(cold_engine, storage):
    engine = cold_engine
    pin = inspect_references(engine)
    assert _ingest(storage).inserted_count == 1
    original = _read(storage)
    pin = transition(engine, pin, action="add", day=storage.today)
    created = []

    def rollover(conn, cursor, statement, *args):
        if " VALIDATE CONSTRAINT " in statement:
            with engine.begin() as writer:
                writer.exec_driver_sql("SET LOCAL lock_timeout='250ms'")
                PostgresMarketStorageLifecycleRepository.acquire_publication_lock(writer)
                created.append(ensure_fact_payload_partition(writer, storage.today + timedelta(days=2)))

    event.listen(engine, "before_cursor_execute", rollover)
    try:
        pin = transition(engine, pin, action="validate", day=storage.today, validation_ms=1000)
    finally:
        event.remove(engine, "before_cursor_execute", rollover)
    assert len(created) == 1 and len(pin.children) == 3
    with pytest.raises(RuntimeError, match="incomplete_preparation"):
        transition(engine, pin, action="switch")

    def abort_after_drop(conn, cursor, statement, *args):
        if statement.startswith("ALTER TABLE market.fact_hot_payloads DROP CONSTRAINT "):
            raise RuntimeError("test_abort_after_drop")

    for target in ("fact_hot_payloads_id_storage_day_fkey", "fact_hot_payloads_id_fkey"):
        for item in pin.children:
            pin = transition(engine, pin, action="add", day=item.day)
            pin = transition(engine, pin, action="validate", day=item.day, validation_ms=1000)
            assert transition(engine, pin, action="validate", day=item.day, validation_ms=1) == pin
        event.listen(engine, "after_cursor_execute", abort_after_drop)
        try:
            with pytest.raises(RuntimeError, match="test_abort_after_drop"):
                transition(engine, pin, action="switch")
        finally:
            event.remove(engine, "after_cursor_execute", abort_after_drop)
        assert inspect_references(engine) == pin
        with engine.begin() as reader:
            reader.exec_driver_sql("LOCK TABLE market.fact_identities IN ACCESS SHARE MODE NOWAIT")
            with pytest.raises(DBAPIError) as busy:
                transition(engine, pin, action="switch")
            assert busy.value.orig.pgcode == "55P03"
        old = pin
        pin = transition(engine, pin, action="switch")
        assert pin.source == target and [c.active for c in pin.children] == [c.prepared for c in old.children]
        with engine.begin() as conn:
            assert_fact_storage_contract(conn)
        assert _ingest(storage).noop_count == 1
        assert _read(storage) == original
