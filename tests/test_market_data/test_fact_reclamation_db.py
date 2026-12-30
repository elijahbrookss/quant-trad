from dataclasses import replace
from datetime import timedelta
import hashlib

import pytest
from sqlalchemy import event, text
from sqlalchemy.exc import DBAPIError

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.contracts import DatasetSeriesRequest
from market_data.fact_archive import FactArchiveLimits
from portal.backend.db.fact_storage_schema import fact_partition_name
from portal.backend.service.storage.repos import market_data, fact_reclamation
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import (
    FactReclamationLimits, PostgresCanonicalFactReclamationRepository,
)
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data.test_fact_storage_tiers_db import storage, BASE, _placement, _ingest, _read

pytestmark = pytest.mark.db


def _prepare(storage, tmp_path, monkeypatch, *, rows=2, padding=False):
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    ballast = "".join(hashlib.sha256(str(i).encode()).hexdigest() for i in range(1024)) if padding else ""
    for ordinal in range(rows):
        _ingest(storage, replace(storage.fact, observation_key=f"reclaim-{ordinal}",
                                provenance={**storage.fact.provenance, "fixture_padding": ballast}))
    # Preserve two distinct revisions at identical observation time.
    _ingest(storage, replace(storage.fact, observation_key="reclaim-0",
                            payload={**storage.fact.payload, "rate": "0.2", "raw_rate": "0.2"},
                            known_at=BASE + timedelta(seconds=1), accepted_at=BASE + timedelta(seconds=1)))
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=store, temporary_directory=tmp_path / "staging",
        limits=FactArchiveLimits(max_rows=16, row_group_size=16),
    )
    archive.seal_partition(day)
    while archive.stage_next_page(day)["status"] != "source_exhausted":
        pass
    while archive.verify_next_page(day)["status"] != "no_unverified_pages":
        pass
    archive.verify_partition(day)
    reader = FilesystemRawArchiveObjectStore(store.root, writable=False)
    monkeypatch.setattr(market_data, "canonical_fact_storage_repository",
                        PostgresCanonicalFactStorageRepository(object_store_factory=lambda: reader))
    return day, archive, PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)


def _physical(storage, day):
    with storage.database.session() as session:
        return dict(session.execute(text("""
            SELECT to_regclass(:relation)::text AS relation,
                   pg_total_relation_size(to_regclass(:relation)) AS bytes,
                   pg_database_size(current_database()) AS database_bytes,
                   (SELECT count(*) FROM market.fact_hot_payloads WHERE storage_day=:day) AS hot_rows,
                   (SELECT count(*) FROM market.fact_versions WHERE storage_day=:day) AS header_rows
        """), {"day": day, "relation": "market." + fact_partition_name(day)}).mappings().one())


def test_actual_reclamation_keeps_pinned_history_and_returns_space(storage, tmp_path, monkeypatch):
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch, rows=32, padding=True)
    request = DatasetSeriesRequest(storage.series_id, BASE - timedelta(days=1), BASE + timedelta(days=1))
    frozen = storage.repo.freeze_dataset([request])
    before = storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=storage.series_id)
    known_before = _read(storage, known_at_lte=BASE)
    state = archive.inspect_partition(day)
    physical = _physical(storage, day)
    files = sorted(str(path) for path in tmp_path.rglob("*"))
    disabled = PostgresCanonicalFactReclamationRepository(archive_repository=archive)
    plan = disabled.reclaim_partition(day, eligible_before=storage.today)
    assert plan["status"] == "dry_run" and plan["enabled"] is False
    assert plan["protected_dataset_ranges"] == 1
    assert plan["reclaimable_bytes"] == physical["bytes"]
    assert archive.inspect_partition(day) == state
    after_dry_run = _physical(storage, day)
    for field in ("relation", "hot_rows", "header_rows"):
        assert after_dry_run[field] == physical[field]
    assert sorted(str(path) for path in tmp_path.rglob("*")) == files
    assert storage.repo.read_dataset_fact_revisions(
        dataset_id=frozen.dataset_id, series_id=storage.series_id
    ) == before
    assert _read(storage, known_at_lte=BASE) == known_before
    with pytest.raises(RuntimeError, match="canonical_reclaim_disabled"):
        disabled.reclaim_partition(day, eligible_before=storage.today, execute=True)

    before_reclaim = _physical(storage, day)
    result = reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert result["status"] == "partition_reclaimed" and result["protected_dataset_ranges"] == 1
    assert result["reclaimed_bytes"] > 1024**2
    after = _physical(storage, day)
    assert after["relation"] is None and after["bytes"] is None and after["hot_rows"] == 0
    assert after["header_rows"] == physical["header_rows"] == 33
    # Actual isolated database allocation drops; this is not DELETE plus a
    # promise that VACUUM might eventually make its pages reusable.
    assert before_reclaim["database_bytes"] - after["database_bytes"] >= result["reclaimed_bytes"] - 256 * 1024
    assert storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=storage.series_id) == before
    assert _read(storage, known_at_lte=BASE) == known_before
    assert storage.repo.freeze_dataset([request]).dataset_hash == frozen.dataset_hash
    restarted = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert restarted.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "already_reclaimed"
    # A current-day correction cannot mutate a frozen, now-cold revision set.
    _placement(monkeypatch, storage.today)
    _ingest(storage, replace(storage.fact, observation_key="reclaim-0", known_at=BASE + timedelta(seconds=2),
                            accepted_at=BASE + timedelta(seconds=2), payload={**storage.fact.payload, "rate": "0.3", "raw_rate": "0.3"}))
    assert storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=storage.series_id) == before
    assert any(record.revision == 3 for record in _read(storage))


def _configure_cold_day(storage, tmp_path):
    from portal.backend.db.cold_history_models import (
        Base, COLD_HISTORY_LAYOUT_VERSION, COLD_TABLE_NAMES,
    )
    from portal.backend.db.cold_retirement_schema import prepare_cold_dependency_bindings
    from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog

    with storage.database.session() as session:
        for table in Base.metadata.sorted_tables:
            if table.schema != "market" or table.name not in COLD_TABLE_NAMES:
                continue
            table.create(session.connection(), checkfirst=True)
        database_identity = session.scalar(text("""
            SELECT c.system_identifier::text || '/' || d.oid::text
            FROM pg_control_system() AS c CROSS JOIN pg_database AS d WHERE d.datname=current_database()
        """))
        _configure_fixture_catalog(session.connection(), database_identity, tmp_path)
        prepare_cold_dependency_bindings(session.connection())
        session.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                        {"layout": COLD_HISTORY_LAYOUT_VERSION})


@pytest.mark.parametrize("case, probes, pauses, failure", [
    ("released", 2, 1, None),
    ("released_late", 3, 2, None),
    ("held", 3, 2, "canonical_reclaim_lifecycle_busy"),
    ("changed", 2, 1, "cold_fact_locator_history_tablespace_required"),
    ("changed_late", 3, 2, "cold_fact_locator_history_tablespace_required"),
    ("cancelled", 1, 1, "worker stopped"),
    ("cancelled_on_second", 2, 1, "worker stopped"),
    ("cancelled_second_pause", 2, 2, "worker stopped"),
    ("cancelled_on_third", 3, 2, "worker stopped"),
    ("expired", 1, 1, "canonical_reclaim_handoff_budget_exceeded"),
    ("short", 1, 0, "canonical_reclaim_lifecycle_busy"),
    ("short_run", 2, 1, "canonical_reclaim_lifecycle_busy"),
    ("short_handoff", 2, 1, "canonical_reclaim_lifecycle_busy"),
    ("short_after_pause", 2, 2, "canonical_reclaim_lifecycle_busy"),
    ("no_run_clock", 2, 1, "canonical_reclaim_lifecycle_busy"),
    ("manual", 1, 0, "canonical_reclaim_lifecycle_busy"),
    ("unknown", 1, 0, "canonical_reclaim_lifecycle_probe_invalid"),
    ("unknown_on_second", 2, 1, "canonical_reclaim_lifecycle_probe_invalid"),
])
def test_automatic_cold_handoff_reprobes_only_a_clean_refusal(
    storage, tmp_path, monkeypatch, case, probes, pauses, failure,
):
    from portal.backend.service.market.canonical_retention import CanonicalRetentionStopRequested

    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    _configure_cold_day(storage, tmp_path)
    args = dict(eligible_before=storage.today, execute=True)
    assert reclaimer.reclaim_partition(day, **args)["status"] == "cold_page_admitted"

    attempts, delays = [], []

    def observe(conn, cursor, sql, params, context, many):
        if "pg_try_advisory_xact_lock(" in sql and fact_reclamation._LIFECYCLE_LOCK_NAME in params.values():
            attempts.append(conn)
            if case == "unknown" or (case == "unknown_on_second" and len(attempts) == 2):
                return "SELECT NULL::boolean", {}
        return sql, params

    def pause(seconds):
        assert len(attempts) == len(delays) + 1 and attempts[-1].closed
        delays.append(seconds)
        if case in {"released", "changed", "cancelled_on_second"} or (
            len(delays) == 2 and case in {"released_late", "changed_late", "cancelled_on_third"}
        ):
            if case.startswith("changed"):
                holder.execute(text("UPDATE public.portal_storage_targets SET state='disabled' WHERE id='activation-fixture'"))
            holder.commit()

    def check_budget():
        if ((delays and case == "cancelled") or (len(attempts) == 2 and case == "cancelled_on_second")
                or (len(delays) == 2 and case == "cancelled_second_pause")
                or (len(attempts) == 3 and case == "cancelled_on_third")):
            raise CanonicalRetentionStopRequested("worker stopped")

    def monotonic():
        if delays and case == "expired":
            return 15
        if len(attempts) == 2 and case == "short_handoff":
            return 6.01
        return sum(delays)

    def remaining_run():
        if (attempts and case == "short") or (len(attempts) == 2 and case == "short_run"):
            return 3.99
        if len(delays) == 2 and case == "short_after_pause":
            return 0.99
        return 600 - sum(delays)

    archive.check_budget = check_budget
    monkeypatch.setattr(fact_reclamation, "sleep", pause)
    monkeypatch.setattr(fact_reclamation, "monotonic", monotonic)
    reclaimer = PostgresCanonicalFactReclamationRepository(
        archive_repository=archive, enabled=True, retry_handoff_probe=case != "manual",
        remaining_run_seconds=None if case == "no_run_clock" else remaining_run,
    )
    with storage.database.session() as holder:
        holder.execute(text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:name,0))"),
                       {"name": fact_reclamation._LIFECYCLE_LOCK_NAME})
        event.listen(storage.database._engine, "before_cursor_execute", observe, retval=True)
        try:
            if failure:
                expected = CanonicalRetentionStopRequested if case.startswith("cancelled") else RuntimeError
                with pytest.raises(expected, match=failure):
                    reclaimer.reclaim_partition(day, **args)
            else:
                assert reclaimer.reclaim_partition(day, **args)["status"] == "partition_reclaimed"
        finally:
            event.remove(storage.database._engine, "before_cursor_execute", observe)
    assert len(attempts) == probes
    assert delays == [3.0] * pauses
    state = _physical(storage, day)
    assert state["hot_rows"] == state["header_rows"] == (3 if failure else 0)


def test_cold_daily_retirement_publishes_and_prunes_exactly(storage, tmp_path, monkeypatch):
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos.fact_dependencies import read_checkpoint_dependency_rows
    from portal.backend.service.storage.repos.cold_retirement import prune_oldest_retired_identities

    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    request = DatasetSeriesRequest(storage.series_id, BASE - timedelta(days=1), BASE + timedelta(days=1))
    frozen = storage.repo.freeze_dataset([request])
    before = storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=storage.series_id)
    identities = [record.fact_version_id for record in before]
    _configure_cold_day(storage, tmp_path)
    cold_storage = market_data.canonical_fact_storage_repository
    with storage.database.session() as session:
        session.execute(text("UPDATE public.portal_storage_targets SET roles='[]' WHERE id='activation-fixture'"))
    with pytest.raises(RuntimeError, match="cold_fact_locator_history_tablespace_required"):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.cold_fact_pages")) == 0
        session.execute(text("UPDATE public.portal_storage_targets SET roles='[\"history\"]' WHERE id='activation-fixture'"))
    staged = reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert staged["status"] == "cold_page_admitted" and staged["last_hidden_page"] is True
    with storage.database.session() as session:
        assert not cold_storage.cold_history(session).read_by_ids(session, identities, require_all=False)
        with pytest.raises(RuntimeError, match="cold_fact_exact_identity_missing"):
            cold_storage.cold_history(session).placement_claims(
                session, identities, expected_staged_days=dict.fromkeys(identities, day),
            )
    with pytest.raises(RuntimeError, match="archive_verification_byte_budget_exceeded: bytes_at_least="):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True,
                                    verification_limits=ArchiveVerificationLimits(max_bytes=1))
    assert _physical(storage, day)["header_rows"] == len(identities)
    assert archive.inspect_partition(day)["state"] == "verified"
    original_drop = fact_reclamation.drop_verified_header

    def interrupt_after_drop(executor, **scope):
        original_drop(executor, **scope)
        raise RuntimeError("test interrupted retirement")

    with monkeypatch.context() as patch:
        patch.setattr(fact_reclamation, "drop_verified_header", interrupt_after_drop)
        with pytest.raises(RuntimeError, match="test interrupted retirement"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert _physical(storage, day)["header_rows"] == len(identities)
    assert _physical(storage, day)["hot_rows"] == len(identities)
    assert archive.inspect_partition(day)["state"] == "verified"
    original_placement = fact_reclamation.guard_cold_runtime_placement
    placements = 0

    def drift_before_handoff(session, **scope):
        nonlocal placements
        placements += 1
        if placements == 2:
            session.execute(text("UPDATE public.portal_storage_targets SET state='disabled' WHERE id='activation-fixture'"))
        original_placement(session, **scope)

    with monkeypatch.context() as patch:
        patch.setattr(fact_reclamation, "guard_cold_runtime_placement", drift_before_handoff)
        with pytest.raises(RuntimeError, match="cold_fact_locator_history_tablespace_required"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert placements == 2 and _physical(storage, day)["header_rows"] == len(identities)
    result = reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert result["status"] == "partition_reclaimed" and result["reclaimed_header_bytes"] > 0
    assert _physical(storage, day)["header_rows"] == 0
    assert _physical(storage, day)["hot_rows"] == 0

    def checkpoint_sources(session, store):
        return read_checkpoint_dependency_rows(
            session, identities, reader=cold_storage, max_logical_bytes=64 * 1024**2, max_objects=10,
            byte_verifier=ArchiveVerificationBatch(store, limits=ArchiveVerificationLimits()),
        )

    # The worker must still read retired dependencies between the header
    # drop and independent cleanup. No SQL header exists for these IDs.
    with storage.database.session() as session:
        assert set(session.scalars(text(
            "SELECT id FROM market.fact_identities WHERE storage_day=:day"
        ), {"day": day})) == set(identities)
        expected = cold_storage.read_rows_by_ids(session, identities)
        assert set(expected) == set(identities)
        assert checkpoint_sources(session, archive.object_store) == expected
        # Even a previously read source must pass a fresh byte check.
        unavailable = FilesystemRawArchiveObjectStore(tmp_path / "unavailable")
        with pytest.raises(FileNotFoundError):
            checkpoint_sources(session, unavailable)
        key = session.scalar(text(
            "SELECT object_key FROM market.cold_fact_pages WHERE staged_storage_day=:day"
        ), {"day": day})
        damaged = unavailable.local_path(key)
        damaged.parent.mkdir(parents=True, exist_ok=True)
        damaged.write_bytes(bytes(archive.object_store.local_path(key).stat().st_size))
        with pytest.raises(RuntimeError, match="archive_verification_checksum_mismatch"):
            checkpoint_sources(session, unavailable)
    repeated = reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert repeated["status"] == "already_reclaimed"
    assert repeated["protected_dataset_ranges"] == result["protected_dataset_ranges"] == 1
    _placement(monkeypatch, storage.today)
    same = next(record.fact for record in before if record.fact.observation_key == "reclaim-0" and record.revision == 2)
    assert _ingest(storage, same).noop_count == 1
    _ingest(storage, replace(same, known_at=BASE + timedelta(seconds=2), accepted_at=BASE + timedelta(seconds=2),
                             payload={**same.payload, "rate": "0.3", "raw_rate": "0.3"}))
    from portal.backend.service.storage.repos import cold_retirement
    candidates = cold_retirement._prune_candidates

    def stale_probe(session, day, max_rows):
        block = candidates(session, day, max_rows)
        return replace(block, ids=(*block.ids[:-1], "not-a-retired-identity"))

    for probe in (stale_probe, lambda *_: None):
        with monkeypatch.context() as patch:
            patch.setattr(cold_retirement, "_prune_candidates", probe)
            with pytest.raises(RuntimeError, match="cold_fact_identity_prune_scope_changed"):
                prune_oldest_retired_identities(storage.database, deadline=lambda: None)

    def damage(session, table, sql):
        # Restore the guard before validation. All injected changes must roll back.
        session.execute(text(f"ALTER TABLE market.{table} DISABLE TRIGGER trg_cold_fact_immutable"))
        assert session.execute(text(sql), {"seed": min(identities), "other": max(identities)}).rowcount == 1
        session.execute(text(f"ALTER TABLE market.{table} ENABLE ALWAYS TRIGGER trg_cold_fact_immutable"))

    # Damage the seed or a neighbor before the read or invalidate its witness
    # after it. Even if other rows match, no deletion or receipt may commit.
    for table, mutation in (
        ("cold_fact_pages", "SET staged_storage_day=staged_storage_day+1"),
        ("cold_fact_locators", "SET id='missing-seed' WHERE id=:seed"),
        ("cold_fact_locators", "SET ordinal=ordinal+10 WHERE id=:other"),
        ("cold_fact_locators", "SET revision=revision+1 WHERE id=:seed"),
        ("cold_fact_locators", "SET series_id=series_id+1 WHERE id=:seed"),
        ("cold_fact_locators", "SET key_digest=sha256('broken') WHERE id=:seed"),
    ):
        for after in (False, True):
            def damaged(session, day, max_rows):
                block = candidates(session, day, max_rows) if after else None
                if mutation.startswith("SET id="):
                    # A missing locator also implies its restrictive material link is absent.
                    damage(session, "cold_fact_materials", "DELETE FROM market.cold_fact_materials WHERE fact_id=:seed")
                damage(session, table, f"UPDATE market.{table} {mutation}")
                return block if after else candidates(session, day, max_rows)

            with monkeypatch.context() as patch:
                patch.setattr(cold_retirement, "_prune_candidates", damaged)
                reason = "scope_changed" if after else "missing_locator"
                with pytest.raises(RuntimeError, match=f"cold_fact_identity_prune_{reason}"):
                    prune_oldest_retired_identities(storage.database, deadline=lambda: None)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.fact_identities WHERE storage_day=:day"),
                              {"day": day}) == len(identities)
        assert not session.scalar(text("SELECT EXISTS (SELECT FROM market.cold_fact_pruned_days WHERE storage_day=:day)"),
                                  {"day": day})
    first = prune_oldest_retired_identities(storage.database, deadline=lambda: None, max_rows=1)
    assert not first["day_complete"] and first["rows_removed"] == 1
    with storage.database.session() as session:
        block = candidates(session, day, 32)
        assert block.ids.count(None) == 1
        assert set(block.ids) == (set(identities) - {min(identities)}) | {None}
    # A slow empty-day check must never roll back a successful deletion.
    def slow_confirmation(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().startswith("SELECT id FROM market.fact_identities"):
            return "SELECT 1 FROM pg_sleep(1.2)", {}
        return statement, parameters

    engine = storage.database._engine
    event.listen(engine, "before_cursor_execute", slow_confirmation, retval=True)
    try:
        cleanup = prune_oldest_retired_identities(storage.database, deadline=lambda: None)
        assert not cleanup["day_complete"] and cleanup["rows_removed"] == len(identities) - 1
        with pytest.raises(DBAPIError) as timeout:
            prune_oldest_retired_identities(storage.database, deadline=lambda: None)
        assert timeout.value.orig.pgcode == "57014"
    finally:
        event.remove(engine, "before_cursor_execute", slow_confirmation)

    with storage.database.session() as session:
        assert candidates(session, day, 32) is None  # The next day still has a hot correction.
        assert not session.scalar(text("SELECT EXISTS (SELECT FROM market.cold_fact_pruned_days WHERE storage_day=:day)"),
                                  {"day": day})
        assert checkpoint_sources(session, archive.object_store) == expected
    confirmed = prune_oldest_retired_identities(storage.database, deadline=lambda: None)
    assert confirmed["day_complete"] and confirmed["rows_removed"] == 0
    assert prune_oldest_retired_identities(storage.database, deadline=lambda: None) is None
    assert any(record.revision == 3 for record in _read(storage))
    assert storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=storage.series_id) == before


def test_daily_reclaim_recounts_under_the_count_only_allowance(storage, tmp_path, monkeypatch):
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    engine = storage.database._engine
    count_timeouts = []
    drop_timeouts = []
    wrong_count = False

    def slower_count(_conn, cursor, sql, params, *_):
        if sql.startswith("SELECT count(*) FROM market.fact_versions WHERE storage_day="):
            cursor.execute("SHOW statement_timeout")
            count_timeouts.append(cursor.fetchone()[0])
            count = "count(*) + (SELECT 0 FROM pg_sleep(1.1))"
            if wrong_count and len(count_timeouts) == 4:
                count += " + 1"
            sql = sql.replace("count(*)", count, 1)
        if sql.startswith('DROP TABLE market."fact_hot_payloads_'):
            cursor.execute("SHOW statement_timeout")
            drop_timeouts.append(cursor.fetchone()[0])
        return sql, params

    event.listen(engine, "before_cursor_execute", slower_count, retval=True)
    try:
        with pytest.raises(DBAPIError) as too_short:
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
        assert too_short.value.orig.pgcode == "57014"
        assert archive.verify_partition(day, count_statement_timeout_ms=3000,
                                        remaining_run_seconds=lambda: 10)["row_count"] == 3
        reclaimer.limits = replace(reclaimer.limits, count_statement_timeout_ms=3000)
        reclaimer.remaining_run_seconds = lambda: 20
        wrong_count = True
        with pytest.raises(RuntimeError, match="canonical_archive_source_coverage_mismatch"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
        assert archive.inspect_partition(day)["state"] == "verified"
        wrong_count = False
        report = reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
        assert report["status"] == "partition_reclaimed"
    finally:
        event.remove(engine, "before_cursor_execute", slower_count)
    assert count_timeouts == ["1s", "3s", "3s", "3s", "3s", "3s"]
    assert drop_timeouts == ["1s"]


@pytest.mark.parametrize("page_rows", [1, 16])
def test_reclamation_pin_audit_prefilter_preserves_gaps_cutoffs_and_binding_counts(storage, tmp_path, monkeypatch, page_rows):
    day = storage.today - timedelta(days=2)
    assert day != BASE.date(), "placement day is not observation time"

    def freeze(start, end):
        return storage.repo.freeze_dataset([DatasetSeriesRequest(storage.series_id, start, end)])

    # Public freeze rejects empty ranges. Facts in another partition make every
    # binding valid without filling the target partition's gaps or cutoffs.
    _placement(monkeypatch, day - timedelta(days=1))
    for seconds in (-1, 5, 13):
        observed = BASE + timedelta(seconds=seconds)
        _ingest(storage, replace(storage.fact, observation_key=f"other-day-{seconds}",
            observation_time=observed, accepted_at=observed, known_at=observed,
            received_at=observed, source_published_at=observed))
    # This binding predates the target partition's Facts. Later catalog overlap
    # cannot admit commits above its frozen watermark.
    freeze(BASE - timedelta(seconds=20), BASE + timedelta(seconds=20))
    _placement(monkeypatch, day)
    for seconds in (0, 10):
        observed = BASE + timedelta(seconds=seconds)
        _ingest(storage, replace(storage.fact, observation_key=f"audit-{seconds}",
            observation_time=observed, accepted_at=observed, known_at=observed,
            received_at=observed, source_published_at=observed))
    first = freeze(BASE - timedelta(seconds=1), BASE + timedelta(seconds=11))
    freeze(BASE - timedelta(seconds=2), BASE + timedelta(seconds=12))
    freeze(BASE + timedelta(seconds=10), BASE + timedelta(seconds=11))
    freeze(BASE + timedelta(seconds=4), BASE + timedelta(seconds=6))  # Catalog range contains a hole.
    freeze(BASE - timedelta(seconds=1), BASE)  # End is exclusive.
    freeze(BASE + timedelta(seconds=12), BASE + timedelta(seconds=14))

    # Add a second Dataset with an identical target window AND cutoff; its
    # extra binding is valid only in the other placement day. Grouping without
    # dataset_id would incorrectly collapse these two protected target pins.
    second = storage.repo.freeze_dataset([
        DatasetSeriesRequest(storage.series_id, BASE - timedelta(seconds=1), BASE + timedelta(seconds=11)),
        DatasetSeriesRequest(storage.series_id, BASE + timedelta(seconds=12), BASE + timedelta(seconds=14)),
    ])
    assert second.dataset_id != first.dataset_id
    assert second.max_commit_seq == first.max_commit_seq

    archive = PostgresCanonicalFactArchiveRepository(database=storage.database,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_directory=tmp_path / "staging",
        limits=FactArchiveLimits(max_rows=page_rows, row_group_size=page_rows))
    archive.seal_partition(day)
    while archive.stage_next_page(day)["status"] != "source_exhausted":
        pass
    while archive.verify_next_page(day)["status"] != "no_unverified_pages":
        pass
    archive.verify_partition(day)
    with storage.database.session() as session:
        expected = session.execute(text("""
            SELECT count(*) FROM market.dataset_series AS pins WHERE EXISTS (
                SELECT 1 FROM market.fact_versions AS versions WHERE versions.storage_day=:day
                  AND versions.series_id=pins.series_id AND versions.observation_time>=pins.range_start
                  AND versions.observation_time<pins.range_end AND versions.market_commit_seq<=pins.max_commit_seq)
        """), {"day": day}).scalar_one()
        assert expected == 4
        reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive)
        assert reclaimer._pinned_ranges(session, day) == (expected, 1000)


def test_pinned_range_timeout_is_enforced_by_postgres_without_mutation(storage, tmp_path, monkeypatch):
    day, archive, _ = _prepare(storage, tmp_path, monkeypatch)
    reclaimer = PostgresCanonicalFactReclamationRepository(
        archive_repository=archive,
        limits=FactReclamationLimits(statement_timeout_ms=5000,
                                     pinned_ranges_statement_timeout_ms=10),
    )

    def delay_pinned_query(_conn, _cursor, statement, parameters, context, executemany):
        if "canonical_reclaim_pinned_ranges" in statement:
            return "SELECT pg_sleep(0.1)", parameters
        return statement, parameters

    event.listen(storage.database._engine, "before_cursor_execute", delay_pinned_query, retval=True)
    try:
        with storage.database.session() as session:
            with pytest.raises(DBAPIError, match="statement timeout"):
                reclaimer._pinned_ranges(session, day)
    finally:
        event.remove(storage.database._engine, "before_cursor_execute", delay_pinned_query)
    assert archive.inspect_partition(day)["state"] == "verified"
    assert _physical(storage, day)["hot_rows"] == 3


def test_reclamation_failures_leave_hot_partition_and_progress_intact(storage, tmp_path, monkeypatch):
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    initial = archive.inspect_partition(day)
    physical = _physical(storage, day)
    with storage.database.session() as session:
        key = session.execute(text("SELECT object_key FROM market.fact_archive_manifests WHERE storage_day=:day"), {"day": day}).scalar_one()
    path = archive.object_store.local_path(key)
    original = path.read_bytes()
    for missing in (False, True):
        if missing:
            path.unlink()
        else:
            path.write_bytes(b"x" * len(original))
        with pytest.raises(FileNotFoundError if missing else RuntimeError, match=None if missing else "checksum_mismatch"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
        assert archive.inspect_partition(day) == initial
        assert _physical(storage, day)["bytes"] == physical["bytes"]
        path.write_bytes(original)
    for cutoff in (day, storage.today + timedelta(days=1)):
        with pytest.raises(RuntimeError, match="outside_cutoff"):
            reclaimer.reclaim_partition(day, eligible_before=cutoff, execute=True)

    # Budget exhaustion during the exclusive handoff is not partial success.
    with monkeypatch.context() as patch:
        ticks = iter((0, 20))
        patch.setattr(fact_reclamation, "monotonic", lambda: next(ticks))
        with pytest.raises(RuntimeError, match="handoff_budget_exceeded"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert archive.inspect_partition(day) == initial

    # A catalog insertion between shared byte verification and the exclusive
    # handoff must invalidate the old receipt. The failed handoff transaction
    # rolls this injected test row back as well.
    actual_timeouts = reclaimer._timeouts
    calls = 0
    def changed_catalog(session):
        nonlocal calls
        actual_timeouts(session)
        calls += 1
        if calls == 2:
            session.execute(text(
                "ALTER TABLE market.fact_archive_verification_generations DISABLE TRIGGER "
                "trg_reject_mutation_fact_archive_verification_generations"
            ))
            session.execute(text("""
                DELETE FROM market.fact_archive_verification_generations
                WHERE manifest_id IN (
                    SELECT id FROM market.fact_archive_manifests WHERE storage_day=:day
                )
            """), {"day": day})
            session.execute(text(
                "ALTER TABLE market.fact_archive_verification_generations ENABLE ALWAYS TRIGGER "
                "trg_reject_mutation_fact_archive_verification_generations"
            ))
    with monkeypatch.context() as patch:
        patch.setattr(reclaimer, "_timeouts", changed_catalog)
        with pytest.raises(RuntimeError, match="verification_generation_changed"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert calls == 2
    assert archive.inspect_partition(day) == initial

    def interrupted(_conn, _cursor, statement, *_):
        if statement.startswith('DROP TABLE market."fact_hot_payloads_'):
            raise RuntimeError("injected interruption after DROP before commit")
    event.listen(storage.database._engine, "after_cursor_execute", interrupted)
    try:
        with pytest.raises(RuntimeError, match="injected interruption after DROP"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", interrupted)
    assert archive.inspect_partition(day) == initial
    assert _physical(storage, day)["bytes"] == physical["bytes"]
    assert _physical(storage, day)["hot_rows"] == 3

    # Recheck even AFTER transactional DROP. A failed final file stamp must
    # roll back the DDL as well as lifecycle state.
    def changed_during_drop(_conn, _cursor, statement, *_):
        if statement.startswith('DROP TABLE market."fact_hot_payloads_'):
            path.write_bytes(b"x" * len(original))
    event.listen(storage.database._engine, "after_cursor_execute", changed_during_drop)
    try:
        with pytest.raises(RuntimeError, match="object_changed"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", changed_during_drop)
        path.write_bytes(original)
    assert archive.inspect_partition(day) == initial
    assert _physical(storage, day)["hot_rows"] == 3

    # Read-only remounts may leave every checksum/stamp unchanged. Unlike a
    # research read, the destructive handoff still must refuse that mount.
    from core.storage_mounts import StorageMountError
    real_mount = fact_reclamation.require_configured_archive_mount
    def read_only_mount(**_):
        raise StorageMountError("injected storage_mount_read_only after DROP")
    def remounted_during_drop(_conn, _cursor, statement, *_):
        if statement.startswith('DROP TABLE market."fact_hot_payloads_'):
            monkeypatch.setattr(fact_reclamation, "require_configured_archive_mount", read_only_mount)
    event.listen(storage.database._engine, "after_cursor_execute", remounted_during_drop)
    try:
        with pytest.raises(StorageMountError, match="storage_mount_read_only"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", remounted_during_drop)
        monkeypatch.setattr(fact_reclamation, "require_configured_archive_mount", real_mount)
    assert archive.inspect_partition(day) == initial
    assert _physical(storage, day)["hot_rows"] == 3
    assert reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"


def test_reclamation_handoff_fences_readers_and_never_waits_for_parent_read_locks(storage, tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from portal.backend.service.storage.repos.market_lifecycle import _LIFECYCLE_LOCK_NAME, MarketStorageLifecycleBusyError
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    with storage.database.session() as reader:
        reader.execute(text("SELECT pg_advisory_xact_lock_shared(hashtextextended(:name,0))"), {"name": _LIFECYCLE_LOCK_NAME})
        with pytest.raises(MarketStorageLifecycleBusyError, match="canonical_reclaim_lifecycle_busy"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert archive.inspect_partition(day)["state"] == "verified"
    with storage.database.session() as reader:
        reader.execute(text("SELECT count(*) FROM market.fact_hot_payloads"))
        with pytest.raises(DBAPIError, match="could not obtain lock"):
            reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert _physical(storage, day)["hot_rows"] == 3
    # Slow archive verification owns a shared fence, not a parent table lock.
    # Collection into today's partition must still finish while it is paused.
    started, release = Event(), Event()
    original_verify = fact_reclamation.ArchiveVerificationBatch.verify
    def paused_verify(*args, **kwargs):
        started.set()
        assert release.wait(30), "test did not release archive verification"
        return original_verify(*args, **kwargs)
    monkeypatch.setattr(fact_reclamation.ArchiveVerificationBatch, "verify", paused_verify)
    _placement(monkeypatch, storage.today)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(reclaimer.reclaim_partition, day, eligible_before=storage.today, execute=True)
        try:
            assert started.wait(30), "reclaimer did not reach byte verification"
            assert _ingest(storage, replace(storage.fact, observation_key="concurrent-today")).inserted_count == 1
            with storage.database.session() as session:
                assert session.execute(text("SELECT count(*) FROM market.fact_hot_payloads WHERE storage_day=:day"),
                                       {"day": storage.today}).scalar_one() == 1
        finally:
            release.set()
        assert future.result(timeout=30)["status"] == "partition_reclaimed"


@pytest.mark.parametrize("action", ["verify", "reclaim"])
def test_distinct_proof_exit_fence_refuses_changed_bytes_before_admission(storage, tmp_path, monkeypatch, action):
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    initial = archive.inspect_partition(day)
    with storage.database.session() as session:
        key = session.execute(text("SELECT object_key FROM market.fact_archive_manifests WHERE storage_day=:day"),
                              {"day": day}).scalar_one()
    path = archive.object_store.local_path(key)
    original = path.read_bytes()
    original_evidence = archive._partition_evidence

    def changed_after_evidence(*args, **kwargs):
        evidence = original_evidence(*args, **kwargs)
        if kwargs.get("objects") is not None:
            path.write_bytes(b"x" * len(original))
        return evidence

    monkeypatch.setattr(archive, "_partition_evidence", changed_after_evidence)
    try:
        with pytest.raises(RuntimeError, match="object_changed"):
            if action == "verify":
                archive.verify_partition(day)
            else:
                reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    finally:
        path.write_bytes(original)
    assert archive.inspect_partition(day) == initial
    assert _physical(storage, day)["hot_rows"] == 3
