from datetime import timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from market_data.archive import FilesystemRawArchiveObjectStore
from portal.backend.db.fact_storage_schema import (
    COLD_FACT_READ_BODY, FACT_ARCHIVE_GENERATION_TABLES,
    assert_fact_storage_contract, ensure_fact_payload_partition,
    install_fact_archive_generation_functions,
)
from portal.backend.service.storage.repos import fact_archival
from scripts.db.manual_migration_fact_archive_generations_v1 import migrate
from portal.backend.service.storage.repos.fact_archive_generation import (
    archive_preparation_id,
    catalog_batch_hash,
    catalog_commitment,
    canonical_dependency_projection,
    material_alias_projection,
)
from tests.test_market_data.test_fact_storage_tiers_db import storage, _placement, _ingest


def test_generation_hashes_are_stable_and_scope_every_identity():
    identity = archive_preparation_id("cfa_" + "a" * 64, 2)
    assert identity == archive_preparation_id("cfa_" + "a" * 64, 2)
    assert identity != archive_preparation_id("cfa_" + "a" * 64, 3)
    rows = [{"fact_version_id": "f1", "row_hash": "1" * 64}]
    digest = catalog_batch_hash(
        preparation_id=identity, catalog_kind="canonical_dependencies", ordinal=0, rows=rows,
    )
    assert digest != catalog_batch_hash(
        preparation_id=identity, catalog_kind="canonical_dependencies", ordinal=1, rows=rows,
    )
    assert catalog_commitment(
        manifest_id="manifest", preparation_id=identity, generation=2,
        alias_count=0, canonical_dependency_count=1,
        alias_batches=[], canonical_dependency_batches=[digest],
    ) != catalog_commitment(
        manifest_id="manifest", preparation_id=identity, generation=2,
        alias_count=0, canonical_dependency_count=2,
        alias_batches=[], canonical_dependency_batches=[digest],
    )


def test_generation_projections_exclude_legacy_rows_only_when_pointer_exists():
    aliases = material_alias_projection("candidate_aliases")
    dependencies = canonical_dependency_projection("candidate_dependencies")
    assert "NOT EXISTS" in aliases and "fact_archive_active_generations" in aliases
    assert "fact_archive_prepared_material_aliases" in aliases
    assert "NOT EXISTS" in dependencies and "fact_archive_prepared_canonical_dependencies" in dependencies
    with pytest.raises(ValueError, match="projection_alias_invalid"):
        material_alias_projection("aliases;DROP TABLE x")


def _unfinished_generation(storage, tmp_path, monkeypatch, *, dependencies=None):
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    _ingest(storage)
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_directory=tmp_path / "staging",
    )
    archive.seal_partition(day)
    prepared = archive._prepare_next_page_plan(day)
    plan = prepared["_generation_plan"]
    if dependencies is not None:
        plan["dependencies"] = dependencies
    if not plan["aliases"]:
        with storage.database.session() as session:
            fact_version_id = session.execute(text(
                "SELECT id FROM market.fact_identities ORDER BY id LIMIT 1"
            )).scalar_one()
        plan["aliases"] = ({
            "fact_version_id": fact_version_id,
            "evidence_key": "coordinator-fixture",
            "series_id": storage.series_id,
            "material_hash": "a" * 64,
        },)
    claim = archive._generation.claim(
        day=day, page_ordinal=plan["page_ordinal"], manifest=plan["manifest"],
        series_catalog=plan["series"], dependencies=plan["dependencies"],
        aliases=plan["aliases"],
        canonical_dependencies=plan["canonical_dependencies"],
    )
    return archive, day, plan, claim


@pytest.mark.db
def test_generation_claim_takeover_fences_stale_worker_and_wrong_day(
        storage, tmp_path, monkeypatch):
    archive, day, plan, original = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    other_day = day - timedelta(days=1)
    with storage.database.session() as session:
        ensure_fact_payload_partition(session.connection(), other_day)
    with pytest.raises(RuntimeError, match="preparation_day_changed"):
        archive._generation.abandon(
            day=other_day, preparation_id=original["preparation"]["id"],
            fence=original["preparation"]["fence"],
        )

    contender = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_directory=tmp_path / "contender",
    )
    inputs = {
        "day": day, "page_ordinal": plan["page_ordinal"],
        "manifest": plan["manifest"], "series_catalog": plan["series"],
        "dependencies": plan["dependencies"], "aliases": plan["aliases"],
        "canonical_dependencies": plan["canonical_dependencies"],
    }
    with pytest.raises(RuntimeError, match="preparation_busy"):
        contender._generation.claim(**inputs)
    with storage.database.session() as session:
        session.execute(text("""
            UPDATE market.fact_archive_preparations
            SET lease_expires_at=clock_timestamp()-interval '1 second',
                updated_at=clock_timestamp()
            WHERE id=:id
        """), {"id": original["preparation"]["id"]})
    if original["aliases"]:
        expired_kind, expired_rows = "aliases", original["aliases"]
    else:
        expired_kind = "canonical_dependencies"
        expired_rows = original["canonical_dependencies"]
    with pytest.raises(RuntimeError, match="preparation_fence_lost"):
        archive._generation._stage_batch(
            day=day, preparation=original["preparation"],
            catalog_kind=expired_kind, ordinal=0, rows=expired_rows,
        )
    taken = contender._generation.claim(**inputs)
    assert taken["preparation"]["fence"] == original["preparation"]["fence"] + 1
    if original["aliases"]:
        kind, rows = "aliases", original["aliases"]
    else:
        kind, rows = "canonical_dependencies", original["canonical_dependencies"]
    with pytest.raises(RuntimeError, match="preparation_fence_lost"):
        archive._generation._stage_batch(
            day=day, preparation=original["preparation"], catalog_kind=kind,
            ordinal=0, rows=rows,
        )


@pytest.mark.db
def test_handled_failure_release_allows_immediate_fenced_resume(
        storage, tmp_path, monkeypatch):
    archive, day, plan, original = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    contender = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_directory=tmp_path / "contender",
    )
    inputs = {
        "day": day, "page_ordinal": plan["page_ordinal"],
        "manifest": plan["manifest"], "series_catalog": plan["series"],
        "dependencies": plan["dependencies"], "aliases": plan["aliases"],
        "canonical_dependencies": plan["canonical_dependencies"],
    }
    with pytest.raises(RuntimeError, match="preparation_busy"):
        contender._generation.claim(**inputs)
    def spent_budget():
        raise RuntimeError("spent work budget")
    archive.check_budget = spent_budget
    assert archive._generation.release(
        day=day, preparation_id=original["preparation"]["id"],
        fence=original["preparation"]["fence"],
    ) is True
    resumed = contender._generation.claim(**inputs)
    assert resumed["preparation"]["fence"] == original["preparation"]["fence"] + 1
    assert archive._generation.release(
        day=day, preparation_id=original["preparation"]["id"],
        fence=original["preparation"]["fence"],
    ) is False
    with storage.database.session() as session:
        current = session.execute(text(
            "SELECT owner_token_hash,fence,lease_expires_at > clock_timestamp() AS leased "
            "FROM market.fact_archive_preparations WHERE id=:id"
        ), {"id": original["preparation"]["id"]}).mappings().one()
    assert current["owner_token_hash"] == contender._generation.owner_token_hash
    assert current["fence"] == resumed["preparation"]["fence"]
    assert current["leased"] is True


@pytest.mark.db
def test_expired_preparation_from_older_verifier_is_abandoned_not_reused(
        storage, tmp_path, monkeypatch):
    archive, day, plan, old = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    old_version = archive._generation.verifier_version
    archive._generation.verifier_version = "fixture.verifier.next"
    inputs = {
        "day": day, "page_ordinal": plan["page_ordinal"],
        "manifest": plan["manifest"], "series_catalog": plan["series"],
        "dependencies": plan["dependencies"], "aliases": plan["aliases"],
        "canonical_dependencies": plan["canonical_dependencies"],
    }
    with pytest.raises(RuntimeError, match="preparation_busy"):
        archive._generation.claim(**inputs)
    with storage.database.session() as session:
        session.execute(text("""
            UPDATE market.fact_archive_preparations
            SET lease_expires_at=clock_timestamp()-interval '1 second',
                updated_at=clock_timestamp()
            WHERE id=:id
        """), {"id": old["preparation"]["id"]})
    replacement = archive._generation.claim(**inputs)
    assert replacement["preparation"]["generation"] == 2
    assert replacement["preparation"]["verifier_version"] == "fixture.verifier.next"
    assert replacement["preparation"]["source_binding_hash"] != old["preparation"]["source_binding_hash"]
    with storage.database.session() as session:
        rows = session.execute(text("""
            SELECT generation,state,verifier_version
            FROM market.fact_archive_preparations
            WHERE storage_day=:day AND page_ordinal=:page ORDER BY generation
        """), {"day": day, "page": plan["page_ordinal"]}).all()
        assert rows == [
            (1, "abandoned", old_version),
            (2, "building", "fixture.verifier.next"),
        ]


@pytest.mark.db
def test_ready_validation_rejects_count_preserving_catalog_change(
        storage, tmp_path, monkeypatch):
    archive, day, _plan, claim = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    assert claim["aliases"]
    archive._generation._stage_batch(
        day=day, preparation=claim["preparation"], catalog_kind="aliases",
        ordinal=0, rows=claim["aliases"],
    )
    if claim["canonical_dependencies"]:
        archive._generation._stage_batch(
            day=day, preparation=claim["preparation"],
            catalog_kind="canonical_dependencies", ordinal=0,
            rows=claim["canonical_dependencies"],
        )
    with storage.database.session() as session:
        session.execute(text(
            "ALTER TABLE market.fact_archive_prepared_material_aliases "
            "DISABLE TRIGGER trg_guard_fact_archive_prepared_material_aliases"
        ))
        session.execute(text("""
            UPDATE market.fact_archive_prepared_material_aliases
            SET material_hash=:changed WHERE preparation_id=:id
        """), {"id": claim["preparation"]["id"], "changed": "0" * 64})
        session.execute(text(
            "ALTER TABLE market.fact_archive_prepared_material_aliases "
            "ENABLE ALWAYS TRIGGER trg_guard_fact_archive_prepared_material_aliases"
        ))
    with pytest.raises(RuntimeError, match="catalog_batch_receipt_changed|root_mismatch"):
        archive._generation.mark_ready(
            day=day, preparation=claim["preparation"],
        )


@pytest.mark.db
def test_catalog_transaction_group_keeps_per_batch_receipts_and_resumes(
        storage, tmp_path, monkeypatch):
    archive, day, _plan, claim = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    template = claim["aliases"][0]
    batches = tuple((ordinal, ({
        **template,
        "evidence_key": f"grouped-catalog-{ordinal}",
    },)) for ordinal in range(4))

    outcomes = archive._generation._stage_batch_group(
        day=day, preparation=claim["preparation"],
        catalog_kind="aliases", batches=batches,
    )
    assert [(ordinal, inserted) for ordinal, _rows, inserted, _seconds in outcomes] == [
        (0, True), (1, True), (2, True), (3, True),
    ]
    resumed = archive._generation._stage_batch_group(
        day=day, preparation=claim["preparation"],
        catalog_kind="aliases", batches=batches,
    )
    assert [(ordinal, inserted) for ordinal, _rows, inserted, _seconds in resumed] == [
        (0, False), (1, False), (2, False), (3, False),
    ]
    with storage.database.session() as session:
        assert session.execute(text("""
            SELECT count(*) FROM market.fact_archive_catalog_batches
            WHERE preparation_id=:id AND catalog_kind='aliases'
        """), {"id": claim["preparation"]["id"]}).scalar_one() == 4
        assert session.execute(text("""
            SELECT count(*) FROM market.fact_archive_prepared_material_aliases
            WHERE preparation_id=:id
        """), {"id": claim["preparation"]["id"]}).scalar_one() == 4


@pytest.mark.db
def test_catalog_transaction_group_cancellation_rolls_back_whole_group(
        storage, tmp_path, monkeypatch):
    archive, day, _plan, claim = _unfinished_generation(
        storage, tmp_path, monkeypatch,
    )
    template = claim["aliases"][0]
    batches = tuple((ordinal, ({
        **template,
        "evidence_key": f"cancelled-group-{ordinal}",
    },)) for ordinal in range(4))
    calls = 0

    def cancel_during_group():
        nonlocal calls
        calls += 1
        if calls == 3:
            raise RuntimeError("fixture_group_cancelled")

    archive._generation.check_budget = cancel_during_group
    with pytest.raises(RuntimeError, match="fixture_group_cancelled"):
        archive._generation._stage_batch_group(
            day=day, preparation=claim["preparation"],
            catalog_kind="aliases", batches=batches,
        )
    with storage.database.session() as session:
        assert session.execute(text("""
            SELECT count(*) FROM market.fact_archive_catalog_batches
            WHERE preparation_id=:id AND catalog_kind='aliases'
        """), {"id": claim["preparation"]["id"]}).scalar_one() == 0
        assert session.execute(text("""
            SELECT count(*) FROM market.fact_archive_prepared_material_aliases
            WHERE preparation_id=:id
        """), {"id": claim["preparation"]["id"]}).scalar_one() == 0


@pytest.mark.db
def test_generation_migration_from_legacy_layout_is_idempotent_and_sets_reader_floor(storage):
    old_reader_body = COLD_FACT_READ_BODY.replace(
        "-- archive-generation-reader-floor-v1: older binaries must refuse this layout.\n",
        "",
    )
    with storage.database.session() as session:
        for name in reversed(FACT_ARCHIVE_GENERATION_TABLES):
            session.execute(text(f"DROP TABLE market.{name}"))
        session.execute(text(
            "CREATE OR REPLACE FUNCTION market.cold_fact_read_required"
            "(fact_id text, field_name text) RETURNS jsonb LANGUAGE plpgsql AS $qt$"
            + old_reader_body + "$qt$"
        ))
        assert session.execute(text("""
            SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname='market' AND p.proname='cold_fact_read_required'
        """)).scalar_one() == old_reader_body
        assert all(session.execute(text("SELECT to_regclass(:name)"), {
            "name": "market." + name,
        }).scalar_one_or_none() is None for name in FACT_ARCHIVE_GENERATION_TABLES)

    from portal.backend.db import catalog_checks
    first = migrate(storage.database)
    with storage.database.session() as session:
        stamp = catalog_checks.guard(session)
    second = migrate(storage.database)
    assert first == second
    with storage.database.session() as session:
        assert catalog_checks.guard(session) == stamp
    assert first["historical_rows_rewritten"] is False
    placements = first["catalog_tablespaces"]
    assert placements["fact_archive_prepared_material_aliases"]
    assert placements["fact_archive_prepared_canonical_dependencies"]
    with storage.database.session() as session:
        body = session.execute(text("""
            SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE n.nspname='market' AND p.proname='cold_fact_read_required'
        """)).scalar_one()
        assert body == COLD_FACT_READ_BODY
        assert body != old_reader_body
        assert "archive-generation-reader-floor-v1" in body
        assert all(session.execute(text("SELECT to_regclass(:name)"), {
            "name": "market." + name,
        }).scalar_one_or_none() is not None for name in FACT_ARCHIVE_GENERATION_TABLES)


@pytest.mark.db
def test_generation_guard_install_is_idempotent(storage):
    with storage.database.session() as session:
        install_fact_archive_generation_functions(session.connection())
        install_fact_archive_generation_functions(session.connection())
        triggers = session.execute(text("""
            SELECT c.relname,t.tgname,t.tgenabled
            FROM pg_trigger t
            JOIN pg_class c ON c.oid=t.tgrelid
            JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='market'
              AND c.relname=ANY(:tables)
              AND t.tgname LIKE 'trg_guard_fact_archive_%'
              AND NOT t.tgisinternal
            ORDER BY c.relname,t.tgname
        """), {"tables": list(FACT_ARCHIVE_GENERATION_TABLES)}).all()
    assert len(triggers) == 6
    assert all(enabled == "A" for _table, _trigger, enabled in triggers)
    with storage.database.session() as session:
        assert_fact_storage_contract(session.connection())


@pytest.mark.db
def test_interrupted_catalog_batch_is_resumed_then_activated_without_legacy_copy(
        storage, tmp_path, monkeypatch):
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    _ingest(storage)
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database,
        object_store=FilesystemRawArchiveObjectStore(tmp_path / "objects"),
        temporary_directory=tmp_path / "staging",
    )
    archive.seal_partition(day)
    monkeypatch.setattr(fact_archival, "legacy_material_alias", lambda row: {
        "fact_version_id": row["id"],
        "evidence_key": "generation-interruption-fixture",
        "series_id": row["series_id"],
        "material_hash": row["material_hash"],
    })
    original = archive._generation._stage_batch_group
    failed = False

    def fail_after_committed_group(**kwargs):
        nonlocal failed
        result = original(**kwargs)
        if not failed:
            failed = True
            raise RuntimeError("fixture_interrupt_after_commit")
        return result

    monkeypatch.setattr(archive._generation, "_stage_batch_group", fail_after_committed_group)
    with pytest.raises(RuntimeError, match="fixture_interrupt_after_commit"):
        archive.stage_next_page(day)
    with storage.database.session() as session:
        preparation = session.execute(text(
            "SELECT * FROM market.fact_archive_preparations WHERE storage_day=:day"
        ), {"day": day}).mappings().one()
        assert preparation["state"] == "building"
        assert session.execute(text(
            "SELECT count(*) FROM market.fact_archive_catalog_batches WHERE preparation_id=:id"
        ), {"id": preparation["id"]}).scalar_one() == 1
        assert session.execute(text(
            "SELECT count(*) FROM market.fact_archive_manifests WHERE storage_day=:day"
        ), {"day": day}).scalar_one() == 0

    monkeypatch.setattr(archive._generation, "_stage_batch_group", original)
    result = archive.stage_next_page(day)
    assert result["status"] == "page_acknowledged" and result["catalog_generation"] == 1
    with storage.database.session() as session:
        active = session.execute(text(
            "SELECT * FROM market.fact_archive_active_generations WHERE manifest_id=:id"
        ), {"id": result["manifest_id"]}).mappings().one()
        assert active["preparation_id"] == preparation["id"]
        assert session.execute(text(
            "SELECT count(*) FROM market.fact_archive_material_aliases WHERE manifest_id=:id"
        ), {"id": result["manifest_id"]}).scalar_one() == 0
        catalogs = archive._page_catalogs(session, result["manifest_id"])
        assert catalogs["series"] and len(catalogs["aliases"]) == preparation["alias_count"]
        fact_version_id = session.execute(text(
            "SELECT id FROM market.fact_identities ORDER BY id LIMIT 1"
        )).scalar_one()
        with pytest.raises(DBAPIError) as refused:
            session.execute(text(
                "INSERT INTO market.fact_archive_prepared_material_aliases "
                "(preparation_id,fact_version_id,evidence_key,batch_ordinal,series_id,material_hash) "
                "VALUES (:id,:fact,'late-valid-fk',99,:series,:hash)"
            ), {"id": preparation["id"], "fact": fact_version_id,
                 "series": storage.series_id, "hash": "f" * 64})
        assert "prepared archive insert refused" in str(refused.value.orig)


@pytest.mark.db
def test_activation_restarts_atomic_copy_across_dependency_kind_and_batch_boundaries(
        storage, tmp_path, monkeypatch):
    # Overlap the two kinds' target IDs. The second batch crosses the kind
    # boundary and the third is partial. No earlier batch may leak on failure.
    dependencies = [
        {"target_kind": kind, "target_id": f"target-{i:04d}",
         "object_key": f"{kind}/{i}", "object_sha256": f"{i:064x}"}
        for kind in ("raw_manifest", "book_checkpoint") for i in reversed(range(131))
    ]
    archive, day, _, claim = _unfinished_generation(
        storage, tmp_path, monkeypatch, dependencies=dependencies,
    )
    writer = archive._generation
    writer.stage(day=day, claim=claim, alias_batch_rows=128, dependency_batch_rows=128)
    prep = claim["preparation"]
    writer.mark_ready(day=day, preparation=prep)
    kwargs = dict(day=day, preparation_id=prep["id"], fence=prep["fence"])
    calls = 0

    def interrupt():
        nonlocal calls
        calls += 1
        if calls == 3:
            raise TimeoutError("interrupted activation")

    with monkeypatch.context() as patch:
        patch.setattr(writer, "_budget", interrupt)
        with pytest.raises(TimeoutError, match="interrupted activation"):
            writer.activate(**kwargs)
    with storage.database.session() as session:
        assert session.execute(text(
            "SELECT state FROM market.fact_archive_preparations WHERE id=:id"
        ), {"id": prep["id"]}).scalar_one() == "ready"
        assert session.execute(text(
            "SELECT count(*) FROM market.fact_archive_manifests WHERE id=:id"
        ), {"id": prep["manifest_id"]}).scalar_one() == 0
    result = writer.activate(**kwargs)
    assert writer.activate(**kwargs) == result
    with storage.database.session() as session:
        copied = session.execute(text("""
            SELECT target_kind,target_id,object_key,object_sha256
            FROM market.fact_archive_dependencies WHERE manifest_id=:id
            ORDER BY target_kind,target_id
        """), {"id": prep["manifest_id"]}).mappings().all()
    assert copied == sorted(dependencies, key=lambda d: (d["target_kind"], d["target_id"]))


@pytest.mark.db
@pytest.mark.parametrize("lose_fence", [False, True])
def test_new_claim_lease_starts_after_holds_without_reclaiming_a_lost_fence(
        storage, tmp_path, monkeypatch, lose_fence):
    # Advance only the private preparation past its original lease. This
    # exercises an overlong hold write without sleeping or altering DB clocks.
    from sqlalchemy import event

    expired = []

    def expire(conn, cursor, statement, *_):
        if expired or not statement.strip().startswith(
                "INSERT INTO market.fact_archive_preparation_dependencies"):
            return
        expired.append(conn.execute(text("""
            UPDATE market.fact_archive_preparations
            SET lease_expires_at=clock_timestamp()-interval '1 second'
            WHERE state='building' RETURNING id
        """)).scalar_one())
        if lose_fence:
            conn.execute(text("""
                UPDATE market.fact_archive_preparations SET fence=fence+1 WHERE id=:id
            """), {"id": expired[0]})

    dependencies = [{"target_kind": "raw_manifest", "target_id": "hold",
                     "object_key": "objects/hold", "object_sha256": "a" * 64}]
    engine = storage.database._engine
    event.listen(engine, "after_cursor_execute", expire)
    try:
        if lose_fence:
            with pytest.raises(RuntimeError, match="preparation_fence_lost"):
                _unfinished_generation(storage, tmp_path, monkeypatch, dependencies=dependencies)
        else:
            archive, day, _, claim = _unfinished_generation(
                storage, tmp_path, monkeypatch, dependencies=dependencies)
    finally:
        event.remove(engine, "after_cursor_execute", expire)
    assert len(expired) == 1
    with storage.database.session() as session:
        persisted = session.execute(text("""
            SELECT fence, lease_expires_at, lease_expires_at > clock_timestamp() AS live
            FROM market.fact_archive_preparations WHERE id=:id
        """), {"id": expired[0]}).one_or_none()
        count = session.scalar(text("""
            SELECT count(*) FROM market.fact_archive_preparation_dependencies
            WHERE preparation_id=:id
        """), {"id": expired[0]})
    if lose_fence:
        assert persisted is None and count == 0
        return
    assert persisted.live and persisted.fence == 1 and count == 1
    assert persisted.lease_expires_at == claim["preparation"]["lease_expires_at"]
    ready = archive._generation.stage(
        day=day, claim=claim, alias_batch_rows=128, dependency_batch_rows=128)
    assert ready["state"] == "ready"


@pytest.mark.db
def test_same_owner_cannot_revive_expired_visible_fence(storage, tmp_path, monkeypatch):
    archive, day, plan, original = _unfinished_generation(storage, tmp_path, monkeypatch)
    writer = archive._generation
    prep = original["preparation"]
    assert writer.release(day=day, preparation_id=prep["id"], fence=prep["fence"])
    claim = writer.claim(day=day, page_ordinal=plan["page_ordinal"], manifest=plan["manifest"],
                         series_catalog=plan["series"], dependencies=plan["dependencies"],
                         aliases=plan["aliases"], canonical_dependencies=plan["canonical_dependencies"])
    assert claim["preparation"]["fence"] == prep["fence"] + 1
    with pytest.raises(RuntimeError, match="preparation_fence_lost"):
        writer._stage_batch(day=day, preparation=prep, catalog_kind="aliases",
                            ordinal=0, rows=original["aliases"])
    ready = writer.stage(day=day, claim=claim, alias_batch_rows=128, dependency_batch_rows=128)
    assert writer.mark_ready(day=day, preparation=claim["preparation"]) == ready
    with pytest.raises(RuntimeError, match="preparation_fence_lost"):
        writer.mark_ready(day=day, preparation=prep)
    with pytest.raises(RuntimeError, match="preparation_not_activatable"):
        writer.activate(day=day, preparation_id=prep["id"], fence=prep["fence"])


@pytest.mark.db
@pytest.mark.parametrize("cancel_at", [2, 5], ids=["before-second-hold-group", "before-commit"])
def test_hold_budget_cancellation_rolls_back_then_retries_exactly(
        storage, tmp_path, monkeypatch, cancel_at):
    from portal.backend.service.storage.repos.fact_archive_generation import ArchiveGenerationCoordinator

    # Three hold groups, then a check before and after issuing the lease.
    checks = 0
    claim = ArchiveGenerationCoordinator.claim

    def interrupt():
        nonlocal checks
        checks += 1
        if checks == cancel_at:
            raise TimeoutError("claim budget exhausted")

    def interrupt_then_retry(writer, **inputs):
        with monkeypatch.context() as patch:
            patch.setattr(writer, "check_budget", interrupt)
            with pytest.raises(TimeoutError, match="claim budget exhausted"):
                claim(writer, **inputs)
        with storage.database.session() as session:
            assert session.scalar(text("SELECT count(*) FROM market.fact_archive_preparations")) == 0
            assert session.scalar(text("SELECT count(*) FROM market.fact_archive_preparation_dependencies")) == 0
        return claim(writer, **inputs)

    monkeypatch.setattr(ArchiveGenerationCoordinator, "claim", interrupt_then_retry)
    dependencies = [{"target_kind": "raw_manifest", "target_id": f"hold-{i:04d}",
                     "object_key": f"raw/{i}", "object_sha256": f"{i:064x}"} for i in range(257)]
    _, _, _, result = _unfinished_generation(storage, tmp_path, monkeypatch, dependencies=dependencies)
    assert checks == cancel_at and result["preparation"]["generation"] == 1
    with storage.database.session() as session:
        holds = session.execute(text("""
            SELECT target_kind,target_id,object_key,object_sha256 FROM market.fact_archive_preparation_dependencies
            WHERE preparation_id=:id ORDER BY target_id
        """), {"id": result["preparation"]["id"]}).mappings().all()
        assert holds == dependencies


@pytest.mark.db
def test_visible_lease_expiration_inside_receipt_batch_rolls_back(storage, tmp_path, monkeypatch):
    archive, day, _, claim = _unfinished_generation(storage, tmp_path, monkeypatch)
    writer = archive._generation
    stage_batch = writer._stage_batch_in_session

    def expire(**kwargs):
        inserted = stage_batch(**kwargs)
        kwargs["session"].execute(text("""
            UPDATE market.fact_archive_preparations SET lease_expires_at=clock_timestamp()
            WHERE id=:id
        """), {"id": kwargs["row"]["id"]})
        return inserted

    monkeypatch.setattr(writer, "_stage_batch_in_session", expire)
    with pytest.raises(RuntimeError, match="preparation_fence_lost"):
        writer.stage(day=day, claim=claim, alias_batch_rows=128, dependency_batch_rows=128)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.fact_archive_catalog_batches")) == 0
        assert session.scalar(text("SELECT count(*) FROM market.fact_archive_prepared_material_aliases")) == 0
