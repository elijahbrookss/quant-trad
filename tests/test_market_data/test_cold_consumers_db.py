from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import text

from market_data.normalization import NormalizationFormula, NormalizationInput, NormalizationSpec, evaluate_normalization
from portal.backend.db import MarketNormalizationSpecRecord
from portal.backend.service.storage.repos import collector_operations, market_data, market_structure, normalization
from tests.test_market_data.test_fact_storage_tiers_db import (
    BASE, _ingest, _placement, _read, _verified_cold_fixture, storage,
)
from tests.test_market_data.test_fact_reclamation_db import _prepare

pytestmark = pytest.mark.db


@pytest.mark.parametrize("kind", ["canonical", "legacy", "numeric"])
def test_verified_cold_material_witness_ignores_locked_legacy_aliases(storage, tmp_path, monkeypatch, kind):
    from market_data.archive import FilesystemRawArchiveObjectStore
    from portal.backend.db.cold_history_models import COLD_HISTORY_LAYOUT_VERSION
    from portal.backend.db.cold_retirement_schema import prepare_cold_dependency_bindings
    from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
    from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
    from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
    from tests.test_market_data.test_canonical_cold_activate_db import _configure_fixture_catalog
    from tests.test_market_data.test_fact_derived_retention_db import _archive_day

    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    fact = replace(storage.fact, provenance={
        "custom_old_key": {"legacy_material_hash": "b" * 64},
        "numeric_old_key": {"legacy_material_hash": int("7" * 64)},
    })
    _ingest(storage, fact)
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    reader = PostgresCanonicalFactStorageRepository(
        object_store_factory=lambda: store, read_cache_factory=lambda: None,
    )
    monkeypatch.setattr(market_data, "canonical_fact_storage_repository", reader)
    archive = PostgresCanonicalFactArchiveRepository(database=storage.database,
        object_store=store, temporary_directory=tmp_path / "staging")
    _archive_day(archive, day)
    with storage.database.session() as session:
        identity = session.scalar(text("""
            SELECT control.system_identifier::text || '/' || db.oid::text
            FROM pg_control_system() AS control CROSS JOIN pg_database AS db
            WHERE db.datname=current_database()
        """))
        _configure_fixture_catalog(session.connection(), identity, store.root)
        prepare_cold_dependency_bindings(session.connection())
        session.execute(text("UPDATE market.fact_storage_state SET layout_version=:layout"),
                        {"layout": COLD_HISTORY_LAYOUT_VERSION})
    reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "cold_page_admitted"
    assert reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
    material, key = {
        "canonical": (fact.material_hash, None),
        "legacy": ("b" * 64, "custom_old_key"),
        "numeric": ("7" * 64, "numeric_old_key"),
    }[kind]
    with storage.database._engine.begin() as blocker:
        blocker.exec_driver_sql("LOCK TABLE market.fact_archive_material_aliases IN ACCESS EXCLUSIVE MODE")
        with storage.database.session() as session:
            session.execute(text("SET LOCAL lock_timeout = '250ms'"))
            assert reader.material_witness_exists(session, series_ids=[storage.series_id],
                material_hash=material, evidence_key=key, include_canonical=kind == "canonical")


def test_collector_recent_facts_survive_physical_reclamation(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(collector_operations, "db", storage.database)
    day, archive, reclaimer = _prepare(storage, tmp_path, monkeypatch)
    monkeypatch.setattr(collector_operations, "canonical_fact_storage_repository", market_data.canonical_fact_storage_repository)
    operations = collector_operations.PostgresCollectorOperationsRepository()
    before = operations.recent_facts(series_ids=[storage.series_id], limit=1)
    assert len(before) == 1
    reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert operations.recent_facts(series_ids=[storage.series_id], limit=1) == before



def test_collector_recent_facts_rank_latest_active_revisions_across_series(storage, monkeypatch):
    monkeypatch.setattr(collector_operations, "db", storage.database)
    operations = collector_operations.PostgresCollectorOperationsRepository()
    _ingest(storage)
    revised = replace(storage.fact, payload={**storage.fact.payload, "rate": "0.2", "raw_rate": "0.2"},
                      accepted_at=BASE + timedelta(seconds=30), known_at=BASE + timedelta(seconds=30))
    _ingest(storage, revised)
    dropped = replace(storage.fact, observation_key="removed",
                      accepted_at=BASE + timedelta(seconds=40), known_at=BASE + timedelta(seconds=40))
    _ingest(storage, dropped)
    _ingest(storage, replace(dropped, state="invalidated",
                            accepted_at=BASE + timedelta(seconds=50), known_at=BASE + timedelta(seconds=50)))
    from portal.backend.db import InstrumentRecord

    with storage.database.session() as session:
        session.add(InstrumentRecord(
            id="storage-fixture-other", datasource="TEST", exchange="ISOLATED",
            symbol="ETH-TEST", instrument_type="spot", can_short=False,
            short_requires_borrow=False, has_funding=False, extra_metadata={},
        ))
    other = storage.repo.register_series(
        instrument_id="storage-fixture-other", fact_type=storage.fact.fact_type,
        timeframe_seconds=None, contract_version="derivatives.funding_rate.v2",
    )
    for seconds in (10, 20):
        storage.repo.ingest_facts(
            series_id=other, source_id=storage.source_id,
            facts=[replace(storage.fact, observation_key=f"other-{seconds}",
                           accepted_at=BASE + timedelta(seconds=seconds),
                           known_at=BASE + timedelta(seconds=seconds))],
        )
    rows = operations.recent_facts(series_ids=[other, storage.series_id, other], limit=2)
    assert [row["observation_key"] for row in rows] == ["funding-fixture", "other-20"]
    assert rows[0]["revision"] == 2
    assert rows[0]["payload"]["rate"] == "0.2"
    assert [row["observation_key"] for row in operations.recent_facts(
        series_ids=[storage.series_id, other], limit=500,
    )] == ["funding-fixture", "other-20", "other-10"]
    assert operations.recent_facts(series_ids=[]) == []


def test_observation_lookup_keeps_dated_revisions_and_ignores_retired_identities(storage, monkeypatch):
    from portal.backend.service.storage.repos.fact_storage import HOT_OBSERVATION_HEADERS

    monkeypatch.setattr(market_structure, "db", storage.database)
    _placement(monkeypatch, storage.today - timedelta(days=2))
    _ingest(storage)
    _placement(monkeypatch, storage.today)
    corrected = replace(storage.fact, payload={**storage.fact.payload, "rate": "0.2", "raw_rate": "0.2"},
                        accepted_at=BASE + timedelta(seconds=1), known_at=BASE + timedelta(seconds=1))
    assert _ingest(storage, corrected).corrected_count == 1
    params = {"series": storage.series_id, "key": corrected.observation_key}
    sql = """
        SELECT id, revision, material_hash, row_hash, market_commit_seq
        FROM {} AS h WHERE series_id=:series AND observation_key=:key ORDER BY revision DESC
    """
    with storage.database.session() as session:
        expected = session.execute(text(sql.format("market.fact_versions")), params).all()
        assert [row.revision for row in expected] == [2, 1]
        assert session.execute(text(sql.format(HOT_OBSERVATION_HEADERS)), params).all() == expected
        # Model identity cleanup lag without changing any real header or guard.
        session.execute(text("""
            CREATE TEMP TABLE pending_ids ON COMMIT DROP AS
            SELECT * FROM market.fact_identities
        """))
        session.execute(text("""
            INSERT INTO pending_ids (id, storage_day, series_id, observation_key, revision)
            VALUES ('no-header', CURRENT_DATE, :series, :key, 3)
        """), params)
        pending = HOT_OBSERVATION_HEADERS.replace("market.fact_identities", "pending_ids")
        assert session.execute(text(sql.format(pending)), params).all() == expected
        session.execute(text("UPDATE pending_ids SET storage_day=storage_day+1 WHERE revision=2"))
        assert session.execute(text(sql.format(pending)), params).all() == expected[1:]
        session.execute(text("UPDATE pending_ids SET storage_day=storage_day-1, revision=4 WHERE revision=2"))
        assert session.execute(text(sql.format(pending)), params).all() == expected[1:]
    heads = market_structure.PostgresMarketStructureRepository._canonical_heads(
        series_id=storage.series_id, observation_keys=[corrected.observation_key] + [f"absent-{i}" for i in range(511)],
    )
    assert list(heads) == [corrected.observation_key]
    assert heads[corrected.observation_key]["row_hash"] == expected[0].row_hash


def test_collector_recent_fact_plan_seeks_short_suffix(storage):
    # The exact production header query runs against a disposable large relation.
    # Hydration is separately covered by the hot/cold reclamation regression.
    _ingest(storage)
    query = collector_operations.RECENT_FACTS_SQL.replace(
        "market.fact_versions", "recent_facts_fixture"
    ).replace("market.fact_identities", "recent_ids_fixture")
    with storage.database.session() as session:
        session.execute(text("""
            CREATE TEMP TABLE recent_facts_fixture ON COMMIT DROP AS
            SELECT versions.* FROM market.fact_versions versions CROSS JOIN generate_series(1, 100000)
        """))
        session.execute(text("""
            UPDATE recent_facts_fixture SET id=ctid::text, observation_key=ctid::text
        """))
        session.execute(text("""
            CREATE INDEX recent_facts_fixture_accepted
            ON recent_facts_fixture(series_id, accepted_at, market_commit_seq)
        """))
        session.execute(text("""
            CREATE UNIQUE INDEX recent_facts_fixture_pk ON recent_facts_fixture(id, storage_day)
        """))
        session.execute(text("""
            CREATE TEMP TABLE recent_ids_fixture ON COMMIT DROP AS
            SELECT series_id, observation_key, revision, id, storage_day FROM recent_facts_fixture
        """))
        session.execute(text("""
            CREATE UNIQUE INDEX recent_ids_revision
            ON recent_ids_fixture(series_id, observation_key, revision)
        """))
        session.execute(text("ANALYZE recent_ids_fixture"))
        session.execute(text("ANALYZE recent_facts_fixture"))
        params = {"series_ids": [storage.series_id], "limit": 10}
        assert len(session.execute(text(query), params).all()) == 10
        plan = session.execute(
            text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query), params,
        ).scalar_one()

        def nodes(node):
            yield node
            for child in node.get("Plans", []):
                yield from nodes(child)

        scans = [node for node in nodes(plan[0]["Plan"])
                 if node.get("Relation Name") in {"recent_facts_fixture", "recent_ids_fixture"}]
        assert {node["Relation Name"] for node in scans} == {"recent_facts_fixture", "recent_ids_fixture"}
        assert all("Index" in node["Node Type"] for node in scans)
        assert sum(node["Actual Rows"] * node["Actual Loops"] for node in scans) < 100

def test_collector_telemetry_preserves_active_revision_semantics(storage, monkeypatch):
    monkeypatch.setattr(collector_operations, "db", storage.database)
    operations = collector_operations.PostgresCollectorOperationsRepository()
    assert operations.fact_series_telemetry(series_ids=[]) == {}
    assert operations.fact_series_telemetry(series_ids=[storage.series_id]) == {}
    _ingest(storage)
    _ingest(storage, replace(storage.fact, state="invalidated",
                            accepted_at=BASE + timedelta(seconds=50),
                            known_at=BASE + timedelta(seconds=50)))
    result = operations.fact_series_telemetry(series_ids=[storage.series_id] * 2)
    assert len(result) == 1
    # Later invalidation does not erase the earlier active revision's telemetry.
    assert result[storage.series_id]["last_observation_time"] == BASE.isoformat()
    assert result[storage.series_id]["last_accepted_at"] == storage.fact.accepted_at.isoformat()
    assert result[storage.series_id]["accepted_last_minute"] == 0
    assert result[storage.series_id]["accepted_last_five_minutes"] == 0


def test_collector_telemetry_window_boundaries_and_indexed_history(storage):
    query = collector_operations.FACT_SERIES_TELEMETRY_SQL.replace(
        "market.fact_versions", "telemetry_fixture"
    )
    with storage.database.session() as session:
        session.execute(text("""
            CREATE TEMP TABLE telemetry_fixture (
                series_id bigint NOT NULL, observation_time timestamptz NOT NULL,
                accepted_at timestamptz NOT NULL, state text NOT NULL
            ) ON COMMIT DROP;
            INSERT INTO telemetry_fixture
            SELECT 1, now() - interval '30 days', now() - interval '30 days', 'active'
            FROM generate_series(1, 10000);
            INSERT INTO telemetry_fixture VALUES
                (1, now() - interval '2 days', now(), 'active'),
                (1, now() - interval '2 days', now() + interval '1 second', 'active'),
                (1, now() - interval '2 days', now() + interval '2 seconds', 'invalidated'),
                (1, now() - interval '1 day', now() - interval '1 minute', 'active'),
                (1, now(), now() - interval '5 minutes', 'active'),
                (1, now() + interval '1 day', now() + interval '1 day', 'invalidated'),
                (2, now(), now(), 'invalidated'),
                (3, now() - interval '1 day', now() - interval '1 day', 'active');
            CREATE INDEX telemetry_fixture_observation
                ON telemetry_fixture(series_id, observation_time DESC);
            CREATE INDEX telemetry_fixture_acceptance
                ON telemetry_fixture(series_id, accepted_at);
            ANALYZE telemetry_fixture;
        """))
        params = {"series_ids": [1, 2, 3, 4]}
        actual = session.execute(text(query), params).mappings().all()
        expected = session.execute(text("""
            SELECT series_id,
                max(observation_time) FILTER (WHERE state = 'active') AS last_observation_time,
                max(accepted_at) FILTER (WHERE state = 'active') AS last_accepted_at,
                count(*) FILTER (WHERE state = 'active' AND accepted_at >= now() - interval '1 minute') AS accepted_last_minute,
                count(*) FILTER (WHERE state = 'active' AND accepted_at >= now() - interval '5 minutes') AS accepted_last_five_minutes
            FROM telemetry_fixture WHERE series_id = ANY(:series_ids) GROUP BY series_id
        """), params).mappings().all()
        assert {row["series_id"]: dict(row) for row in actual} == {
            row["series_id"]: dict(row) for row in expected
        }
        by_id = {row["series_id"]: row for row in actual}
        assert by_id[1]["accepted_last_minute"] == 3
        assert by_id[1]["accepted_last_five_minutes"] == 4
        assert by_id[2]["last_accepted_at"] is None
        assert by_id[2]["accepted_last_five_minutes"] == 0
        assert by_id[3]["last_accepted_at"] is not None
        assert by_id[3]["accepted_last_five_minutes"] == 0
        assert 4 not in by_id
        plan = session.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query), params).scalar_one()

        def nodes(node):
            yield node
            for child in node.get("Plans", []):
                yield from nodes(child)

        scans = [node for node in nodes(plan[0]["Plan"])
                 if node.get("Relation Name") == "telemetry_fixture"]
        assert scans and all("Index" in node["Node Type"] for node in scans)
        assert sum((node["Actual Rows"] + node.get("Rows Removed by Filter", 0))
                   * node["Actual Loops"] for node in scans) < 100


def _normalization_spec():
    return NormalizationSpec(
        feature_name="cold_funding", semantic_version="1.0.0",
        input_fact_type="derivatives.funding_rate", output_fact_type="market.normalized.cold_funding",
        formula=NormalizationFormula.BASIS_POINTS, units="bps",
        window_seconds=None, minimum_observations=0, warmup_observations=0,
    )


def test_normalization_source_noop_and_causal_guards_survive_cooling(storage, tmp_path, monkeypatch):
    monkeypatch.setattr(normalization, "db", storage.database)
    repo = normalization.PostgresNormalizationRepository()
    spec = repo.register_spec(_normalization_spec())
    output_series = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type=spec.output_fact_type,
        timeframe_seconds=None, contract_version=f"market.normalized_feature.v1/{spec.spec_id}",
    )
    _ingest(storage)
    _ingest(storage, replace(storage.fact, payload={**storage.fact.payload, "rate": "0.2", "raw_rate": "0.2"},
                            accepted_at=BASE + timedelta(seconds=2), known_at=BASE + timedelta(seconds=2)))
    source = _read(storage)[0]
    evidence = NormalizationInput(
        source_series_id=storage.series_id, effective_at=BASE, known_at=source.fact.known_at,
        market_commit_seq=source.market_commit_seq, material_hash=source.fact.material_hash,
        value=Decimal(source.fact.payload["rate"]),
    )
    fact = evaluate_normalization(spec, [evidence], output_series_id=output_series)[0]
    assert repo.ingest([fact]).inserted_count == 1
    before = repo.read_records(series_id=output_series, start=BASE, end=BASE + timedelta(days=1))

    def check_guards():
        assert repo.list_specs() == (spec,)
        assert repo.ingest([fact]).noop_count == 1
        assert repo.read_records(series_id=output_series, start=BASE, end=BASE + timedelta(days=1)) == before
        for stale in (replace(fact, input_watermark=fact.input_watermark - 1),
                      replace(fact, known_at=fact.known_at - timedelta(seconds=1))):
            with pytest.raises(RuntimeError, match="market_normalized_ingest_stale"):
                repo.ingest([stale])
        with pytest.raises(RuntimeError, match="one evidence watermark"):
            repo.ingest([replace(fact, input_fingerprint="b" * 64)])
        with pytest.raises(RuntimeError, match="identical inputs"):
            repo.ingest([replace(fact, value=Decimal("999"))])
        with pytest.raises(ValueError, match="canonical source witness is missing"):
            repo.ingest([replace(fact, source_material_hashes=("c" * 64,))])

    check_guards()
    archive_path = _verified_cold_fixture(storage, tmp_path, monkeypatch)
    monkeypatch.setattr(normalization, "canonical_fact_storage_repository", market_data.canonical_fact_storage_repository)
    check_guards()
    # A server-side ID cursor must permit nested hydration queries on this
    # same connection and preserve its selected order over multiple batches.
    from market_data import fact_archive
    original = fact_archive.pq.ParquetFile
    decodes = []
    def decode(*args, **kwargs):
        decodes.append(True)
        return original(*args, **kwargs)
    with monkeypatch.context() as proof:
        proof.setattr(fact_archive.pq, "ParquetFile", decode)
        for request in range(2):
            with storage.database.session() as session:
                expected = session.execute(text("SELECT id FROM market.fact_versions ORDER BY market_commit_seq DESC")).scalars().all()
                assert len(expected) > 1
                with market_data.canonical_fact_storage_repository.stream_rows_by_ids(
                    session, text("SELECT id FROM market.fact_versions ORDER BY market_commit_seq DESC"), batch_size=1,
                ) as rows:
                    assert [row["id"] for row in rows] == expected
            assert len(decodes) == request + 1
    archive_path.write_bytes(b"corrupt test archive")
    with pytest.raises(RuntimeError, match="checksum_mismatch"):
        repo.ingest([fact])


def test_legacy_witness_and_referenced_spec_guard_survive_cooling(storage, tmp_path, monkeypatch, caplog):
    monkeypatch.setattr(normalization, "db", storage.database)
    repo = normalization.PostgresNormalizationRepository()
    spec = _normalization_spec()
    legacy_id = "nsp_" + spec.spec_hash[:40]
    material = {key: value for key, value in spec.material().items() if key != "schema_version"}
    with storage.database.session() as session:
        session.add(MarketNormalizationSpecRecord(id=legacy_id, spec_hash=spec.spec_hash, **material))
    assert repo.list_specs() == ()
    # An external event name alone is not the old provenance-reference test.
    unreferenced = replace(storage.fact, external_event_group_key=legacy_id,
                           provenance={"_qt_normalization_evidence": {"spec_id": ["opaque_not_a_spec"]}})
    _ingest(storage, unreferenced)
    assert repo.list_specs() == ()
    _ingest(storage, replace(unreferenced, provenance={
        "custom_old_key": {"legacy_material_hash": "b" * 64},
        "numeric_old_key": {"legacy_material_hash": int("7" * 64)},
        "_qt_normalization_evidence": {"spec_id": legacy_id},
    }))

    def check_guards():
        with pytest.raises(RuntimeError, match="legacy_identity_referenced"):
            repo.list_specs()
        with storage.database.session() as session:
            reader = market_data.canonical_fact_storage_repository
            assert reader.material_witness_exists(session, series_ids=[storage.series_id], material_hash="b" * 64)
            assert reader.material_witness_exists(session, series_ids=[storage.series_id], material_hash="7" * 64)
            assert reader.material_witness_exists(session, series_ids=[storage.series_id],
                material_hash="b" * 64, evidence_key="custom_old_key", include_canonical=False)
            assert reader.material_witness_exists(session, series_ids=[storage.series_id],
                material_hash="7" * 64, evidence_key="numeric_old_key", include_canonical=False)
            assert not reader.material_witness_exists(session, series_ids=[storage.series_id], material_hash="c" * 64)
            assert not reader.material_witness_exists(session, series_ids=[storage.series_id], material_hash="b" * 64,
                                                      evidence_key="_qt_bbo_evidence", include_canonical=False)

    check_guards()
    _verified_cold_fixture(storage, tmp_path, monkeypatch)
    monkeypatch.setattr(normalization, "canonical_fact_storage_repository", market_data.canonical_fact_storage_repository)
    check_guards()
    assert "canonical_material_unindexed_cold_search" in caplog.text
    assert "market_normalization_legacy_reference_scan" in caplog.text


def _persist_reader_fixture(storage, series_id, facts):
    # This fixture exercises canonical read semantics, not fenced stream/raw
    # archive admission. Production L2 ingestion still requires its owner;
    # reference lifetime/admission has its own real-archive database proofs.
    from unittest.mock import patch
    run_id = str(uuid4())
    storage.repo._start_ingestion_run(
        run_id=run_id, source_id=storage.source_id, request={"fixture": "cold_reader"},
        source_revision=None, requested_start=BASE, requested_end=BASE + timedelta(days=1),
        requested_count=len(facts),
    )
    with patch("portal.backend.service.storage.repos.fact_references.lock_canonical_raw_references"):
        return storage.repo._ingest_canonical_rows(
            run_id=run_id, series_id=series_id, rows=facts, allow_corrections=True,
        )


def test_book_sources_replay_and_trade_flow_status_survive_cooling(storage, tmp_path, monkeypatch):
    from market_data.canonical_adapters import canonicalize_l2_snapshot, canonicalize_trade_flow
    from market_data.market_state import DEPTH_FACT_TYPE, DEPTH_FACT_VERSION
    from market_data.order_book import Level2BookReconstructor
    from market_data.structure import MarketSide
    from tests.test_market_data.test_market_state_phase3 import _aggregate, _trade
    from tests.test_market_data.test_order_book_phase2 import _contract, _snapshot
    from tests.test_market_data.test_structured_dataset_revision_identity_db import _book_feature_revisions

    monkeypatch.setattr(market_structure, "db", storage.database)
    book_series = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type="market.l2_book", timeframe_seconds=None,
        contract_version="market.l2_book.v1",
    )
    flow_series = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type="market.trade_flow", timeframe_seconds=1,
        contract_version="market.trade_flow.v1",
    )
    bbo_series = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type="market.bbo", timeframe_seconds=1,
        contract_version="market.bbo.v1",
    )
    depth_series = storage.repo.register_series(
        instrument_id="storage-fixture", fact_type=DEPTH_FACT_TYPE, timeframe_seconds=1,
        contract_version=DEPTH_FACT_VERSION,
    )
    snapshot = Level2BookReconstructor(series_id=book_series, contract=_contract()).process(_snapshot()).snapshot
    book = canonicalize_l2_snapshot(snapshot, source=storage.fact.source)
    _persist_reader_fixture(storage, book_series, [book])
    aggregate = _aggregate((_trade("one", offset="0.1", side=MarketSide.BUY, price="100", receive_ordinal=1),))
    flow = canonicalize_trade_flow(aggregate, source=storage.fact.source)
    _persist_reader_fixture(storage, flow_series, [flow])
    incomplete = replace(aggregate, aggregate_complete=False, known_at=aggregate.known_at + timedelta(seconds=1))
    _persist_reader_fixture(storage, flow_series, [canonicalize_trade_flow(incomplete, source=storage.fact.source)])
    position = book.provenance["_qt_l2_evidence"]
    bbo, _ = _book_feature_revisions(
        source=storage.fact.source, l2_series_id=book_series, bbo_series_id=bbo_series,
        depth_series_id=depth_series, definition_id=position["definition_id"],
        session_id=position["session_id"], receive_ordinal=1,
    )
    _persist_reader_fixture(storage, bbo_series, [bbo])
    revised_bbo, _ = _book_feature_revisions(
        source=storage.fact.source, l2_series_id=book_series, bbo_series_id=bbo_series,
        depth_series_id=depth_series, definition_id=position["definition_id"],
        session_id=position["session_id"], receive_ordinal=2,
    )
    _persist_reader_fixture(storage, bbo_series, [revised_bbo])
    legacy_bbo_hash = bbo.provenance["_qt_bbo_evidence"]["legacy_material_hash"]
    assert legacy_bbo_hash != bbo.material_hash
    repo = market_structure.PostgresMarketStructureRepository()

    def check_sources():
        with storage.database.session() as session:
            market_structure._require_book_state_source(
                session, series_id=book_series, position=position,
                validity_interval_id=snapshot.validity_interval_id, state_hash=snapshot.state_hash,
            )
            for invalid in ({**position, "receive_ordinal": 999}, {**position, "session_id": "other"}):
                with pytest.raises(ValueError, match="acknowledged book state is missing"):
                    market_structure._require_book_state_source(
                        session, series_id=book_series, position=invalid,
                        validity_interval_id=snapshot.validity_interval_id, state_hash=snapshot.state_hash,
                    )
            with pytest.raises(ValueError, match="acknowledged book state is missing"):
                market_structure._require_book_state_source(
                    session, series_id=book_series, position=position,
                    validity_interval_id=snapshot.validity_interval_id, state_hash="0" * 64,
                )
            # Typed source admission can still witness an older revision.
            market_structure._require_canonical_typed_material_source(
                session, series_id=bbo_series, material_hash=legacy_bbo_hash,
                evidence_key="_qt_bbo_evidence",
            )
            with pytest.raises(ValueError, match="canonical typed source material is missing"):
                market_structure._require_canonical_typed_material_source(
                    session, series_id=bbo_series, material_hash=bbo.material_hash,
                    evidence_key="_qt_bbo_evidence",
                )
            rows, status = market_structure._trade_flow_archive_status(session, [flow_series])
            assert status == {"state": "complete"}
            return rows

    # A full archive request shares one observation across roots with
    # different commit and knowledge cuts. Neither cut may leak across roots.
    from portal.backend.service.storage.repos.fact_book_admission import _hot_book_position_ids

    with storage.database.session() as session:
        identity, seq, known = session.execute(text("""
            SELECT id, market_commit_seq, known_at FROM market.fact_versions WHERE series_id=:series
        """), {"series": book_series}).one()
        roots = {str(i): dict(root_id=str(i), series_id=book_series, observation_key=book.observation_key,
                              commit_seq=seq - 1 if i % 3 == 1 else seq,
                              known_at=known - timedelta(microseconds=1) if i % 3 == 2 else known) for i in range(128)}
        matches, count = _hot_book_position_ids(
            session, roots, max_rows=128, check_budget=None, budget_error="unexpected_overflow",
        )
        assert dict(matches) == {str(i): [identity] for i in range(0, 128, 3)}
        assert count == len(matches)

    before = check_sources()
    assert before[0]["bucket_count"] == 1
    assert before[0]["complete_bucket_count"] == 0
    assert before[0]["incomplete_bucket_count"] == 1
    replay_args = dict(definition_id=position["definition_id"], session_id=position["session_id"],
                       snapshot_ids=[snapshot.snapshot_id], batch_ids=[], final_state_hash=snapshot.state_hash)
    with pytest.raises(RuntimeError, match="market_book_replay_reconciliation_failed"):
        repo.reconcile_book_replay(**{**replay_args, "final_state_hash": None})
    replay_before = repo.reconcile_book_replay(**replay_args)
    _verified_cold_fixture(storage, tmp_path, monkeypatch)
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", market_data.canonical_fact_storage_repository)
    assert check_sources() == before
    assert repo.reconcile_book_replay(**replay_args) == replay_before
    # Recovery fold reads the archived suffix; a repeated fold adds nothing.
    with storage.database.session() as session:
        market_structure._advance_book_fact_rollup(session, series_id=book_series, expected_new_fact_count=1)
        market_structure._advance_book_fact_rollup(session, series_id=book_series, expected_new_fact_count=0)
        assert session.execute(text("SELECT snapshot_count FROM market.book_operational_rollups WHERE series_id=:id"),
                               {"id": book_series}).scalar_one() == 1
    _placement(monkeypatch, storage.today + timedelta(days=1))
    newest = replace(aggregate, known_at=aggregate.known_at + timedelta(seconds=2))
    _persist_reader_fixture(storage, flow_series, [canonicalize_trade_flow(newest, source=storage.fact.source)])
    after = check_sources()[0]
    assert (after["bucket_count"], after["complete_bucket_count"], after["incomplete_bucket_count"]) == (1, 1, 0)


def test_keyed_hot_material_witness_seeks_provenance_index(storage, monkeypatch):
    """Exercise the repository's exact fast query against a large disposable fixture."""
    import hashlib
    from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository

    wanted = hashlib.md5(b"7777").hexdigest()
    reader = PostgresCanonicalFactStorageRepository()
    monkeypatch.setattr(reader, "read_rows_by_ids", lambda _session, ids: {
        identity: {"id": identity, "series_id": 1, "material_hash": "other",
                   "provenance": {"_qt_test_evidence": {"legacy_material_hash": wanted}}}
        for identity in ids
    })
    with storage.database.session() as session:
        session.execute(text("""
            CREATE TEMP TABLE witness_headers ON COMMIT DROP AS
            SELECT n::text AS id, current_date AS storage_day, 1 AS series_id
            FROM generate_series(1, 10000) n
        """))
        session.execute(text("CREATE UNIQUE INDEX witness_headers_id ON witness_headers(id)"))
        session.execute(text("""
            CREATE TEMP TABLE witness_payloads ON COMMIT DROP AS
            SELECT id, storage_day, jsonb_build_object('_qt_test_evidence',
                jsonb_build_object('legacy_material_hash',md5(id))) AS provenance
            FROM witness_headers
        """))
        # Containment can admit structural supersets. The residual exact-text
        # predicate must exclude arrays before the candidate is hydrated.
        session.execute(text("""
            UPDATE witness_payloads SET provenance=jsonb_build_object('_qt_test_evidence',
                jsonb_build_object('legacy_material_hash',jsonb_build_array(:wanted)))
            WHERE id='1'
        """), {"wanted": wanted})
        session.execute(text("""
            CREATE INDEX witness_provenance_gin ON witness_payloads
            USING gin(provenance jsonb_path_ops)
        """))
        session.execute(text("ANALYZE witness_headers"))
        session.execute(text("ANALYZE witness_payloads"))
        executed = []

        class FixtureSession:
            def execute(self, statement, params):
                query = str(statement).replace("market.fact_hot_payloads", "witness_payloads")
                query = query.replace("market.fact_versions", "witness_headers")
                executed.append((query, dict(params)))
                return session.execute(text(query), params)

        assert reader.material_witness_exists(FixtureSession(), series_ids=[1],
            material_hash=wanted, evidence_key="_qt_test_evidence", include_canonical=False)
        assert len(executed) == 1
        query, params = executed[0]
        assert session.execute(text(query), params).scalars().all() == ["7777"]
        plan = session.execute(text("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query),
                               params).scalar_one()

        def nodes(node):
            yield node
            for child in node.get("Plans", []):
                yield from nodes(child)

        observed = list(nodes(plan[0]["Plan"]))
        assert any(node.get("Index Name") == "witness_provenance_gin" for node in observed)
        scans = [node for node in observed if node.get("Relation Name") == "witness_payloads"]
        assert scans and sum(node["Actual Rows"] * node["Actual Loops"] for node in scans) < 10
