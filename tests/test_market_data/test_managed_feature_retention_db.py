"""Committed feature pages keep exact managed inputs across ordinary day handoff."""
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import text

from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
from market_data.book_certification import book_contract, unpack_book_contract
from market_data.contracts import DatasetSeriesRequest
from market_data.market_state import (
    BBO_FACT_TYPE, BBO_FACT_VERSION, DEPTH_FACT_TYPE, DEPTH_FACT_VERSION, derive_book_features,
)
from portal.backend.service.storage.repos import book_segments, fact_dependencies, market_structure
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_reclamation_db import _physical
from tests.test_market_data.test_fact_storage_tiers_db import BASE, _placement, storage
from tests.test_market_data.test_mixed_book_retirement_db import _prepare_day
from tests.test_market_data.test_source_only_book_db import managed

pytestmark = pytest.mark.db


def test_mixed_book_positions_and_checkpoints_share_exact_edge_budgets(storage, managed, tmp_path, monkeypatch):
    from market_data.book_archive import publish_book_checkpoint
    from portal.backend.db import InstrumentRecord
    from portal.backend.service.storage.repos.fact_book_admission import (
        resolve_book_position_revisions, verify_book_metadata_and_checkpoints,
    )
    from tests.test_market_data.test_fact_raw_lineage_db import _publish_book_result, _raw_book_fixture

    day, reader, keys, _, _, _ = _prepare_day(
        storage, managed, tmp_path, monkeypatch, False, split=True, day=storage.today - timedelta(days=1))
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    with storage.database.session() as session:
        session.add(InstrumentRecord(id="legacy-book", datasource="TEST", exchange="ISOLATED", symbol="BTC-FUT",
            instrument_type="futures", can_short=True, short_requires_borrow=False, has_funding=False, extra_metadata={}))
    legacy = _raw_book_fixture(storage, tmp_path, monkeypatch, definition_id="legacy-book",
        instrument_id="legacy-book", provider_product_id="BTC-FUT", object_store=managed.store)
    _publish_book_result(legacy, 0)
    checkpoint = legacy.results[0].checkpoints[0]
    encoded, ack = publish_book_checkpoint(checkpoint, object_store=managed.store,
                                          temporary_directory=tmp_path / "checkpoints")
    legacy.structures.commit_book_checkpoint(legacy.claim, checkpoint=checkpoint, encoded=encoded,
        acknowledgement=ack, source_manifest_ids=[legacy.manifests[0]])
    _placement(monkeypatch, day)
    _publish_book_result(legacy, 1)
    with storage.database.session() as session:
        first, last = session.scalars(text(
            "SELECT id FROM market.fact_versions WHERE series_id=:series ORDER BY market_commit_seq"
        ), {"series": legacy.series_id})

    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert _archive_day(archive, legacy.day)["status"] == "partition_verified"
    for outcome in ("cold_page_admitted", "partition_reclaimed"):
        assert reclaim.reclaim_partition(legacy.day, eligible_before=storage.today, execute=True)["status"] == outcome
        with storage.database.session() as session:
            # One legacy position changes tiers. Two managed roles share one exact event.
            roles = (first, last, keys[1], keys[1])
            rows = reader.read_rows_by_ids(session, sorted(set(roles)))
            requests = [dict(root_id=str(i), series_id=row["series_id"],
                             position=row["provenance"]["_qt_l2_evidence"], state_hash=row["payload"]["after_state_hash"],
                             validity_interval_id=row["payload"]["validity_interval_id"],
                             commit_seq=row["market_commit_seq"], known_at=row["known_at"])
                        for i, row in enumerate(rows[k] for k in roles)]

            def resolve(last_role):
                return resolve_book_position_revisions(session, requests=[*requests[:-1], last_role],
                    object_store=managed.store, max_rows=len(roles), max_logical_bytes=64 * 1024**2)

            sources, selected = resolve(requests[-1])
            assert selected == {str(i): [key] for i, key in enumerate(roles)}
            assert {key: row["row_hash"] for key, row in sources.items()} == {
                key: row["row_hash"] for key, row in rows.items()}
            # The valid third role cannot lend its clocks or product to the fourth.
            role = requests[-1]
            for change in (dict(commit_seq=role["commit_seq"] - 1),
                           dict(known_at=role["known_at"] - timedelta(microseconds=1))):
                with pytest.raises(RuntimeError, match="canonical_book_source_scope_mismatch"):
                    resolve(role | change)
            with pytest.raises(RuntimeError, match="canonical_book_source_product_mismatch"):
                resolve(role | {"product_definition_version_id": "wrong"})

            def verify(limit):
                return verify_book_metadata_and_checkpoints(session, rows=[rows[last], rows[keys[1]]],
                    object_store=managed.store, max_objects=8, max_rows=limit,
                    byte_verifier=ArchiveVerificationBatch(managed.store, limits=ArchiveVerificationLimits()))

            with pytest.raises(RuntimeError, match="canonical_book_checkpoint_source_budget_exceeded"):
                verify(1)
            objects, witnesses = verify(2)
            assert len(objects) == 2
            assert {row["id"] for row in witnesses} == {first, keys[0]}


@pytest.mark.parametrize("retired_input", [False, True])
def test_managed_book_dependency_retirement(storage, managed, tmp_path, monkeypatch, retired_input):
    day, reader, keys, before, _, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, False, split=True)
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)

    def advance(date):
        return reclaim.reclaim_partition(date, eligible_before=storage.today, execute=True)["status"]

    spans = list(managed.service.certified_book_spans(**scope))
    states = [state for span in spans for state in span.states]
    _, valuation = unpack_book_contract(book_contract(managed.claim))
    if retired_input:
        assert _archive_day(archive, day)["status"] == "partition_verified"
        assert advance(day) == "partition_reclaimed"
        day += timedelta(days=1)
        _placement(monkeypatch, day)
    ids = [storage.repo.register_series(instrument_id="storage-fixture", fact_type=name,
                                       contract_version=version, timeframe_seconds=1)
           for name, version in ((BBO_FACT_TYPE, BBO_FACT_VERSION), (DEPTH_FACT_TYPE, DEPTH_FACT_VERSION))]
    bbo, depth = derive_book_features(
        states, contract=valuation, bbo_series_id=ids[0], depth_series_id=ids[1],
        computed_at=max(state.known_at for state in states) + timedelta(days=1),
    )
    # The update names the second segment. Its checkpoint is in the first.
    outcome = managed.repo.ingest_market_state_features(bbo_facts=bbo[1:], depth_facts=depth[3:])
    assert outcome.inserted_count == 4
    requests = [DatasetSeriesRequest(key, BASE, BASE + timedelta(seconds=4)) for key in ids]
    frozen = storage.repo.freeze_dataset(requests)

    def outputs():
        return [storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=key)
                for key in ids]

    initial = outputs()
    assert [len(rows) for rows in initial] == [1, 3]
    with storage.database.session() as session:
        charge = session.scalar(text(
            "SELECT sum(logical_byte_count) FROM market.book_segments WHERE NOT terminal"))
        assert fact_dependencies._measure_canonical_dependency_rows(
            session, keys, reader=reader, max_logical_bytes=charge) == charge
        with monkeypatch.context() as patch:
            def no_decode(*args, **kwargs):
                pytest.fail("oversized dependency reached segment decode")

            patch.setattr(book_segments, "_read", no_decode)
            with pytest.raises(fact_dependencies.CanonicalSourceByteBudgetExceeded):
                fact_dependencies.read_canonical_dependency_rows(
                    session, keys, reader=reader, max_logical_bytes=charge - 1)
            patch.setattr(reader, "limits", replace(reader.limits, max_file_bytes=1))
            with pytest.raises(RuntimeError, match="canonical_book_source_segment_budget_exceeded"):
                fact_dependencies.read_canonical_dependency_rows(
                    session, keys, reader=reader, max_logical_bytes=charge)
    assert _archive_day(archive, day)["status"] == "partition_verified"
    assert advance(day) == "cold_page_admitted"
    with storage.database.session() as session:
        assert set(session.scalars(text("""
            SELECT fact_version_id FROM market.fact_archive_prepared_canonical_dependencies
        """))) == set(keys)
        digest = session.scalar(text("SELECT digest FROM market.book_segments WHERE first_receive_ordinal=2"))
        with pytest.raises(RuntimeError, match="canonical_source_dependency_hash_mismatch"):
            fact_dependencies.verify_canonical_source_placements(
                session, [{"fact_version_id": keys[1], "row_hash": "0" * 64}],
                objects=ArchiveVerificationBatch(managed.store, limits=ArchiveVerificationLimits()),
            )

    # Damage only the test archive's exact accepted input, leaving raw bytes intact.
    target = managed.store.local_path(book_segments.object_key(digest))
    saved = target.read_bytes()
    try:
        target.write_bytes(saved[:-1])
        with pytest.raises((ValueError, RuntimeError), match="archive_verification_size|book_segment_digest"):
            advance(day)
    finally:
        target.write_bytes(saved)

    with monkeypatch.context() as patch:
        # Isolated, transaction-local fault after initial admission. Restore the
        # guard before the final check so only the changed receipt is observed.
        timeouts = reclaim._timeouts
        calls = 0

        def changed_receipt(session):
            nonlocal calls
            calls += 1
            timeouts(session)
            if calls == 2:
                session.execute(text("ALTER TABLE market.book_segment_certificates "
                                     "DISABLE TRIGGER trg_reject_mutation_book_segment_certificates"))
                assert session.execute(text("""
                    UPDATE market.book_segment_certificates SET receipt=receipt - 'prefix_hash' WHERE digest=:hash
                """), {"hash": digest}).rowcount == 1
                session.execute(text("ALTER TABLE market.book_segment_certificates "
                                     "ENABLE TRIGGER trg_reject_mutation_book_segment_certificates"))

        patch.setattr(reclaim, "_timeouts", changed_receipt)
        with pytest.raises(RuntimeError, match="canonical_handoff_book_source_changed"):
            advance(day)
        assert calls == 2

    with storage.database.session() as session:
        assert not session.scalar(text("SELECT 1 FROM market.cold_fact_retired_days WHERE storage_day=:day"),
                                  {"day": day})
    assert outputs() == initial
    live = _physical(storage, day)
    assert live["bytes"] > 0 and live["hot_rows"] == live["header_rows"] == 4
    assert advance(day) == "partition_reclaimed"
    after = _physical(storage, day)
    assert after["relation"] is None and after["hot_rows"] == after["header_rows"] == 0
    assert outputs() == initial
    with storage.database.session() as session:
        assert reader.read_rows_by_ids(session, keys) == before
        assert session.scalar(text(
            "SELECT count(*) FROM market.fact_identities WHERE id=ANY(:ids)"), {"ids": keys}) == 0


def test_managed_response_keeps_named_and_intervening_inputs(storage, managed, tmp_path, monkeypatch):
    from market_data.canonical_storage import record_from_storage_row, record_to_storage_row
    from market_data.market_state import derive_response_features, derive_trade_flow_feature
    from portal.backend.service.market.backtest_dataset_service import validate_frozen_dataset_series
    from portal.backend.service.storage.repos.fact_archive_generation import canonical_dependency_projection
    from portal.backend.service.storage.repos.fact_response_admission import resolve_response_source_revisions
    from tests.test_market_data import test_continuous_l2_prefix_recovery_db as raw
    from tests.test_market_data.test_fact_flow_retention_db import _flow_fixture
    from tests.test_market_data.test_source_only_book_db import _capture

    def capture(f, root):
        # The real trade fixture's event time is 1.1 seconds. Depth falls,
        # reaches a trough, then replenishes after its one-second horizon.
        for ordinal, (seconds, depth) in enumerate(((1, "10"), (1.4, "9"), (1.6, "4"), (2.2, "7")), 1):
            levels = [("bid", "99.98", depth)]
            if ordinal == 1:
                levels.append(("offer", "100.02", "11"))
            kind = "snapshot" if ordinal == 1 else "update"
            with monkeypatch.context() as clock:
                clock.setattr(raw, "BASE", BASE.replace(microsecond=0) + timedelta(seconds=seconds - ordinal))
                _capture(f, root, [(ordinal, "l2_data", ordinal - 1, kind, levels)],
                         ordinal=ordinal - 1, terminal=ordinal == 4)

    day, reader, keys, before, original, scope = _prepare_day(
        storage, managed, tmp_path, monkeypatch, False, capture=capture)
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    flow = _flow_fixture(storage, tmp_path, monkeypatch)
    flow_series = storage.repo.register_series(instrument_id="storage-fixture", fact_type="market.trade_flow_feature",
        contract_version="market.trade_flow_feature.v1", timeframe_seconds=1)
    feature = derive_trade_flow_feature(series_id=flow_series, source_trade_flow_series_id=flow.flow_series,
        aggregate=flow.complete, trades=[flow.trades[1]], computed_at=flow.complete.known_at)
    assert managed.repo.ingest_market_state_features(flow_facts=[feature]).inserted_count == 1
    series = storage.repo.register_series(instrument_id="storage-fixture", fact_type="market.market_response",
        contract_version="market.market_response.v1", timeframe_seconds=1)
    _, valuation = unpack_book_contract(book_contract(managed.claim))
    states = [state for span in managed.service.certified_book_spans(**scope) for state in span.states]
    response, = derive_response_features(
        states, [flow.trades[0]], [feature], contract=valuation, series_id=series,
        computed_at=max(state.known_at for state in states) + timedelta(seconds=1),
    )
    assert [getattr(response, f"{role}_book_source_position").receive_ordinal
            for role in ("pre", "trough", "post")] == [1, 3, 4]
    response_day = storage.today - timedelta(days=1)
    _placement(monkeypatch, response_day)
    assert managed.repo.ingest_market_state_features(response_facts=[response]).inserted_count == 1
    request = DatasetSeriesRequest(series, flow.start, flow.start + timedelta(seconds=5))
    frozen = storage.repo.freeze_dataset([request])
    entry = {**frozen.series[0], "dataset_id": frozen.dataset_id}

    assert len(keys) == 4
    body = {"relation": book_segments.body_relation(day)}
    with storage.database.session() as session:
        assert session.scalar(text("SELECT pg_total_relation_size(to_regclass(:relation))"), body) > 0
        raw_books = set(session.scalars(text(
            "SELECT manifest_id FROM market.book_segments WHERE session_id=:id"), {"id": managed.claim.session_id}))
    assert len(raw_books) == 4

    def replay():
        root, = storage.repo.read_dataset_fact_revisions(dataset_id=frozen.dataset_id, series_id=series)
        binding = validate_frozen_dataset_series(store=storage.repo, entry=entry)
        with storage.database.session() as session:
            sources = resolve_response_source_revisions(
                session, rows=[record_to_storage_row(root, series_dimensions={})],
                object_store=managed.store, max_rows=100, max_logical_bytes=64 * 1024**2)
            assert {row["id"] for row in sources if row["fact_type"] == "market.l2_book"} == set(keys)
            assert reader.read_rows_by_ids(session, keys) == before
            row = reader.read_rows_by_ids(session, [root.fact_version_id])[root.fact_version_id]
            assert record_from_storage_row(row) == root
            # Only the physical placement field disappears at retirement.
            row.pop("storage_day", None)
            raw_inputs = set(session.scalars(text(
                "SELECT raw_archive_manifest_id FROM market.dataset_archive_refs WHERE dataset_id=:id"),
                {"id": frozen.dataset_id}))
            assert raw_inputs == set(flow.manifests) | raw_books
        return root, binding, {source["id"] for source in sources}, row

    initial = replay()
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    for date in (day, flow.source_day, flow.flow_day, response_day):
        assert _archive_day(archive, date)["status"] == "partition_verified"
        if date == response_day:
            with storage.database.session() as session:
                linked = set(session.scalars(text(f"""
                    SELECT dep.fact_version_id FROM {canonical_dependency_projection('dep')}
                    JOIN market.fact_archive_manifests page ON page.id=dep.manifest_id
                    WHERE page.storage_day=:day
                """), {"day": date}))
                assert linked == initial[2]
        for _ in range(16):
            result = reclaim.reclaim_partition(date, eligible_before=storage.today, execute=True)
            if result["status"] != "cold_page_admitted":
                break
        assert result["status"] == "partition_reclaimed"
        assert _physical(storage, date)["relation"] is None
        if date == day:
            with storage.database.session() as session:
                assert session.scalar(text("SELECT to_regclass(:relation)"), body) is None
    assert replay() == initial
    assert managed.service.replay_book_session(**scope) == original
    assert storage.repo.freeze_dataset([request]).dataset_hash == frozen.dataset_hash


def _quote_inputs(storage, managed, tmp_path, monkeypatch):
    """Two real inputs for one quote second, separated by a control-only span."""
    from tests.test_market_data import test_continuous_l2_prefix_recovery_db as raw
    from tests.test_market_data.test_source_only_book_db import SNAPSHOT, UPDATE, _capture

    def capture(f, root):
        for i, event in enumerate((SNAPSHOT, (2, "heartbeats", 0, None, []), (3, *UPDATE[1:]))):
            with monkeypatch.context() as clock:
                clock.setattr(raw, "BASE", BASE - timedelta(milliseconds=750 * i))
                _capture(f, root, [event], ordinal=i, terminal=i == 2)

    day, reader, _, _, _, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, False, capture=capture)
    # Certification must accompany real publication of the accepted bytes.
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    assert _archive_day(archive, day)["status"] == "partition_verified"
    _placement(monkeypatch, day + timedelta(days=1))
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    ids = [storage.repo.register_series(instrument_id="storage-fixture", fact_type=name,
                                       contract_version=version, timeframe_seconds=1)
           for name, version in ((BBO_FACT_TYPE, BBO_FACT_VERSION), (DEPTH_FACT_TYPE, DEPTH_FACT_VERSION))]
    _, valuation = unpack_book_contract(book_contract(managed.claim))

    def project(cut):
        states = [state for span in managed.service.certified_book_spans(**scope, delivery=cut)
                  for state in span.states]
        bbo, depth = derive_book_features(states, contract=valuation, bbo_series_id=ids[0],
                                         depth_series_id=ids[1], computed_at=cut.computed_at)
        return dict(bbo_facts=bbo, depth_facts=depth)

    return day, archive, reader, ids, tuple(managed.service.certified_book_spans(**scope)), project


def test_quote_write_and_exact_outputs_share_caller_transaction(storage, managed, tmp_path, monkeypatch):
    from tests.test_market_data.test_book_delivery_range_db import _cut

    day, archive, reader, ids, (first, control, changed), project = _quote_inputs(storage, managed, tmp_path, monkeypatch)
    start, empty, revision = [project(c) for c in (_cut(first), _cut(control, first), _cut(changed, control))]

    def write(inputs, *, abort=False):
        versions = []
        with storage.database.session() as session:
            outcome = managed.repo.ingest_market_state_features(_session=session, _resolved_ids=versions, **inputs)
            if abort:
                raise RuntimeError("simulated receipt failure")
        return versions, outcome.inserted_count, outcome.noop_count

    def counts():
        with storage.database.session() as session:
            return session.execute(text("""
                SELECT (SELECT count(*) FROM market.sources), (SELECT count(*) FROM market.ingestion_runs),
                       (SELECT count(*) FROM market.fact_versions WHERE series_id=ANY(:ids))
            """), {"ids": ids}).one()

    initial = counts()
    assert write(empty) == ([], 0, 0)
    with pytest.raises(RuntimeError, match="simulated receipt failure"):
        write(start, abort=True)
    assert counts() == initial
    with pytest.raises(ValueError, match="receipt_requires_fresh"):
        managed.repo.ingest_market_state_features(_resolved_ids=[], **start)
    original, written, ignored = write(start)
    assert (len(set(original)), written, ignored) == (4, 4, 0)
    assert write(start) == (original, 0, 4)
    frozen = storage.repo.freeze_dataset([DatasetSeriesRequest(k, BASE, BASE + timedelta(seconds=3)) for k in ids])

    def replay():
        return {r.fact_version_id for k in ids for r in storage.repo.read_dataset_fact_revisions(
            dataset_id=frozen.dataset_id, series_id=k)}

    assert replay() == set(original)
    current, written, ignored = write(revision)
    assert (len(set(current)), written, ignored) == (4, 4, 0)
    assert set(original).isdisjoint(current)
    assert counts()[-1] == 8
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
    output_day = day + timedelta(days=1)
    assert _archive_day(archive, output_day)["status"] == "partition_verified"
    for _ in range(8):
        result = reclaim.reclaim_partition(output_day, eligible_before=storage.today, execute=True)
        if result["status"] != "cold_page_admitted":
            break
    assert result["status"] == "partition_reclaimed"
    assert _physical(storage, output_day)["relation"] is None
    assert write(revision) == (current, 0, 4)
    assert replay() == set(original)
    with storage.database.session() as session:
        rows = reader.read_rows_by_ids(session, original + current)
        assert [rows[key]["revision"] for key in original + current] == [1] * 4 + [2] * 4
