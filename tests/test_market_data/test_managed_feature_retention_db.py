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
