"""Admission of existing source evidence must fail closed without creating it."""
from dataclasses import replace
from datetime import timedelta

import pytest
from sqlalchemy import text

from market_data.book_certification import book_contract, unpack_book_contract
from market_data.market_state import derive_book_features
from portal.backend.db import InstrumentRecord
from portal.backend.service.storage.repos import book_segments, market_structure
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_mixed_book_retirement_db import _prepare_day
from tests.test_market_data.test_source_only_book_db import managed

pytestmark = pytest.mark.db


def test_require_instrument_mapping_resolves_only_exact_preexisting_version(storage, monkeypatch):
    monkeypatch.setattr(market_structure, "db", storage.database)
    repo = market_structure.market_structure_repository
    with storage.database.session() as session:
        session.add(InstrumentRecord(
            id="related", datasource="TEST", exchange="ISOLATED", symbol="ETH-TEST",
            instrument_type="spot", can_short=False, short_requires_borrow=False,
            has_funding=False, extra_metadata={},
        ))
    params = dict(
        primary_instrument_id="storage-fixture", related_instrument_id="related",
        role="benchmark", effective_from=BASE.replace(year=2020), mapping_reason="test", mapping_source="fixture",
    )
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=BASE)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.instrument_role_mapping_versions")) == 0
    mapping_id = repo.register_instrument_mapping(**params)
    with storage.database.session() as session:
        decision = session.scalar(text("SELECT known_at FROM market.instrument_role_mapping_versions"))
    assert repo.require_instrument_mapping(**params, known_at=decision) == mapping_id
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=decision - timedelta(microseconds=1))
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**{**params, "mapping_reason": "other"}, known_at=decision)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.instrument_role_mapping_versions")) == 1
    future = {**params, "effective_from": decision + timedelta(days=1)}
    repo.register_instrument_mapping(**future)
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**future, known_at=decision + timedelta(hours=12))
    assert repo.require_instrument_mapping(**params, known_at=decision) == mapping_id
    # Two simultaneous mappings for the same primary and role are ambiguous.
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=future["effective_from"])


def test_managed_feature_inputs_require_exact_accepted_known_state_hot_and_retired(
        storage, managed, tmp_path, monkeypatch):
    day, reader, keys, before, _, scope = _prepare_day(storage, managed, tmp_path, monkeypatch, False)
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    spans = list(managed.service.certified_book_spans(**scope))
    _, valuation = unpack_book_contract(book_contract(managed.claim))
    bbo, depth = derive_book_features(
        spans[0].states, contract=valuation, bbo_series_id=100, depth_series_id=101,
        computed_at=max(state.known_at for state in spans[0].states) + timedelta(days=1),
    )
    assert len(bbo) == 2 and len(depth) == 6
    fact = bbo[0]
    position = fact.source_position

    class ReachedWriter(Exception):
        pass

    def stop_before_write(*args, **kwargs):
        raise ReachedWriter

    def check():
        with monkeypatch.context() as patch:
            # Both events share one segment. All eight declarations use one decode.
            reads = []
            read = book_segments._read

            def observe(row, store=None):
                reads.append(row["retired"])
                return read(row, store)

            patch.setattr(book_segments, "_read", observe)
            patch.setattr(storage.repo, "ingest_facts_in_session", stop_before_write)
            with pytest.raises(ReachedWriter):
                managed.repo.ingest_market_state_features(bbo_facts=bbo, depth_facts=depth)
            assert len(reads) == 1
        return reads[0]

    assert check() is False
    with storage.database.session() as session:
        def require(f):
            market_structure._require_book_state_source(
                session, feature=f, series_id=f.source_l2_series_id,
                position=f.source_position.material(), validity_interval_id=f.validity_interval_id,
                state_hash=f.source_state_hash,
            )

        for bad in (
            replace(fact, source_l2_series_id=storage.series_id),
            replace(fact, validity_interval_id="other"),
            replace(fact, source_state_hash="0" * 64),
            replace(fact, source_position=replace(position, definition_id="outside")),
            replace(fact, source_position=replace(position, session_id="mss_" + "a" * 32)),
            replace(fact, source_position=replace(position, provider_sequence_num=None)),
            replace(fact, source_position=replace(position, provider_product_id="ETH-USD")),
            replace(fact, source_position=replace(position, receive_ordinal=2)),
            replace(fact, product_definition_version_id="other"),
            replace(fact, provider_size_unit="contracts"),
            replace(fact, source_effective_at=fact.source_effective_at + timedelta(microseconds=1)),
            replace(fact, known_at=before[keys[0]]["known_at"] - timedelta(microseconds=1)),
        ):
            with pytest.raises(ValueError, match="market_feature_source_incomplete"):
                require(bad)
        for changed in ({"source_id": storage.source_id}, {"source_identity_key": "other"},
                        {"payload_schema_id": "market.l2_book.v2"}):
            with monkeypatch.context() as patch:
                altered = {**before[keys[0]], **changed}
                patch.setattr(reader, "read_rows_by_ids", lambda *_: {keys[0]: altered})
                with pytest.raises(ValueError, match="managed book state mismatch"):
                    require(fact)
        for changed in (replace(position, receive_ordinal=3), replace(position, event_ordinal=1)):
            with pytest.raises(RuntimeError, match="book_position_not_accepted"):
                require(replace(fact, source_position=changed))
        with pytest.raises(RuntimeError, match="book_identity_missing"):
            require(replace(fact, source_position=replace(position, connection_epoch=2)))
        assert session.scalar(text("SELECT count(*) FROM market.fact_identities")) == 0
        digest = session.scalar(text("SELECT digest FROM market.book_segments WHERE NOT terminal"))

    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=managed.store, temporary_directory=tmp_path / "staging")
    assert _archive_day(archive, day)["status"] == "partition_verified"
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    assert reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
    assert check() is True
    target = managed.store.local_path(book_segments.object_key(digest))
    original = target.read_bytes()
    try:
        target.write_bytes(original[:-1])
        with pytest.raises(ValueError, match="book_segment_digest_mismatch"):
            check()
    finally:
        target.write_bytes(original)


def test_managed_response_uses_known_inputs_and_exact_post_clock(storage, managed, tmp_path, monkeypatch):
    from market_data.market_state import derive_response_features, derive_trade_flow_feature
    from market_data.structure import MarketSide
    from tests.test_market_data import test_market_state_phase3 as trade_fixture
    from tests.test_market_data.test_source_only_book_db import _capture

    _capture(managed, tmp_path, [
        (1, "l2_data", 0, "snapshot", [("bid", "99.98", "10"), ("offer", "100.02", "11")]),
        (2, "l2_data", 1, "update", [("offer", "100.02", "5")]),
    ], terminal=True)
    span, = managed.service.certified_book_spans(
        definition_id=managed.claim.definition_id, session_id=managed.claim.session_id, storage_root=tmp_path)
    _, valuation = unpack_book_contract(book_contract(managed.claim))
    start = span.states[0].effective_at.replace(microsecond=0)
    monkeypatch.setattr(trade_fixture, "BASE", start)
    trade = trade_fixture._trade("buy", offset="0.123456", side=MarketSide.BUY, price="100", receive_ordinal=1)
    computed = max(state.known_at for state in span.states) + timedelta(days=1)
    flow = derive_trade_flow_feature(
        series_id=30, source_trade_flow_series_id=31, aggregate=trade_fixture._aggregate((trade,)),
        trades=(trade,), computed_at=computed,
    )
    response, = derive_response_features(
        span.states, [trade], [flow], contract=valuation, series_id=101, computed_at=computed)
    with storage.database.session() as session:
        def require(feature):
            for pos, state_hash in (
                (feature.pre_book_source_position, feature.pre_state_hash),
                (feature.trough_book_source_position, feature.trough_state_hash),
                (feature.post_book_source_position, feature.post_state_hash),
            ):
                market_structure._require_book_state_source(
                    session, feature=feature, series_id=feature.source_l2_series_id,
                    position=pos.material(), validity_interval_id=feature.validity_interval_id,
                    state_hash=state_hash,
                )

        require(response)
        with pytest.raises(ValueError, match="managed book clock mismatch"):
            require(replace(response, effective_at=response.effective_at + timedelta(microseconds=1)))
        with pytest.raises(ValueError, match="managed book state mismatch"):
            require(replace(response, trough_state_hash="0" * 64))
