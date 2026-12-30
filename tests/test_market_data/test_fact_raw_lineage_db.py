from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
import json

import pytest
from sqlalchemy import text

from market_data.archive import (DurableRawSpoolSegment, FilesystemRawArchiveObjectStore,
                                 encode_raw_records_to_parquet, publish_spool_archive)
from market_data.canonical_adapters import canonicalize_market_trade
from market_data.contracts import SourceIdentity
from market_data.structure import MarketSide
from portal.backend.service.storage.repos import fact_archival, market_structure
from portal.backend.service.storage.repos.market_lifecycle import market_storage_lifecycle_repository
from tests.test_market_data.test_fact_storage_tiers_db import storage, _placement
from tests.test_market_data.test_market_structure_archive import _record
from tests.test_market_data.test_market_state_phase3 import _trade

pytestmark = pytest.mark.db


def _raw_trade_fixture(storage, tmp_path, monkeypatch, *, definition_id="exact-lineage", ordinals=(1, 2),
                       records_per_manifest=1):
    monkeypatch.setattr(market_structure, "db", storage.database)
    structures = market_structure.market_structure_repository
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    source = SourceIdentity(provider="COINBASE", venue="COINBASE_DIRECT", source_kind="stream",
                            adapter_version=f"{definition_id}.fixture.v1")
    source_id = storage.repo.register_source(source, lineage={"fixture": "exact-lineage"})
    series_id = storage.repo.register_series(instrument_id="storage-fixture", fact_type="market.trade",
                                           contract_version="market.trade.v1", timeframe_seconds=None)
    structures.upsert_stream_definition(
        definition_id=definition_id, source_id=source_id, series_id=series_id, provider=source.provider,
        venue=source.venue, provider_product_id="BTC-USD", channels=("market_trades",), auth_mode="public",
        contract_version="market.trade.v1", max_spool_bytes=1024**3, max_segment_bytes=128 * 1024**2,
        config={"fixture": "exact-lineage"},
    )
    claim = structures.claim_stream(definition_id=definition_id, owner_id="exact-lineage-test", lease_seconds=600, bounded=True)
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    raws, manifests = [], []
    ordinals = tuple(ordinals)
    for offset in range(0, len(ordinals), records_per_manifest):
        group = ordinals[offset:offset + records_per_manifest]
        segment = DurableRawSpoolSegment(root=tmp_path / "spool", definition_id=claim.definition_id,
                                        session_id=claim.session_id, connection_epoch=0, segment_ordinal=group[0] - 1)
        records = [_record(segment, ordinal) for ordinal in group]
        if records_per_manifest == 1:
            segment.append(records[0])
            segment.seal()
            encoded, ack, records = publish_spool_archive(segment, object_store=store,
                temporary_directory=tmp_path / "raw-staging")
        else:
            # This fixture qualifies lineage SQL, not per-frame spool fsync.
            # Retain the real encoder, verified object store, commit owner,
            # record identities, and database mappings for all generated frames.
            segment.close()
            encoded = encode_raw_records_to_parquet(records, archive_segment_id=segment.spool_segment_id,
                temporary_directory=tmp_path / "raw-staging")
            ack = store.put_verified(object_key=f"fixture/{group[0]}.parquet",
                source_path=encoded.path, expected_sha256=encoded.sha256)
        manifests.append(structures.commit_archive(claim, encoded=encoded, acknowledgement=ack, records=records).manifest_id)
        raws.extend(records)
    return SimpleNamespace(day=day, source=source, source_id=source_id, series_id=series_id,
                           store=store, raws=raws, manifests=manifests, structures=structures, claim=claim)


def test_unbound_record_membership_keeps_all_unexpired_placements_in_order(storage, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos.fact_lineage import raw_archive_mapping_lookup_statement

    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch, ordinals=(1, 2, 3))
    encoded = encode_raw_records_to_parquet(fixture.raws, archive_segment_id="membership-compacted",
                                           temporary_directory=tmp_path / "compact")
    ack = fixture.store.put_verified(object_key="membership-compacted.parquet", source_path=encoded.path,
                                     expected_sha256=encoded.sha256)
    compacted = fixture.structures.commit_compacted_archive(definition_id=fixture.claim.definition_id,
        encoded=encoded, acknowledgement=ack, records=fixture.raws, source_manifest_ids=fixture.manifests)
    first, _, last = fixture.raws
    expected = {(first.raw_record_id, compacted.manifest_id),
                (last.raw_record_id, fixture.manifests[-1]), (last.raw_record_id, compacted.manifest_id)}
    with storage.database.session() as session:
        market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
        for target, event_type in ((fixture.manifests[0], "completed"), (fixture.manifests[-1], "planned")):
            market_storage_lifecycle_repository._append_event_with_session(session,
                operation_id=f"membership-expiry-{target}", action="archive_expire", event_type=event_type,
                target_kind="raw_manifest", target_id=target, evidence={"fixture": "record-membership"})
        statement = raw_archive_mapping_lookup_statement(mode="record", bound=False)
        params = {"ids": [last.raw_record_id, first.raw_record_id, last.raw_record_id, None, "missing-record"],
                  "limit": 50_001}
        rows = session.execute(statement, params).mappings().all()
        assert {(row["raw_record_id"], row["id"]) for row in rows} == expected
        assert len(rows) == len(expected), "duplicate requested IDs must not multiply any placement"
        keys = [(row["raw_record_id"], row["byte_count"], row["id"]) for row in rows]
        assert keys == sorted(keys)
        limited = session.execute(statement, {**params, "limit": 2}).mappings().all()
        assert limited == rows[:2], "the global overflow witness must retain the same ordered prefix"
        for ids in ([], [None], None):
            assert session.execute(statement, {"ids": ids, "limit": 50_001}).all() == []


def test_trade_prefix_progress_holds_raw_evidence_and_resumes_after_interruption(storage, tmp_path, monkeypatch):
    from market_data.archive import RawArchiveReadLimits
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_book_prefix, fact_lineage
    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch)
    last = fixture.raws[-1]
    prefix = {name: getattr(last, name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
        "first_receive_ordinal": 1, "receive_ordinal": last.receive_ordinal, "root_fact_version_id": "coverage-root",
    }
    witnesses = [{**prefix, "receive_ordinal": raw.receive_ordinal, "raw_record_id": raw.raw_record_id,
                  "root_fact_version_id": f"coverage-root:{raw.receive_ordinal}"} for raw in fixture.raws]
    def verifier():
        return ArchiveVerificationBatch(fixture.store, limits=ArchiveVerificationLimits())
    def advance():
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_book_prefix.prepare_next_trade_prefix(session, prefixes=[prefix], object_store=fixture.store,
                byte_verifier=verifier(), limits=RawArchiveReadLimits(), max_mapping_rows=4, max_objects=100)
    def verify():
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            refs, bindings = fact_book_prefix.resolve_verified_trade_prefixes(session, prefixes=[prefix], witnesses=witnesses,
                byte_verifier=verifier(), max_objects=100)
            exact = fact_lineage.resolve_canonical_raw_archive_refs(session, rows=[], object_store=fixture.store,
                byte_verifier=verifier(), book_prefix_ranges=[{**item, "first_receive_ordinal": item["receive_ordinal"],
                    "requested_channel": "market_trades"} for item in witnesses], witness_manifest_ids=bindings)
            assert exact == refs
            return refs
    first = advance()
    assert first["status"] == "trade_prefix_verified" and first["last_receive_ordinal"] == 1
    with pytest.raises(RuntimeError, match="not_ready"):
        verify()
    original_dependencies = fact_book_prefix._dependencies
    def interrupt(*args, **kwargs):
        original_dependencies(*args, **kwargs)
        raise RuntimeError("injected trade-prefix interruption after flush")
    with monkeypatch.context() as interrupted:
        interrupted.setattr(fact_book_prefix, "_dependencies", interrupt)
        with pytest.raises(RuntimeError, match="injected trade-prefix interruption"):
            advance()
    with storage.database.session() as session:
        assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_chunks")).scalar_one() == 1
        assert market_storage_lifecycle_repository.canonical_dependency_count(session,
            target_kind="raw_manifest", target_id=fixture.manifests[0]) > 0
        key = session.execute(text("SELECT object_key FROM market.raw_archive_manifests WHERE id=:id"),
                              {"id": fixture.manifests[1]}).scalar_one()
    path = fixture.store.local_path(key)
    original = path.read_bytes()
    path.unlink()
    with pytest.raises(FileNotFoundError):
        advance()
    path.write_bytes(original)
    assert advance()["last_receive_ordinal"] == 2
    assert advance() is None
    assert set(verify()) == set(fixture.manifests)
    with storage.database.session() as session:
        versions = session.execute(text("SELECT DISTINCT verifier_version FROM market.fact_book_prefix_chunks")).scalars().all()
        assert versions == [fact_book_prefix.TRADE_PREFIX_VERIFIER_VERSION]
    path.write_bytes(b"corrupted verified trade prefix")
    with pytest.raises(RuntimeError, match="archive_verification"):
        verify()
    path.write_bytes(original)
    assert set(verify()) == set(fixture.manifests)


def test_sequential_prefix_intervals_commit_atomically_and_resume_with_full_budget(storage, tmp_path, monkeypatch):
    from sqlalchemy import event
    from market_data.archive import RawArchiveReadLimits
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_book_prefix, fact_lineage

    # Match the incident's 9,092 source positions across 147 raw manifests,
    # using entirely generated inputs in the disposable database.
    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch,
        ordinals=range(1, 9093), records_per_manifest=62)
    assert len(fixture.manifests) == 147
    prefix = {name: getattr(fixture.raws[-1], name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
        "first_receive_ordinal": 1, "receive_ordinal": 9092, "root_fact_version_id": "bounded-prefix-root",
    }
    queries = []

    def observe(_conn, _cursor, statement, parameters, _context, _executemany):
        if "WITH candidate_manifests AS MATERIALIZED" in statement and "AS prefixes(" in statement:
            queries.append((parameters["first_requested_ordinal"], parameters["last_requested_ordinal"]))

    def advance():
        with storage.database.session() as session:
            session.execute(text("SET LOCAL statement_timeout='5s'"))
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_book_prefix.prepare_next_trade_prefix(session, prefixes=[prefix], object_store=fixture.store,
                byte_verifier=ArchiveVerificationBatch(fixture.store, limits=ArchiveVerificationLimits()),
                limits=RawArchiveReadLimits(), max_mapping_rows=50_000, max_objects=1000)

    event.listen(storage.database._engine, "before_cursor_execute", observe)
    try:
        assert advance()["last_receive_ordinal"] == 2000
        dependencies = fact_book_prefix._dependencies

        def interrupted(*args, **kwargs):
            dependencies(*args, **kwargs)
            raise RuntimeError("bounded-prefix interrupted after holds flushed")

        with monkeypatch.context() as interrupt:
            interrupt.setattr(fact_book_prefix, "_dependencies", interrupted)
            with pytest.raises(RuntimeError, match="bounded-prefix interrupted"):
                advance()
        with storage.database.session() as session:
            assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_chunks")).scalar_one() == 1
            assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_dependencies")).scalar_one() == 33
        assert advance()["first_receive_ordinal"] == 2001
        for last in (6000, 8000, 9092):
            assert advance()["last_receive_ordinal"] == last
        assert advance() is None
        assert queries == [(1, 2000), (2001, 4000), (2001, 4000), (4001, 6000),
                           (6001, 8000), (8001, 9092)]
        with storage.database.session() as session:
            refs, _ = fact_book_prefix.resolve_verified_trade_prefixes(session, prefixes=[prefix], witnesses=[prefix],
                byte_verifier=ArchiveVerificationBatch(fixture.store, limits=ArchiveVerificationLimits()), max_objects=1000)
            assert set(refs) == set(fixture.manifests)
    finally:
        event.remove(storage.database._engine, "before_cursor_execute", observe)


def test_sparse_prefix_endpoints_keep_paired_scopes_and_ignore_intervening_archives(storage, tmp_path, monkeypatch):
    from sqlalchemy import event
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_lineage

    fixtures = [_raw_trade_fixture(storage, tmp_path, monkeypatch,
        definition_id=f"sparse-prefix-{index}", ordinals=range(1, 6)) for index in range(4)]
    prefixes, expected = [], set()
    for index, fixture in enumerate(fixtures):
        endpoints = (0, 4) if index % 2 == 0 else (1, 3)
        for position in endpoints:
            raw = fixture.raws[position]
            prefixes.append({name: getattr(raw, name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
                "first_receive_ordinal": raw.receive_ordinal, "receive_ordinal": raw.receive_ordinal,
                "requested_channel": "market_trades", "root_fact_version_id": f"root-{index}-{position}",
            })
            expected.add(fixture.manifests[position])
        # Unrequested objects within the overall ordinal envelope must not be
        # decoded or required merely because their manifests remain bound.
        for position in set(range(5)) - set(endpoints):
            with storage.database.session() as session:
                key = session.execute(text("SELECT object_key FROM market.raw_archive_manifests WHERE id=:id"),
                    {"id": fixture.manifests[position]}).scalar_one()
            fixture.store.local_path(key).unlink()
    prefixes += [{**scope, "root_fact_version_id": f"overlap-{index}"}
                 for index, scope in enumerate(prefixes[:6])]
    bound = {identity for fixture in fixtures for identity in fixture.manifests}
    returned, queries = [], []
    def observe(conn, cursor, statement, parameters, context, executemany):
        if ("raw_archive_record_mappings AS mappings" in statement and "AS prefixes(" in statement
                and not statement.startswith("EXPLAIN")):
            returned.append(cursor.rowcount)
            queries.append((statement, parameters))
    event.listen(storage.database._engine, "after_cursor_execute", observe)
    try:
        with storage.database.session() as session:
            references = fact_lineage.resolve_canonical_raw_archive_refs(session, rows=[],
                object_store=fixtures[0].store,
                byte_verifier=ArchiveVerificationBatch(fixtures[0].store, limits=ArchiveVerificationLimits()),
                book_prefix_ranges=prefixes, max_mapping_rows=len(prefixes), bound_manifest_ids=bound)
        assert set(references) == expected
        assert returned == [len(expected)], "overlapping sparse witnesses must not duplicate placements"
        # Check actual PostgreSQL execution, not just the returned references:
        # intervening manifests must be removed before mapping expansion. A
        # flattened semijoin can return the same references after wasted reads.
        statement, parameters = queries[0]
        with storage.database.session() as session:
            plan = session.connection().exec_driver_sql(
                "EXPLAIN (ANALYZE, FORMAT JSON) " + statement, parameters).scalar_one()[0]["Plan"]
        pending, manifest_plans = [plan], []
        while pending:
            node = pending.pop()
            if node.get("Subplan Name") == "CTE candidate_manifests":
                manifest_plans.append(node)
            pending.extend(node.get("Plans", []))
        assert len(manifest_plans) == 1
        assert manifest_plans[0]["Actual Rows"] == len(expected)
        assert manifest_plans[0]["Actual Loops"] == 1
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", observe)


def test_raw_prefix_lookup_preserves_overlap_scope_and_bound_placements(storage, tmp_path, monkeypatch):
    from sqlalchemy import event
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_lineage
    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch)
    last = fixture.raws[-1]
    prefix = {name: getattr(last, name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
        "first_receive_ordinal": 1, "receive_ordinal": 2, "root_fact_version_id": "prefix-root",
        "requested_channel": "market_trades",
    }
    prefixes = [prefix, {**prefix, "first_receive_ordinal": 2, "root_fact_version_id": "overlapping-root"}]
    returned, prefix_parameter_counts = [], []
    def observe(conn, cursor, statement, parameters, context, executemany):
        if "raw_archive_record_mappings AS mappings" in statement and "AS prefixes(" in statement:
            returned.append(cursor.rowcount)
            prefix_parameter_counts.append(sum(name.startswith("prefix_") for name in parameters))
    def resolve(ranges=prefixes, max_mapping_rows=3, **kwargs):
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_lineage.resolve_canonical_raw_archive_refs(session, rows=[], object_store=fixture.store,
                byte_verifier=ArchiveVerificationBatch(fixture.store, limits=ArchiveVerificationLimits()),
                book_prefix_ranges=ranges, max_mapping_rows=max_mapping_rows, **kwargs)
    event.listen(storage.database._engine, "after_cursor_execute", observe)
    try:
        assert set(resolve()) == set(fixture.manifests)
        assert returned == [2], "overlapping requests must not multiply mapping candidates"
        assert set(resolve([{**prefix, "first_receive_ordinal": 2}])) == {fixture.manifests[1]}
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([{**prefix, "receive_ordinal": 3}])
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve(bound_manifest_ids=fixture.manifests[:1])
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([prefix, {**prefixes[1], "session_id": "another-connection"}])
        repeated = [{**prefix, "root_fact_version_id": f"repeated-root-{index}"} for index in range(600)]
        bindings = {item["root_fact_version_id"]: set(fixture.manifests) for item in repeated}
        assert set(resolve(repeated, max_mapping_rows=1200, witness_manifest_ids=bindings)) == set(fixture.manifests)
        assert returned[-1] == 2 and prefix_parameter_counts[-1] == 5
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve(repeated, max_mapping_rows=1200,
                    witness_manifest_ids={**bindings, "repeated-root-0": set()})
        with pytest.raises(RuntimeError, match="prefix_budget_exceeded"):
            resolve(repeated, max_mapping_rows=1199)

        # Independent constant arrays are only coarse pruning. Mixed scopes and
        # disjoint positions must still use each original paired predicate.
        other = _raw_trade_fixture(storage, tmp_path, monkeypatch, definition_id="other-lineage")
        other_last = other.raws[-1]
        other_prefix = {name: getattr(other_last, name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
            "first_receive_ordinal": 2, "receive_ordinal": 2,
            "root_fact_version_id": "other-root", "requested_channel": "market_trades",
        }
        first_only = {**prefix, "receive_ordinal": 1}
        assert set(resolve([first_only, other_prefix], max_mapping_rows=2)) == {
            fixture.manifests[0], other.manifests[1],
        }
        assert returned[-1] == 2
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([first_only, {**prefix, "first_receive_ordinal": 3, "receive_ordinal": 3}])
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([first_only, {**other_prefix, "session_id": prefix["session_id"]}])
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([first_only, {**other_prefix, "connection_epoch": 1}])
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", observe)


def test_bound_prefix_witnesses_exclude_later_placements_before_mapping_budget(storage, tmp_path, monkeypatch):
    from sqlalchemy import event
    from market_data.archive import encode_raw_records_to_parquet
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_lineage
    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch)
    encoded = encode_raw_records_to_parquet(fixture.raws, archive_segment_id="compacted-fixture",
                                           temporary_directory=tmp_path / "compact")
    ack = fixture.store.put_verified(object_key="compacted.parquet", source_path=encoded.path,
                                    expected_sha256=encoded.sha256)
    compacted = fixture.structures.commit_compacted_archive(definition_id=fixture.claim.definition_id,
        encoded=encoded, acknowledgement=ack, records=fixture.raws, source_manifest_ids=fixture.manifests)
    prefixes = [{name: getattr(raw, name) for name in fact_lineage.BOOK_SCOPE_FIELDS} | {
        "first_receive_ordinal": raw.receive_ordinal, "receive_ordinal": raw.receive_ordinal,
        "root_fact_version_id": f"endpoint-{raw.receive_ordinal}", "requested_channel": "market_trades",
    } for raw in fixture.raws]
    bindings = {prefix["root_fact_version_id"]: {manifest}
                for prefix, manifest in zip(prefixes, fixture.manifests)}
    returned = []
    def observe(conn, cursor, statement, parameters, context, executemany):
        if "raw_archive_record_mappings AS mappings" in statement:
            returned.append(cursor.rowcount)
    def resolve(witnesses=None, **kwargs):
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_lineage.resolve_canonical_raw_archive_refs(session, rows=[], object_store=fixture.store,
                byte_verifier=ArchiveVerificationBatch(fixture.store, limits=ArchiveVerificationLimits()),
                book_prefix_ranges=prefixes, max_mapping_rows=2, witness_manifest_ids=witnesses, **kwargs)
    event.listen(storage.database._engine, "after_cursor_execute", observe)
    try:
        # Both original and compacted copies remain acknowledged. Only the pinned
        # originals can prove these witnesses; the other copies must not use budget.
        with pytest.raises(RuntimeError, match="mapping_budget_exceeded"):
            resolve()
        assert returned.pop() == 3
        assert set(resolve(bindings)) == set(fixture.manifests)
        assert returned.pop() == 2
        with pytest.raises(RuntimeError, match="mapping_budget_exceeded"):
            resolve({"endpoint-1": bindings["endpoint-1"]})
        for rejected in ({"endpoint-1": set(), "endpoint-2": set()},
                         {"endpoint-1": bindings["endpoint-2"], "endpoint-2": bindings["endpoint-1"]}):
            with pytest.raises(RuntimeError, match="mapping_missing"):
                resolve(rejected)
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve(bindings, bound_manifest_ids={compacted.manifest_id})
        global_ids = set(fixture.manifests) | {compacted.manifest_id}
        assert set(resolve(bindings, bound_manifest_ids=global_ids)) == set(fixture.manifests)
        assert global_ids == set(fixture.manifests) | {compacted.manifest_id}
        assert bindings == {prefix["root_fact_version_id"]: {manifest}
                            for prefix, manifest in zip(prefixes, fixture.manifests)}
    finally:
        event.remove(storage.database._engine, "after_cursor_execute", observe)


def _canonical_trade(fixture, raw, *, trade_id="same-trade"):
    trade = replace(_trade(trade_id, offset="0", side=MarketSide.BUY, price="100", receive_ordinal=1),
                    provider_product_id="BTC-USD", provider_event_time=fixture.raws[0].received_at - timedelta(seconds=1),
                    provider_message_time=raw.received_at, received_at=raw.received_at,
                    accepted_at=raw.received_at, known_at=raw.received_at, connection_epoch=raw.connection_epoch,
                    receive_ordinal=raw.receive_ordinal, raw_record_id=raw.raw_record_id,
                    coverage_interval_id=None)
    return canonicalize_market_trade(trade, source=fixture.source)


def _raw_book_fixture(storage, tmp_path, monkeypatch, *, trailing_heartbeat=False, replay_features=False,
                      definition_id="book-prefix", instrument_id="storage-fixture", provider_product_id="BTC-USD",
                      response_window=False, event_start=None, continuous_sequence=False, object_store=None, segment_contract=None):
    from data_providers.streams.coinbase import CoinbaseMessageParser
    from data_providers.streams.contracts import ProviderRawMessage
    from market_data.canonical_adapters import canonicalize_l2_snapshot, canonicalize_l2_mutation_batch
    from market_data.order_book import L2ProductContract, Level2BookReconstructor, translate_coinbase_l2_event
    from market_data.structure import RawStreamRecord
    from tests.test_market_data.test_fact_storage_tiers_db import BASE

    monkeypatch.setattr(market_structure, "db", storage.database)
    structures = market_structure.market_structure_repository
    day = storage.today - timedelta(days=2)
    _placement(monkeypatch, day)
    source = SourceIdentity(provider="COINBASE", venue="COINBASE_DIRECT", source_kind="stream", adapter_version="book-prefix.fixture.v1")
    source_id = storage.repo.register_source(source)
    series_id = storage.repo.register_series(instrument_id=instrument_id, fact_type="market.l2_book",
                                           contract_version="market.l2_book.v1", timeframe_seconds=None)
    contract = L2ProductContract(provider_product_id=provider_product_id, provider_size_unit="base",
                                 product_definition_version_id=f"{definition_id}.product.v1")
    structures.register_product_definition(definition_version_id=contract.product_definition_version_id,
        source_id=source_id, instrument_id=instrument_id, provider_product_id=provider_product_id, product_type="spot",
        venue=source.venue, status="fixture", base_currency="BTC", quote_currency="USD", provider_size_unit="base",
        contract_size=None, price_increment=None, base_increment=None, effective_at=BASE, received_at=BASE,
        provenance={"fixture": "book-retention"})
    config = {"product_definition_version_id": contract.product_definition_version_id, "provider_size_unit": "base"}
    if replay_features:
        from market_data.market_state import BBO_FACT_TYPE, BBO_FACT_VERSION, DEPTH_FACT_TYPE, DEPTH_FACT_VERSION
        config.update(base_currency="BTC", quote_currency="USD")
        config["bbo_series_id"] = storage.repo.register_series(instrument_id=instrument_id,
            fact_type=BBO_FACT_TYPE, contract_version=BBO_FACT_VERSION, timeframe_seconds=1)
        config["depth_series_id"] = storage.repo.register_series(instrument_id=instrument_id,
            fact_type=DEPTH_FACT_TYPE, contract_version=DEPTH_FACT_VERSION, timeframe_seconds=1)
    structures.upsert_stream_definition(definition_id=definition_id, source_id=source_id, series_id=series_id,
        provider=source.provider, venue=source.venue, provider_product_id=provider_product_id, channels=("level2",), auth_mode="public",
        contract_version="market.l2_book.v1", max_spool_bytes=1024**3, max_segment_bytes=128 * 1024**2,
        config=config)
    claim = structures.claim_stream(definition_id=definition_id, owner_id="book-prefix-test", lease_seconds=600, bounded=True)
    if segment_contract is not None:
        from portal.backend.service.storage.repos.book_segments import bind_session
        segment_contract.update(definition_id=definition_id, series_id=series_id)
        with storage.database.session() as session:
            bind_session(session, claim=claim, contract=segment_contract)
    parser = CoinbaseMessageParser(symbol_by_product_id={provider_product_id: provider_product_id})
    reducer = Level2BookReconstructor(series_id=series_id, contract=contract)
    store = object_store or FilesystemRawArchiveObjectStore(tmp_path / "objects")
    raws, manifests, facts, results = [], [], [], []
    ordinals = (1, 2, 3, 4, 5) if response_window else ((1, 2, 3, 4) if trailing_heartbeat else (1, 2, 3))
    for ordinal in ordinals:
        seconds = {1: 1, 2: 1.4, 3: 1.6, 4: 2.2, 5: 10}[ordinal] if response_window else ordinal
        event_base = event_start or BASE
        if response_window:
            event_base = event_base.replace(microsecond=0)
        timestamp = (event_base + timedelta(seconds=seconds)).isoformat()
        heartbeat = ordinal in (2, 4) and not response_window
        if heartbeat:
            payload = {"channel": "heartbeats", "timestamp": timestamp, "sequence_num": ordinal - 1 if continuous_sequence else 0,
                       "events": [{"current_time": timestamp, "heartbeat_counter": str(ordinal // 2) if continuous_sequence else "1"}]}
        else:
            levels = [("bid", "99", "10"), ("offer", "101", "11")] if ordinal == 1 else [("bid", "99", "12")]
            if response_window:
                levels = [("bid", "99.98", "10"), ("offer", "100.02", "11")] if ordinal == 1 else [
                    ("bid", "99.98", {2: "9", 3: "4", 4: "7", 5: "8"}[ordinal])]
            sequence = ordinal - 1 if response_window or continuous_sequence else (0 if ordinal == 1 else 1)
            # A later received update can refer to an earlier provider event
            # time. Its genuine fenced canonical known-at must not leak into a
            # response whose decision clock precedes receipt.
            event_time = (event_base + timedelta(seconds=1.5)).isoformat() if response_window and ordinal == 5 else timestamp
            payload = {"channel": "l2_data", "timestamp": timestamp, "sequence_num": sequence,
                "events": [{"type": "snapshot" if ordinal == 1 else "update", "product_id": provider_product_id,
                    "updates": [{"side": side, "price_level": price, "new_quantity": quantity, "event_time": event_time}
                                for side, price, quantity in levels]}]}
        segment = DurableRawSpoolSegment(root=tmp_path / "spool", definition_id=claim.definition_id,
            session_id=claim.session_id, connection_epoch=0, segment_ordinal=ordinal - 1)
        message = ProviderRawMessage.build(provider=source.provider, venue=source.venue,
            stream_session_id=claim.session_id, connection_epoch=0, receive_ordinal=ordinal,
            received_at=timestamp, raw_frame=json.dumps(payload))
        raw = RawStreamRecord.from_provider_message(message, definition_id=claim.definition_id,
            spool_segment_id=segment.spool_segment_id, provider_product_id=provider_product_id, requested_channel="level2",
            observed_channel="heartbeats" if heartbeat else "level2")
        segment.append(raw)
        segment.seal()
        encoded, ack, records = publish_spool_archive(segment, object_store=store, temporary_directory=tmp_path / "raw-staging")
        manifests.append(structures.commit_archive(claim, encoded=encoded, acknowledgement=ack, records=records).manifest_id)
        raws.append(raw)
        for parsed in parser.parse_raw(raw.raw_frame, received_at=timestamp, raw_ref={"raw_record_id": raw.raw_record_id}):
            if parsed.event_kind not in {"market_l2_snapshot", "market_l2_update"}:
                continue
            event = translate_coinbase_l2_event(parsed, raw_record=raw, contract=contract, accepted_at=raw.received_at)
            result = reducer.process(event)
            assert result.accepted
            results.append(result)
            facts.append(canonicalize_l2_snapshot(result.snapshot, source=source) if result.snapshot is not None
                         else canonicalize_l2_mutation_batch(result.batch, source=source))
    assert len(facts) == (5 if response_window else 2) and len(raws) == len(ordinals)
    return SimpleNamespace(day=day, source=source, source_id=source_id, series_id=series_id, store=store,
        raws=raws, manifests=manifests, facts=facts, results=results, structures=structures, claim=claim)


def test_raw_position_batch_preserves_exact_scopes_and_bound_placements(storage, tmp_path, monkeypatch):
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_lineage

    first = _raw_book_fixture(storage, tmp_path / "first", monkeypatch, definition_id="position-first")
    second = _raw_book_fixture(storage, tmp_path / "second", monkeypatch, definition_id="position-second",
                               object_store=first.store, provider_product_id="BTC-USD-ALT")
    rows = []
    for fixture in (first, second):
        # Different scopes deliberately reuse ordinals. The manifest prefilter
        # must not replace the exact definition/session/epoch/ordinal witness.
        for raw in (fixture.raws[0], fixture.raws[-1]):
            rows.append({"id": raw.raw_record_id, "fact_type": "market.bbo",
                "source_provider": raw.provider, "source_venue": raw.venue, "received_at": raw.received_at,
                "provenance": {"_qt_bbo_evidence": {"source_position": {
                    name: getattr(raw, name) for name in (*fact_lineage.BOOK_SCOPE_FIELDS, "receive_ordinal")}}}})

    def resolve(requested=rows, **kwargs):
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_lineage.resolve_canonical_raw_archive_refs(session, rows=requested,
                object_store=first.store,
                byte_verifier=ArchiveVerificationBatch(first.store, limits=ArchiveVerificationLimits()), **kwargs)

    expected = {first.manifests[0], first.manifests[-1], second.manifests[0], second.manifests[-1]}
    assert set(resolve()) == expected
    assert set(resolve([*rows, rows[0]])) == expected, "duplicate witnesses must not multiply mappings"
    with pytest.raises(RuntimeError, match="mapping_missing"):
        resolve(bound_manifest_ids=first.manifests)
    for field, value in (("session_id", "another-session"), ("connection_epoch", 7), ("receive_ordinal", 999)):
        position = rows[0]["provenance"]["_qt_bbo_evidence"]["source_position"]
        changed = {**rows[0], "provenance": {"_qt_bbo_evidence": {"source_position": {**position, field: value}}}}
        with pytest.raises(RuntimeError, match="mapping_missing"):
            resolve([changed, *rows[1:]])


@pytest.mark.parametrize("book_witness", ["position", "record"])
def test_mixed_raw_witness_queries_keep_book_placement_bounds(storage, tmp_path, monkeypatch, book_witness):
    from market_data.archive import encode_raw_records_to_parquet
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from portal.backend.service.storage.repos import fact_lineage

    trade = _raw_trade_fixture(storage, tmp_path / "trade", monkeypatch)
    book = _raw_book_fixture(storage, tmp_path / "book", monkeypatch, definition_id="mixed-bound-book",
                             object_store=trade.store)
    encoded = encode_raw_records_to_parquet(book.raws, archive_segment_id="mixed-book-copy",
                                            temporary_directory=tmp_path / "compact")
    ack = book.store.put_verified(object_key="mixed-book-copy.parquet", source_path=encoded.path,
                                 expected_sha256=encoded.sha256)
    book.structures.commit_compacted_archive(definition_id=book.claim.definition_id,
        encoded=encoded, acknowledgement=ack, records=book.raws, source_manifest_ids=book.manifests)
    raw_trade, raw_book = trade.raws[0], book.raws[-1]
    trade_row = {"id": "mixed-trade", "fact_type": "market.trade",
        "source_provider": raw_trade.provider, "source_venue": raw_trade.venue,
        "received_at": raw_trade.received_at, "provenance": {"_qt_trade_evidence": {
            name: getattr(raw_trade, name) for name in
            ("raw_record_id", "provider_product_id", "connection_epoch", "receive_ordinal")}}}
    book_row = {"id": "mixed-book", "fact_type": "market.bbo", "provenance": {
        "_qt_bbo_evidence": {"source_position": {
            name: getattr(raw_book, name) for name in (*fact_lineage.BOOK_SCOPE_FIELDS, "receive_ordinal")}}}}
    if book_witness == "record":
        book_row = {"id": "mixed-book", "fact_type": "market.l2_book",
            "source_provider": raw_book.provider, "source_venue": raw_book.venue, "received_at": raw_book.received_at,
            "provenance": {"_qt_l2_evidence": {name: getattr(raw_book, name) for name in
                ("raw_record_id", *fact_lineage.BOOK_SCOPE_FIELDS, "receive_ordinal")}}}
    bindings = {book_row["id"]: {book.manifests[-1]}}

    def resolve(witnesses, *, max_mapping_rows=None, **kwargs):
        with storage.database.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            return fact_lineage.resolve_canonical_raw_archive_refs(session, rows=[trade_row, book_row],
                object_store=trade.store,
                byte_verifier=ArchiveVerificationBatch(trade.store, limits=ArchiveVerificationLimits()),
                max_mapping_rows=max_mapping_rows or (2 if book_witness == "position" else 3),
                witness_manifest_ids=witnesses, **kwargs)

    with pytest.raises(RuntimeError, match="mapping_budget_exceeded"):
        resolve(None, max_mapping_rows=2)
    if book_witness == "record":
        with pytest.raises(RuntimeError, match="mapping_budget_exceeded"):
            resolve(bindings, max_mapping_rows=2)
    expected = {trade.manifests[0], book.manifests[-1]}
    assert set(resolve(bindings)) == expected
    assert set(resolve(bindings, bound_manifest_ids=iter(expected))) == expected
    with pytest.raises(RuntimeError, match="mapping_missing"):
        resolve({book_row["id"]: set()})
    with pytest.raises(RuntimeError, match="mapping_missing"):
        resolve(bindings, bound_manifest_ids=trade.manifests)
    assert bindings == {book_row["id"]: {book.manifests[-1]}}


def _publish_book_result(fixture, index):
    from market_data.order_book import BookLifecycle
    result = fixture.results[index]
    position = result.state.source_position
    return fixture.structures.ingest_book_facts(fixture.claim,
        snapshots=[result.snapshot] if result.snapshot is not None else [],
        batches=[result.batch] if result.batch is not None else [],
        validity_versions=result.validity_versions, lifecycle=BookLifecycle.VALID,
        final_validity_interval_id=result.state.validity_interval_id, checkpoint_id=None,
        final_state_hash=result.state.state_hash, final_connection_epoch=position.connection_epoch,
        final_receive_ordinal=position.receive_ordinal, final_event_ordinal=position.event_ordinal,
        final_sequence_num=position.provider_sequence_num)


def test_archive_keeps_each_trade_revisions_exact_raw_delivery(storage, tmp_path, monkeypatch):
    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch)
    day, store, raws, manifests = fixture.day, fixture.store, fixture.raws, fixture.manifests
    structures, series_id, source_id = fixture.structures, fixture.series_id, fixture.source_id
    canonical = []
    for raw in raws:
        fact = _canonical_trade(fixture, raw)
        canonical.append(fact)
        storage.repo.ingest_facts(series_id=series_id, source_id=source_id, facts=[fact])
    assert canonical[0].material_hash == canonical[1].material_hash
    assert canonical[0].row_hash != canonical[1].row_hash
    for identity in manifests:
        status = structures.archive_retention_status(target_kind="raw_manifest", target_id=identity)
        assert status["canonical_backlog_present"] is True and status["pinned"] is True
        assert status["canonical_dependency_count"] == 0
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=store, temporary_directory=tmp_path / "staging",
        limits=fact_archival.FactArchiveLimits(max_rows=1, row_group_size=1),
    )
    archive.seal_partition(day)
    for expected in manifests:
        page = archive.stage_next_page(day)
        with storage.database.session() as session:
            held = session.execute(text("SELECT target_id FROM market.fact_archive_dependencies WHERE manifest_id=:id"),
                                   {"id": page["manifest_id"]}).scalars().all()
        assert held == [expected], "archival must not replace an older revision's raw evidence with the latest delivery"
        if page["page_ordinal"] == 0:
            with monkeypatch.context() as old_verifier:
                old_verifier.setattr(fact_archival, "FACT_ARCHIVE_VERIFIER_VERSION", "market.canonical_archive_verification.v1")
                assert archive.verify_next_page(day)["page_ordinal"] == 0
            with pytest.raises(RuntimeError, match="verification_generation_changed"):
                archive.verify_partition(day)
        assert archive.verify_next_page(day)["status"] == "page_verified"
    assert archive.verify_partition(day)["row_count"] == 2

    from portal.backend.service.storage.repos import market_data
    from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
    from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
    reader = FilesystemRawArchiveObjectStore(store.root, writable=False)
    monkeypatch.setattr(market_data, "canonical_fact_storage_repository",
                        PostgresCanonicalFactStorageRepository(object_store_factory=lambda: reader))
    request = {"series_id": series_id, "start": canonical[0].observation_time - timedelta(seconds=1),
               "end": canonical[0].observation_time + timedelta(seconds=1)}
    before = storage.repo.read_fact_revisions(**request)
    assert len(before) == 2
    reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    # Once admitted, a missing exact raw dependency must still stop hot
    # deletion; a canonical page checksum by itself is not sufficient.
    with storage.database.session() as session:
        raw_key = session.execute(text("SELECT object_key FROM market.raw_archive_manifests WHERE id=:id"),
                                  {"id": manifests[0]}).scalar_one()
    path = store.local_path(raw_key)
    original = path.read_bytes()
    path.unlink()
    with pytest.raises(FileNotFoundError):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert archive.inspect_partition(day)["state"] == "verified"
    path.write_bytes(original)
    assert reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
    assert storage.repo.read_fact_revisions(**request) == before
    for identity in manifests:
        status = structures.archive_retention_status(target_kind="raw_manifest", target_id=identity)
        assert status["canonical_dependency_count"] == 1 and status["pinned"] is True
        assert status["canonical_backlog_present"] is False


def test_older_verified_partitions_restart_without_reusing_deletion_authority(storage, tmp_path, monkeypatch):
    from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
    from portal.backend.db.fact_storage_schema import ensure_fact_payload_partition
    from portal.backend.service.market.canonical_retention import CanonicalFactRetentionExecutor
    from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
    from portal.backend.service.storage.repos.fact_retention import PostgresCanonicalFactRetentionRepository
    from tests.test_market_data.test_fact_reclamation_db import _physical

    fixture = _raw_trade_fixture(storage, tmp_path, monkeypatch)
    day = fixture.day
    for raw in fixture.raws:
        storage.repo.ingest_facts(series_id=fixture.series_id, source_id=fixture.source_id,
                                 facts=[_canonical_trade(fixture, raw)])
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=fixture.store, temporary_directory=tmp_path / "staging",
        limits=fact_archival.FactArchiveLimits(max_rows=1, row_group_size=1))
    archive.seal_partition(day)
    pages = [archive.stage_next_page(day), archive.stage_next_page(day)]
    legacy_version = "market.canonical_archive_verification.v2"
    with monkeypatch.context() as legacy:
        legacy.setattr(fact_archival, "FACT_ARCHIVE_VERIFIER_VERSION", legacy_version)
        archive.verify_next_page(day)
        archive.verify_next_page(day)
        legacy_proof = archive.verify_partition(day)
    with storage.database.session() as session:
        receipts_before = session.execute(text("SELECT * FROM market.fact_archive_verifications ORDER BY manifest_id")).mappings().all()
        raw_key = session.execute(text("SELECT object_key FROM market.raw_archive_manifests WHERE id=:id"),
                                  {"id": fixture.manifests[0]}).scalar_one()
    reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
    with pytest.raises(RuntimeError, match="verification_generation_changed"):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    assert _physical(storage, day)["hot_rows"] == 2
    policy = CanonicalFactRetentionPolicy(execution_enabled=True, hot_days=1, max_steps_per_run=1,
                                          max_page_rows=1, archive_min_free_bytes=0)
    repository = PostgresCanonicalFactRetentionRepository(database=storage.database)
    def restarted_worker():
        return CanonicalFactRetentionExecutor(repository=repository).run(policy=policy, storage_root=tmp_path, execute=True)

    plan = repository.plan(policy=policy, storage_root=tmp_path)
    action = next(row for row in plan["actions"] if row["storage_day"] == day.isoformat())
    assert action["action"] == "restart_verification" and action["eligible"]
    assert archive.inspect_partition(day)["state"] == "verified", "planning must not withdraw an admission"
    restarted = restarted_worker()
    assert restarted["failure_count"] == 0
    assert restarted["outcomes"][0]["status"] == "partition_verification_restarted"
    assert restarted["outcomes"][0]["prior_manifest_set_hash"] == legacy_proof["manifest_set_hash"]
    partition = archive.inspect_partition(day)
    assert partition["state"] == "sealed" and partition["manifest_set_hash"] is None and partition["verified_at"] is None
    assert archive.restart_partition_verification(day)["status"] == "verification_already_restarted"
    with pytest.raises(RuntimeError, match="canonical_reclaim_not_verified"):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)

    # The new verifier must really reread raw evidence; resuming cannot merely
    # copy old receipts into the new namespace, even with canonical bytes intact.
    path = fixture.store.local_path(raw_key)
    original = path.read_bytes()
    path.write_bytes(b"x" * len(original))
    failed = restarted_worker()
    assert failed["failure_count"] == 1 and "checksum_mismatch" in failed["outcomes"][0]["error"]
    assert archive.inspect_partition(day)["state"] == "sealed" and _physical(storage, day)["hot_rows"] == 2
    path.write_bytes(original)
    for page in pages:
        outcome = restarted_worker()["outcomes"][0]
        assert outcome["action"] == "verify_page" and outcome["manifest_id"] == page["manifest_id"]
    with pytest.raises(RuntimeError, match="canonical_reclaim_not_verified"):
        reclaimer.reclaim_partition(day, eligible_before=storage.today, execute=True)
    proof = restarted_worker()["outcomes"][0]
    assert proof["status"] == "partition_verified" and proof["manifest_set_hash"] != legacy_proof["manifest_set_hash"]
    with pytest.raises(RuntimeError, match="verification_not_stale"):
        archive.restart_partition_verification(day)
    with storage.database.session() as session:
        old_receipts = session.execute(text("SELECT * FROM market.fact_archive_verifications WHERE verifier_version=:version ORDER BY manifest_id"),
                                       {"version": legacy_version}).mappings().all()
        assert old_receipts == receipts_before, "older receipts are historical evidence, never overwritten or deleted"
        assert session.execute(text("SELECT count(*) FROM market.fact_archive_verifications")).scalar_one() == 4
    assert restarted_worker()["outcomes"][0]["status"] == "partition_reclaimed"
    assert _physical(storage, day)["relation"] is None
    with pytest.raises(RuntimeError, match="partition_not_verified"):
        archive.restart_partition_verification(day)

    # Empty physical partitions also have verifier-versioned admission hashes.
    empty_day = storage.today - timedelta(days=3)
    with storage.database.session() as session:
        ensure_fact_payload_partition(session.connection(), empty_day)
    archive.seal_partition(empty_day)
    with monkeypatch.context() as legacy:
        legacy.setattr(fact_archival, "FACT_ARCHIVE_VERIFIER_VERSION", legacy_version)
        archive.verify_partition(empty_day)
    assert restarted_worker()["outcomes"][0]["status"] == "partition_verification_restarted"
    assert restarted_worker()["outcomes"][0]["status"] == "partition_verified"
    assert restarted_worker()["outcomes"][0]["status"] == "partition_reclaimed"


def test_book_archival_holds_intermediate_control_frames_not_only_canonical_mutations(storage, tmp_path, monkeypatch):
    from sqlalchemy.exc import DBAPIError
    from portal.backend.db.fact_storage_schema import fact_partition_name
    from portal.backend.service.storage.repos.fact_references import lock_canonical_raw_references
    fixture = _raw_book_fixture(storage, tmp_path, monkeypatch)
    for index, fact in enumerate(fixture.facts):
        _publish_book_result(fixture, index)
        if index == 0:
            with storage.database.session() as writer:
                # Three prefix positions exceed this two-row mapping budget:
                # success proves the real hot-holder fast path, not a rescan.
                lock_canonical_raw_references(writer, [fixture.facts[-1]], max_mapping_rows=2)
                with pytest.raises(DBAPIError) as busy:
                    with storage.database.session() as reclaimer:
                        reclaimer.execute(text("LOCK TABLE market." + fact_partition_name(fixture.day) + " IN ACCESS EXCLUSIVE MODE NOWAIT"))
                assert busy.value.orig.pgcode == "55P03", "the holder cannot be dropped before its successor commits"
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(database=storage.database,
        object_store=fixture.store, temporary_directory=tmp_path / "staging", max_raw_mapping_rows=4)
    archive.seal_partition(fixture.day)
    first = archive.stage_next_page(fixture.day)
    assert first["status"] == "book_prefix_verified" and first["last_receive_ordinal"] == 1
    from market_data.fact_archive import archive_evidence_hash
    from portal.backend.service.storage.repos.fact_book_prefix import BOOK_PREFIX_VERIFIER_VERSION
    from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError
    with storage.database.session() as blocker:
        descriptor = blocker.execute(text("SELECT descriptor FROM market.fact_book_prefix_chunks WHERE id=:id"),
                                     {"id": first["chunk_id"]}).scalar_one()
        scope = {name: descriptor[name] for name in ("definition_id", "session_id", "connection_epoch", "provider_product_id")}
        scope["verifier_version"] = BOOK_PREFIX_VERIFIER_VERSION
        blocker.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:name,0))"),
                        {"name": "quant-trad:book-prefix:" + archive_evidence_hash(scope)})
        with pytest.raises(MarketStorageLifecycleBusyError, match="book_prefix_busy"):
            archive.stage_next_page(fixture.day)
    for table in ("fact_book_prefix_chunks", "fact_book_prefix_dependencies"):
        with pytest.raises(DBAPIError, match="immutable"):
            with storage.database.session() as attempt:
                attempt.execute(text(f"DELETE FROM market.{table}"))
    # The receipt and its hold commit even though the canonical page is not
    # ready. A restarted worker must continue at two, not decode one again.
    archive = fact_archival.PostgresCanonicalFactArchiveRepository(database=storage.database,
        object_store=fixture.store, temporary_directory=tmp_path / "staging", max_raw_mapping_rows=4)
    with storage.database.session() as session:
        key = session.execute(text("SELECT object_key FROM market.raw_archive_manifests WHERE id=:id"),
                              {"id": fixture.manifests[1]}).scalar_one()
    path = fixture.store.local_path(key)
    original = path.read_bytes()
    path.unlink()
    with pytest.raises(FileNotFoundError):
        archive.stage_next_page(fixture.day)
    progress = archive.inspect_partition(fixture.day)
    assert progress["state"] == "sealed" and progress["page_count"] == 0
    with storage.database.session() as session:
        assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_chunks")).scalar_one() == 1
        assert market_storage_lifecycle_repository.canonical_dependency_count(session,
            target_kind="raw_manifest", target_id=fixture.manifests[0]) == 1
    path.write_bytes(original)
    from portal.backend.service.storage.repos import fact_book_prefix
    original_dependencies = fact_book_prefix._dependencies
    def interrupted_after_flush(*args, **kwargs):
        original_dependencies(*args, **kwargs)
        raise RuntimeError("injected interruption after chunk and hold flush")
    with monkeypatch.context() as interrupted:
        interrupted.setattr(fact_book_prefix, "_dependencies", interrupted_after_flush)
        with pytest.raises(RuntimeError, match="injected interruption"):
            archive.stage_next_page(fixture.day)
    with storage.database.session() as session:
        assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_chunks")).scalar_one() == 1
    assert archive.stage_next_page(fixture.day)["last_receive_ordinal"] == 2
    assert archive.stage_next_page(fixture.day)["last_receive_ordinal"] == 3
    page = archive.stage_next_page(fixture.day)
    assert archive.verify_next_page(fixture.day)["status"] == "page_verified"
    assert archive.verify_partition(fixture.day)["row_count"] == 2
    with storage.database.session() as session:
        held = session.execute(text("SELECT target_id FROM market.fact_archive_dependencies WHERE manifest_id=:id ORDER BY target_id"),
                               {"id": page["manifest_id"]}).scalars().all()
        assert held == sorted(fixture.manifests), "the heartbeat has no canonical row but remains replay evidence"
        assert session.execute(text("SELECT count(*) FROM market.fact_hot_payloads WHERE storage_day=:day"),
                               {"day": fixture.day}).scalar_one() == 2


def test_older_book_page_reverification_builds_resumable_prefixes_without_rewriting_catalogs(storage, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos import fact_book_prefix, fact_lineage
    fixture = _raw_book_fixture(storage, tmp_path, monkeypatch)
    for index in range(len(fixture.facts)):
        _publish_book_result(fixture, index)
    def worker():
        return fact_archival.PostgresCanonicalFactArchiveRepository(database=storage.database,
            object_store=fixture.store, temporary_directory=tmp_path / "staging", max_raw_mapping_rows=4)
    archive = worker()
    archive.seal_partition(fixture.day)
    def previous_prefix_admission(session, *, rows, byte_verifier, bound_manifest_ids=None, **kwargs):
        # Reproduce v4's one-shot deep prefix proof and complete raw holds,
        # without installing any new shared interval receipts.
        return fact_lineage.resolve_canonical_raw_archive_refs(session, rows=rows,
            object_store=fixture.store, byte_verifier=byte_verifier, preserve_book_prefixes=True,
            bound_manifest_ids=bound_manifest_ids), {}
    with monkeypatch.context() as legacy:
        legacy.setattr(fact_archival, "FACT_ARCHIVE_VERIFIER_VERSION", "market.canonical_archive_verification.v4")
        legacy.setattr(archive, "_prepare_book_prefix", lambda *args, **kwargs: None)
        legacy.setattr(fact_book_prefix, "resolve_verified_book_prefixes", previous_prefix_admission)
        page = archive.stage_next_page(fixture.day)
        archive.verify_next_page(fixture.day)
        archive.verify_partition(fixture.day)
    with storage.database.session() as session:
        catalogs_before = archive._page_catalogs(session, page["manifest_id"])
        assert session.execute(text("SELECT count(*) FROM market.fact_book_prefix_chunks")).scalar_one() == 0
    assert archive.restart_partition_verification(fixture.day)["status"] == "partition_verification_restarted"
    for ordinal in (1, 2, 3):
        progress = worker().verify_next_page(fixture.day)
        assert progress["status"] == "book_prefix_verified" and progress["last_receive_ordinal"] == ordinal
    assert worker().verify_next_page(fixture.day)["status"] == "page_verified"
    assert worker().verify_partition(fixture.day)["row_count"] == 2
    with storage.database.session() as session:
        assert archive._page_catalogs(session, page["manifest_id"]) == catalogs_before
        assert session.execute(text("SELECT count(*) FROM market.fact_archive_verifications")).scalar_one() == 2
