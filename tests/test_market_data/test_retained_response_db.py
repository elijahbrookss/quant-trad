"""Retained response decisions over real canonical inputs, isolated owner only."""
from dataclasses import replace
from datetime import datetime, timedelta
import json

import pytest
from sqlalchemy import text

from market_data.book_certification import book_contract, unpack_book_contract
from market_data.canonical_adapters import canonicalize_response_feature
from market_data.market_state import derive_response_features, derive_trade_flow_feature
from market_data.stream_enrollment import book_output_series
from portal.backend.service.market import continuous_stream_collector as collector
from portal.backend.service.storage.repos import market_structure
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from tests.test_market_data import test_continuous_l2_prefix_recovery_db as raw
from tests.test_market_data.test_book_delivery_range_db import _cut
from tests.test_market_data.test_book_handoff_db import _review
from tests.test_market_data.test_book_quote_decision_db import _interrupt, quotes
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_flow_retention_db import _flow_fixture
from tests.test_market_data.test_fact_storage_tiers_db import _placement, storage
from tests.test_market_data.test_mixed_book_retirement_db import _prepare_day
from tests.test_market_data.test_source_only_book_db import _capture, _make_book

pytestmark = pytest.mark.db


def _response_source(storage, tmp_path, monkeypatch, *, ends, late=False, terminal=True, deep=False, tail_us=None,
                     source_day=None, spacing_us=160_000):
    flow = _flow_fixture(storage, tmp_path, monkeypatch)
    feature_id = storage.repo.register_series(instrument_id="storage-fixture", fact_type="market.trade_flow_feature",
        contract_version="market.trade_flow_feature.v1", timeframe_seconds=1)
    feature = derive_trade_flow_feature(series_id=feature_id, source_trade_flow_series_id=flow.flow_series,
        aggregate=flow.complete, trades=[flow.trades[1]], computed_at=flow.complete.known_at)
    series = storage.repo.register_series(instrument_id="storage-fixture", fact_type="market.market_response",
        contract_version="market.market_response.v1", timeframe_seconds=1)
    f = _make_book(storage, tmp_path, monkeypatch, segmented=False)
    if not late:
        assert f.repo.ingest_market_state_features(flow_facts=[feature]).inserted_count == 1

    # Synthetic owner for exact response inputs. Handoff is covered separately.
    prior = f.claim
    outputs = book_output_series(prior.series_id, prior.config["bbo_series_id"], prior.config["depth_series_id"], series)
    config = dict(prior.config, schema_version="market_structure_l2_stream_config.v1", manifest_hash="a"*64,
                  response_feature_series_id=series, trade_series_id=flow.trade_series, output_series=outputs,
                  flow_feature_series_ids={"1": feature_id}, product_definition_version_id="flow-retention.product.v1")
    review = replace(_review(replace(prior, config=config), 0), delivery="retained")
    f.claim = replace(prior, segmented_book=True, session_id="mss_"+"9"*32,
                      definition_generation=prior.definition_generation+1, config=review.successor_config(config))
    with storage.database.session() as tx:
        tx.execute(text("""
            UPDATE market.stream_definitions SET generation=:generation,config=CAST(:config AS jsonb)
            WHERE id=:definition
        """), dict(definition=prior.definition_id, generation=f.claim.definition_generation,
                   config=json.dumps(f.claim.config)))
        tx.execute(text("""
            INSERT INTO market.book_segment_sessions(session_id,definition_id,series_id,source_id,contract)
            VALUES(:session,:definition,:series,:source,CAST(:contract AS jsonb))
        """), dict(session=f.claim.session_id, definition=prior.definition_id, series=prior.series_id,
                   source=prior.source_id, contract=json.dumps(book_contract(f.claim))))
    f.writer = collector._SessionEventWriter(f.repo, f.claim)

    def capture(f, root):
        events = [(1_000_000, "10"), (1_400_000, "9"), (1_600_000, "4"), (2_200_000, "7")]
        if deep:
            events.extend((2_200_000 + i * spacing_us, str(7 + i % 2)) for i in range(1, 351))
        if tail_us is not None:
            events[0] = (125_419, "10")
            events.append((tail_us, "8"))

        def entries(first, last, clock):
            for ordinal in range(first, last + 1):
                at_us, depth = events[ordinal - 1]
                levels = [("bid", "99.98", depth)]
                if ordinal == 1:
                    levels.append(("offer", "100.02", "11"))
                    if deep:
                        levels.extend(("bid", f"{99.97 - i/100:.2f}", "1") for i in range(687))
                        levels.extend(("offer", f"{100.03 + i/100:.2f}", "1") for i in range(736))
                kind = "snapshot" if ordinal == 1 else "update"
                clock.setattr(raw, "BASE", flow.start + timedelta(seconds=-ordinal, microseconds=at_us))
                yield ordinal, "l2_data", ordinal - 1, kind, levels

        after = 0
        for i, end in enumerate(ends):
            with monkeypatch.context() as clock:
                _capture(f, root, entries(after + 1, end, clock), ordinal=i,
                         terminal=terminal and end == len(events))
            after = end

    day, reader, _, _, _, scope = _prepare_day(storage, f, tmp_path, monkeypatch, False, capture=capture, day=source_day)
    monkeypatch.setattr(market_structure, "canonical_fact_storage_repository", reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=f.store, temporary_directory=tmp_path / "staging")
    return f, flow, feature, day, scope, archive


@pytest.mark.parametrize("late,tail_us", [(False, None), (True, None), (False, 62_000_001), (True, 62_000_001)])
def test_response_pin_replays_original_trade_and_flow_cut(storage, tmp_path, monkeypatch, late, tail_us):
    f, flow, feature, day, scope, archive = _response_source(
        storage, tmp_path, monkeypatch, ends=(5,) if tail_us else (1, 2, 3, 4), late=late, tail_us=tail_us)
    config = f.claim.config
    series = config["response_feature_series_id"]
    feature_id = feature.series_id
    assert _archive_day(archive, day)["status"] == "partition_verified"
    _placement(monkeypatch, storage.today - timedelta(days=1))
    spans = list(f.service.certified_book_spans(**scope))
    cut = _cut(spans[-1])
    states = [state for span in spans for state in span.states]
    wrong = book_contract(f.claim)
    wrong["config"]["flow_feature_series_ids"] = {"1": flow.flow_series}
    with pytest.raises(ValueError, match="response_series_scope_mismatch"):
        f.repo._retained_book_responses(states, contract=wrong, saved=None)

    def submit(decision=None):
        return f.service.retain_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path,
                                             ordinal=1, decision=decision)

    def get(series):
        return storage.repo.read_facts(series_id=series, start=flow.start, end=flow.start + timedelta(seconds=5))

    with monkeypatch.context() as limit:
        limit.setattr("market_data.book_calculation.RESPONSE_MAX_LEVELS", 1)
        with pytest.raises(ValueError, match="book_response_limit"):
            submit(cut)

    # Tighten only this fixture. With an eligible one-sided bucket, zero
    # slots must fail before reservation and one must reach the real writer.
    _, _, quote_rows = market_structure._retained_response_bounds(states)
    if not late:
        with monkeypatch.context() as limit:
            limit.setattr(market_structure, "_MAX_FRESH_ROWS", quote_rows)
            with pytest.raises(ValueError, match="too many fresh quote and response rows"):
                submit(cut)
        assert not f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2]

    ingest = f.repo.ingest_market_state_features

    def crash(**kwargs):
        ingest(**kwargs)
        raise RuntimeError("lost before receipt")

    with monkeypatch.context() as patch:
        patch.setattr(market_structure, "_MAX_FRESH_ROWS", quote_rows + int(not late))
        patch.setattr(f.repo, "ingest_market_state_features", crash)
        with pytest.raises(RuntimeError, match="lost before receipt"):
            submit(cut)
    assert not get(series) and not get(config["bbo_series_id"])
    _, _, rows = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)
    pin = rows[1, False]["response"]
    clock = datetime.fromisoformat(pin["computed_at"])
    assert clock > cut.computed_at
    assert pin["trades"]["rows"] == 1 and pin["flow"]["rows"] == int(not late)
    if late:
        assert pin["flow"]["commit"] == 0
        assert ingest(flow_facts=[feature]).inserted_count == 1
    else:
        canonical = storage.repo._iter_canonical_rows_with_session

        def altered(session, **kwargs):
            if kwargs["series_id"] != feature_id:
                yield from canonical(session, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(storage.repo, "_iter_canonical_rows_with_session", altered)
            with pytest.raises(RuntimeError, match="response_inputs_changed"):
                submit()
        # All inputs can retire while the decision waits for its retry.
        reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
        for date in (day, flow.source_day, flow.flow_day):
            if date != day:
                assert _archive_day(archive, date)["status"] == "partition_verified"
            for _ in range(16):
                result = reclaim.reclaim_partition(date, eligible_before=storage.today, execute=True)
                if result["status"] != "cold_page_admitted":
                    break
            assert result["status"] == "partition_reclaimed"

        if tail_us:
            # Exhaust a cold attempt after reserving hot inputs. A retry
            # under a fresh deadline must retain the original clocks and cut.
            from core import execution_control
            from market_data.cold_history import ColdHistoryReader
            read = ColdHistoryReader.iter_range

            with monkeypatch.context() as patch:
                def expire(*args, **kwargs):
                    assert execution_control.current_execution_control().remaining_seconds() > 0
                    now = execution_control.monotonic()
                    patch.setattr(execution_control, "monotonic", lambda: now + 3601)
                    yield from read(*args, **kwargs)

                patch.setattr(ColdHistoryReader, "iter_range", expire)
                with pytest.raises(execution_control.ExecutionBudgetExceededError):
                    submit()
            assert f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2] == rows

    receipt = submit()
    assert submit() == receipt
    assert receipt["response_count"] == int(not late)
    assert receipt["inserted"] == len(receipt["versions"])
    if late:
        assert not get(series)
    else:
        _, contract = unpack_book_contract(book_contract(f.claim))
        response, = derive_response_features(states, [flow.trades[0]], [feature], contract=contract,
                                             series_id=series, computed_at=clock)
        fact, = get(series)
        assert fact.fact == canonicalize_response_feature(response)
        assert receipt["versions"][-1] == fact.fact_version_id

@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
def test_response_excludes_quote_carry_and_timer(storage, quotes, tmp_path):
    f = quotes
    first, _, last = f.spans
    session = f.claim.session_id

    class NoReuse:
        def take_predecessor(self, *args):
            pytest.fail("carry and timer must restore their own original range")

    def submit(n, decision):
        receipt = f.service.retain_book_quotes(session_id=session, ordinal=n, storage_root=tmp_path, decision=decision,
                                               _publication=NoReuse() if n > 1 else None)
        _, _, rows = f.repo.book_quote_context(session_id=session, ordinal=n)
        return receipt, rows[n, False]

    assert submit(1, _cut(first))[0]["response_count"] == 0
    decision = _cut(last)
    receipt, pin = submit(2, decision)
    assert receipt["response_count"] == 0
    assert last.states[0].effective_at > first.states[0].effective_at
    assert datetime.fromisoformat(pin["response"]["start"]) == last.states[0].effective_at - timedelta(seconds=2)
    receipt, timer = submit(3, replace(decision, computed_at=decision.computed_at + timedelta(seconds=2)))
    assert receipt["versions"]
    assert "response" not in timer and "response_count" not in receipt


@pytest.mark.parametrize("ends,accumulated", [((4,), False), ((3, 4), False), ((3, 4), True)])
def test_response_owner_keeps_original_spool_decisions(storage, tmp_path, monkeypatch, ends, accumulated):
    from portal.backend.service.storage.repos.book_segment_retention import publish_next

    f, flow, feature, day, scope, archive = _response_source(
        storage, tmp_path, monkeypatch, ends=ends, terminal=not accumulated)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    series = f.claim.config["response_feature_series_id"]

    def publish():
        with storage.database.session() as tx:
            archive._lock(tx, day)
            assert publish_next(archive, tx, day, None)

    def advance():
        return f.service.advance_book_quotes(**owner)

    with pytest.raises(RuntimeError, match="source_uncertified"):
        advance()
    publish()
    marker = None
    if accumulated:
        publish()
        segment, _, records, reducer, _, _ = list(f.runtime._managed_recovery_prefix(f.claim, f.store))[-1]
        marker = _interrupt(f, tmp_path, reducer, segment, records[-1])
    _placement(monkeypatch, storage.today - timedelta(days=1))
    write = f.repo.ingest_market_state_features

    def fail(**kwargs):
        write(**kwargs)
        raise RuntimeError("lost before owner receipt")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", fail)
        with pytest.raises(RuntimeError, match="lost before owner receipt"):
            advance()
    first = advance()
    assert first["response_count"] == int(len(ends) == 1)
    if len(ends) == 2:
        if not accumulated:
            with pytest.raises(RuntimeError, match="source_uncertified"):
                advance()
            publish()
        assert advance()["response_count"] == 0
    assert advance() is None
    spans = list(f.service.certified_book_spans(**scope))
    assert tuple(s.last_receive_ordinal for s in spans) == ends
    _, valuation = unpack_book_contract(book_contract(f.claim))
    ordinal, _, rows = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=None)
    assert ordinal == len(ends) and rows[1, True] == first
    expected = []
    for n, span in enumerate(spans, 1):
        pin = rows[n, False]
        assert pin["decision"]["through_manifest_id"] == span.manifest_id
        assert pin["decision"]["interruption_hash"] == (marker if n == len(ends) else None)
        # The collector applies the existing formula once to each spool's fresh states.
        expected.extend(derive_response_features(
            span.states, [flow.trades[0]], [feature], contract=valuation, series_id=series,
            computed_at=datetime.fromisoformat(pin["response"]["computed_at"])))
    actual = storage.repo.read_facts(series_id=series, start=flow.start, end=flow.start+timedelta(seconds=5))
    assert [row.fact for row in actual] == [canonicalize_response_feature(row) for row in expected]


@pytest.mark.parametrize("spacing_us,seconds", [(160_000, 58), (203_000, 73)])
def test_response_deep_spool_matches_all_full_book_outputs(storage, tmp_path, monkeypatch, spacing_us, seconds):
    from market_data.canonical_adapters import (
        DERIVED_MARKET_STATE_SOURCE, canonicalize_bbo_feature, canonicalize_depth_feature,
    )
    from market_data.market_state import ResponsePoint, derive_book_features

    f, flow, feature, day, scope, archive = _response_source(
        storage, tmp_path, monkeypatch, ends=(354,), deep=True, spacing_us=spacing_us)
    assert _archive_day(archive, day)["status"] == "partition_verified"
    _placement(monkeypatch, storage.today - timedelta(days=1))
    span, = f.service.certified_book_spans(**scope)
    assert sum(len(s.bids) + len(s.asks) for s in span.states) == 504_450
    _, valuation = unpack_book_contract(book_contract(f.claim))
    config = f.claim.config
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    responses = f.repo._retained_book_responses

    def compare(states, **options):
        assert len(states) == len(span.states)
        assert sum(isinstance(s, ResponsePoint) for s in states) == 354 - seconds
        for actual, original in zip(states, span.states, strict=True):
            assert (actual.source_position, actual.state_hash, actual.known_at, actual.effective_at) == (
                original.source_position, original.state_hash, original.known_at, original.effective_at)
        return responses(states, **options)

    monkeypatch.setattr(f.repo, "_retained_book_responses", compare)
    receipt = f.service.advance_book_quotes(**owner)
    assert receipt["response_count"] == 1
    assert f.service.retain_book_quotes(**owner, ordinal=1) == receipt
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2][1, False]
    bbo, depth = derive_book_features(
        span.states, contract=valuation, bbo_series_id=config["bbo_series_id"],
        depth_series_id=config["depth_series_id"], computed_at=datetime.fromisoformat(pin["decision"]["computed_at"]))
    response = derive_response_features(
        span.states, [flow.trades[0]], [feature], contract=valuation, series_id=config["response_feature_series_id"],
        computed_at=datetime.fromisoformat(pin["response"]["computed_at"]))
    assert (len(bbo), len(depth), len(response)) == (seconds, 3 * seconds, 1)
    ids = set()
    for expected, adapter in ((bbo, canonicalize_bbo_feature), (depth, canonicalize_depth_feature),
                              (response, canonicalize_response_feature)):
        actual = storage.repo.read_facts(series_id=expected[0].series_id, start=flow.start,
                                         end=flow.start + timedelta(seconds=seconds + 1))
        ids.update(row.fact_version_id for row in actual)
        assert {row.fact.row_hash for row in actual} == {
            adapter(item, source=DERIVED_MARKET_STATE_SOURCE).row_hash for item in expected}
    assert len(ids) == 4 * seconds + 1 and ids == set(receipt["versions"])


@pytest.mark.parametrize("tail_us", [61_541_116, 62_000_000, 62_000_001, 126_000_001])
def test_retained_response_reads_exact_interval_with_sparse_flows(storage, tmp_path, monkeypatch, tail_us):
    # The first case reproduces a 61.415697s spool. The others straddle
    # the original 65-start threshold or span 130 possible starts.
    f, flow, feature, day, scope, archive = _response_source(
        storage, tmp_path, monkeypatch, ends=(5,), tail_us=tail_us)
    assert _archive_day(archive, day)["status"] == "partition_verified"
    _placement(monkeypatch, storage.today - timedelta(days=1))
    span, = f.service.certified_book_spans(**scope)
    first = flow.start + timedelta(microseconds=125_419)
    last = flow.start + timedelta(microseconds=tail_us)
    assert (span.states[0].effective_at, span.states[-1].effective_at) == (first, last)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    reads = []
    read = storage.repo._iter_canonical_rows_with_session

    def observe(session, **kwargs):
        from core.execution_control import current_execution_control
        assert kwargs["max_revisions"] == 50_000
        assert current_execution_control().remaining_seconds() > 0
        reads.append((kwargs["series_id"], kwargs["start"], kwargs["end"]))
        yield from read(session, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(storage.repo, "_iter_canonical_rows_with_session", observe)
        receipt = f.service.advance_book_quotes(**owner)
    start, end = first - timedelta(seconds=2), last + timedelta(seconds=2)
    assert reads == [(series, start, end) for series in (flow.trade_series, feature.series_id)]
    assert receipt["response_count"] == 1 and f.service.retain_book_quotes(**owner, ordinal=1) == receipt
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2][1, False]["response"]
    assert (pin["start"], pin["end"]) == (start.isoformat(), end.isoformat())
    _, valuation = unpack_book_contract(book_contract(f.claim))
    expected, = derive_response_features(span.states, [flow.trades[0]], [feature], contract=valuation,
                                         series_id=pin["response_series_id"],
                                         computed_at=datetime.fromisoformat(pin["computed_at"]))
    actual, = storage.repo.read_facts(series_id=pin["response_series_id"], start=start, end=end)
    assert actual.fact.row_hash == canonicalize_response_feature(expected).row_hash
    assert receipt["versions"][-1] == actual.fact_version_id


def test_response_candidate_cap_precedes_hot_hydration(storage, tmp_path, monkeypatch):
    from tests.test_market_data.test_fact_storage_tiers_db import _ingest, BASE

    _response_source(storage, tmp_path, monkeypatch, ends=(5,), tail_us=62_000_001)
    _placement(monkeypatch, storage.today - timedelta(days=1))
    first = _ingest(storage)
    corrected = replace(storage.fact, payload={**storage.fact.payload, "rate": "0.2", "raw_rate": "0.2"},
                        accepted_at=BASE + timedelta(seconds=1), known_at=BASE + timedelta(seconds=1))
    assert _ingest(storage, corrected).corrected_count == 1
    reader = market_structure.canonical_fact_storage_repository

    def read(limit, ceiling=None):
        with storage.database.session() as session:
            return list(storage.repo._iter_canonical_rows_with_session(
                session, series_id=storage.series_id, start=BASE, end=BASE + timedelta(seconds=1),
                known_at_lte=None, as_of_commit_seq=ceiling, storage_repository=reader, max_revisions=limit))

    assert read(None) == read(2)
    assert read(1, first.max_commit_seq)[0]["revision"] == 1
    monkeypatch.setattr(reader, "hydrate_rows", lambda *args: pytest.fail("hydrated over-budget hot candidates"))
    with pytest.raises(ValueError, match="canonical_revision_limit_exceeded"):
        read(1)


@pytest.mark.parametrize("tail_us", [62_000_000, 62_000_001])
def test_empty_input_deadline_and_ambient_control(storage, tmp_path, monkeypatch, tail_us):
    from core import execution_control as control

    f, _, feature, day, _, archive = _response_source(
        storage, tmp_path, monkeypatch, ends=(5,), tail_us=tail_us, late=True)
    assert _archive_day(archive, day)["status"] == "partition_verified"
    _placement(monkeypatch, storage.today - timedelta(days=1))
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    read = storage.repo._iter_canonical_rows_with_session

    with monkeypatch.context() as patch:
        def finish(session, **kwargs):
            yield from read(session, **kwargs)
            if kwargs["series_id"] == feature.series_id:
                assert kwargs["as_of_commit_seq"] == 0
                now = control.monotonic()
                patch.setattr(control, "monotonic", lambda: now + 3601)

        patch.setattr(storage.repo, "_iter_canonical_rows_with_session", finish)
        with pytest.raises(control.ExecutionBudgetExceededError):
            f.service.advance_book_quotes(**owner)

    outer = control.ExecutionControl()
    with control.controlled_execution(outer):
        with pytest.raises(RuntimeError, match="attempt_deadline_required"):
            f.service.advance_book_quotes(**owner)
        assert outer.remaining_seconds() is None
        with storage.database.session() as session:
            assert session.scalar(text("SELECT count(*) FROM market.book_quote_decisions")) == 0

        outer.limit(seconds=600)
        now = control.monotonic()
        monkeypatch.setattr(control, "monotonic", lambda: now + 120)
        receipt = f.service.advance_book_quotes(**owner)
        assert receipt["response_count"] == 0
        assert outer.remaining_seconds() > 400
