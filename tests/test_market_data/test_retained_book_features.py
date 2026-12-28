"""Prospective candidate parity only. No enrollment, database or publication."""
from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest

from market_data.book_certification import BookDeliveryRange, CertifiedBookSpan, book_contract, unpack_book_contract
from market_data.canonical_adapters import canonicalize_bbo_feature, canonicalize_depth_feature
from market_data.market_state import derive_book_features
from market_data.order_book import BookSide, L2EventType, Level2BookReconstructor
from market_data.stream_enrollment import BookDeliveryRelease, book_output_series
from portal.backend.service.market.book_projection import VERIFIER_VERSION, prefix_hash
from portal.backend.service.market.market_structure_service import _stable_hash, retained_book_features
from tests.test_market_data.test_market_state_phase3 import SOURCE
from tests.test_market_data.test_order_book_phase2 import BASE_TIME, _event


SESSION = "mss_" + "b" * 32


def _at(ms):
    return BASE_TIME + timedelta(milliseconds=ms)


def _contract(delivery="retained"):
    review = BookDeliveryRelease(
        review_id="isolated", manifest_hash="a" * 64, definition_id="ms-l2-bip",
        definition_generation=1, control_generation=0, session_id="mss_" + "a" * 32,
        lease_generation=1, series_id=10, bbo_series_id=20, depth_series_id=21,
        response_feature_series_id=22, delivery=delivery,
    )
    config = review.successor_config(dict(
        schema_version="market_structure_l2_stream_config.v1", manifest_hash=review.manifest_hash,
        bbo_series_id=20, depth_series_id=21, response_feature_series_id=22,
        output_series=book_output_series(10, 20, 21, 22), trade_series_id=30,
        flow_feature_series_ids={"1": 31}, base_currency="BTC", quote_currency="USD",
        provider_size_unit="contracts", contract_size="0.01",
        product_definition_version_id="coinbase.BIP-20DEC30-CDE.product_contract.v1",
    ))
    return book_contract(SimpleNamespace(
        provider_product_id="BIP-20DEC30-CDE", definition_id=review.definition_id,
        definition_generation=2, contract_version="market.l2_book.v1", series_id=10, config=config,
    ))


@pytest.fixture
def spans():
    # Real post-event states and validity intervals, synthetic receipt envelopes.
    contract = _contract()
    product, valuation = unpack_book_contract(contract)
    reducer = Level2BookReconstructor(series_id=10, contract=product)
    result = []
    chain = None
    clocks = [(100, 130), (100, 170), (50, 300), (1100, 1300),
              (2200, 2300), (3100, 3200), (2900, 4650)]
    for n, (effective, received) in enumerate(clocks, 1):
        snapshot = n in (1, 5)
        updates = [(BookSide.BID, "99.99", "0" if n == 4 else str(n))]
        if snapshot:
            updates.append((BookSide.ASK, "100.01", "9"))
        event = _event(
            event_type=L2EventType.SNAPSHOT if snapshot else L2EventType.UPDATE,
            receive_ordinal=n, sequence_num=n, updates=updates,
        )
        event = replace(
            event, position=replace(event.position, session_id=SESSION),
            mutations=tuple(replace(m, provider_event_time=_at(effective)) for m in event.mutations),
            provider_message_time=_at(effective), received_at=_at(received),
            accepted_at=_at(received + 1), known_at=_at(received + 1),
        )
        applied = reducer.process(event)
        assert applied.accepted == (n != 4)
        chain = prefix_hash(chain, event.material_hash)
        result.append(CertifiedBookSpan(
            manifest_id=f"m{n}", series_id=10, session_id=SESSION, connection_epoch=0,
            first_receive_ordinal=n, last_receive_ordinal=n,
            first_received_at=event.received_at, last_received_at=event.received_at,
            known_at=_at(received + 2), states=(applied.state,) if applied.state else (),
            closures=tuple(v for v in applied.validity_versions if v.closing_position),
            max_commit_seq=n, source_hash=event.material_hash, prefix_hash=chain,
            contract_hash=_stable_hash(contract), valuation_hash=valuation.material_hash,
            verifier_version=VERIFIER_VERSION, trade_series_id=30,
        ))
    return result


def _range(spans, **changes):
    args = dict(
        previous_prefix_hash=None, previous_manifest_id=None, through_manifest_id=spans[-1].manifest_id,
        through_prefix_hash=spans[-1].prefix_hash, as_of_commit_seq=6, computed_at=_at(3300),
        interruption_hash=None, source_cutoff=changes.get("computed_at", _at(3300)),
    )
    return BookDeliveryRange(**(args | changes))


def _decision(spans, *, contract=None, session_id=SESSION, carry=None, **changes):
    return retained_book_features(
        iter(spans), contract=contract or _contract(), session_id=session_id,
        decision=_range(spans, **changes), carry=carry,
    )


def _legacy(spans, cutoff):
    return derive_book_features(
        (state for span in spans for state in span.states),
        contract=unpack_book_contract(_contract())[1], bbo_series_id=20,
        depth_series_id=21, computed_at=cutoff,
    )


def test_one_decision_ties_gaps_and_incomplete_bucket(spans):
    chunks = spans[:6]
    expected = _legacy(chunks, _at(3300))
    quotes, depth = _decision(chunks)
    assert (quotes, depth) == expected
    # Equal effective times pick the later position. A later-arriving older
    # update loses. An invalid book generates no carry. Second three is open.
    assert [q.source_position.receive_ordinal for q in quotes] == [2, 5]
    assert [q.known_at for q in quotes] == [_at(1000), _at(3000)]
    assert quotes[0].validity_interval_id != quotes[1].validity_interval_id
    assert len(depth) == 6
    for quote in quotes:
        rows = [row for row in depth if row.bucket_start == quote.bucket_start]
        assert [row.band_bps for row in rows] == [5, 10, 25]
        assert all(row.bbo_input_fingerprint == quote.input_fingerprint for row in rows)
    for adapter, actual, legacy in zip(
        (canonicalize_bbo_feature, canonicalize_depth_feature), (quotes, depth), expected, strict=True,
    ):
        assert [adapter(row, source=SOURCE) for row in actual] == [adapter(row, source=SOURCE) for row in legacy]
    assert _decision(chunks[3:4], previous_prefix_hash=chunks[2].prefix_hash,
                     previous_manifest_id="m3") == ((), ())


def test_physical_chunking_does_not_change_the_decision(spans):
    first, second, third = spans[:3]
    digest = _stable_hash({"inputs": [span.source_hash for span in spans[:3]]})
    merged = replace(
        third, first_receive_ordinal=1, first_received_at=first.first_received_at,
        states=first.states + second.states + third.states,
        source_hash=digest, prefix_hash=prefix_hash(None, digest),
    )
    assert _decision([merged]) == _decision(spans[:3])
    assert _decision([merged], computed_at=_at(999)) == ((), ())
    assert len(_decision([merged], computed_at=_at(1000))[0]) == 1
    with pytest.raises(ValueError, match="state_mismatch"):
        _decision([replace(merged, states=merged.states[::-1])])


def test_separate_correction_does_not_synthesize_intermediate_delivery(spans):
    initial = _decision(spans[:6])
    later = _decision(spans[6:], previous_prefix_hash=spans[5].prefix_hash, previous_manifest_id="m6",
                      as_of_commit_seq=7, computed_at=_at(5000))
    assert later == _legacy(spans[6:], _at(5000))
    (correction,), bands = later
    assert correction.bucket_start == initial[0][-1].bucket_start
    assert correction.source_position.receive_ordinal == 7
    assert correction.known_at == _at(4651)
    assert correction.input_fingerprint != initial[0][-1].input_fingerprint
    assert len(bands) == 3 and all(row.known_at == correction.known_at for row in bands)
    combined = _decision(spans, as_of_commit_seq=7, computed_at=_at(5000))
    assert combined == _legacy(spans, _at(5000))
    assert [q.source_position.receive_ordinal for q in combined[0]] == [2, 7, 6]
    assert _decision(spans[:6]) == initial


def test_exact_cut_and_ownership_required(spans):
    with pytest.raises(ValueError, match="retained_contract_required"):
        _decision(spans[:1], contract=_contract("source_only"))
    with pytest.raises(ValueError, match="successor_session_required"):
        _decision(spans[:1], session_id="mss_" + "a" * 32)
    with pytest.raises(ValueError, match="incomplete"):
        _decision(spans[:5], through_prefix_hash=spans[5].prefix_hash)
    with pytest.raises(ValueError, match="scope_mismatch"):
        _decision(spans[:3], through_prefix_hash=spans[1].prefix_hash)
    for wrong in (spans[1:4], [spans[0], spans[2]], [spans[0]] * 2):
        with pytest.raises(ValueError, match="scope_mismatch"):
            _decision(wrong)
    for changed in (dict(computed_at=_at(3201)), dict(as_of_commit_seq=5)):
        with pytest.raises(ValueError, match="scope_mismatch"):
            _decision(spans[:6], **changed)
    for changed in (dict(contract_hash="f" * 64), dict(session_id="other"), dict(verifier_version="other")):
        with pytest.raises(ValueError, match="scope_mismatch"):
            _decision([replace(spans[0], **changed)])


def test_bad_state_and_late_reader_errors_fail_entire_decision(spans):
    one, two = spans[:2]
    state, = two.states
    for changed in ((state, state), (replace(state, known_at=_at(900)),),
                    (replace(state, validity_interval_id=""),), one.states):
        with pytest.raises(ValueError, match="state_mismatch"):
            _decision([one, replace(two, states=changed)])
    with pytest.raises(ValueError, match="product definition differs"):
        _decision([replace(one, states=(replace(one.states[0], product_definition_version_id="other"),))])

    def failing_reader():
        yield one
        raise RuntimeError("unaccounted raw")

    with pytest.raises(RuntimeError, match="unaccounted raw"):
        retained_book_features(
            failing_reader(), contract=_contract(), session_id=SESSION,
            decision=_range([one], as_of_commit_seq=1, computed_at=_at(1000)),
        )


def test_timer_only_retry_and_late_correction_preserve_open_seconds(spans):
    prior = _range(spans[:6])
    with pytest.raises(ValueError, match="carry_invalid"):
        _decision(spans[:6], carry=prior)
    assert _decision(spans[:6], carry=prior, computed_at=_at(3999)) == ((), ())
    with pytest.raises(ValueError, match="scope_mismatch"):
        _decision(spans[:6], computed_at=_at(5000), source_cutoff=_at(3201))
    at_end = _decision(spans[:6], carry=prior, computed_at=_at(4000), source_cutoff=prior.source_cutoff)
    assert [q.source_position.receive_ordinal for q in at_end[0]] == [6]
    assert at_end[0][0].known_at == _at(4000)
    # The earlier position still owns an unfinished second even though a
    # later input has an earlier effective time and corrects a closed second.
    combined = _decision(spans, carry=prior, computed_at=_at(5000), as_of_commit_seq=7)
    assert [q.source_position.receive_ordinal for q in combined[0]] == [7, 6]
    assert _decision(spans, carry=prior, computed_at=_at(5000), as_of_commit_seq=7) == combined
    timer = _range(spans[:6], computed_at=_at(4000))
    amended = _decision(spans, carry=timer, computed_at=_at(5000), as_of_commit_seq=7)
    assert [q.source_position.receive_ordinal for q in amended[0]] == [7]
    for changed in (dict(previous_manifest_id="m1", previous_prefix_hash=spans[0].prefix_hash),
                    dict(through_prefix_hash="a" * 64), dict(source_cutoff=_at(3201))):
        with pytest.raises(ValueError, match="carry_invalid"):
            _decision(spans, carry=replace(prior, **changed), computed_at=_at(5000), as_of_commit_seq=7)


def test_missing_or_future_interruption_is_not_a_delivery(spans):
    interrupted = replace(spans[0], interrupted_at=_at(450), interruption_hash="a" * 64)
    with pytest.raises(ValueError, match="interruption_changed"):
        _decision([interrupted])
    with pytest.raises(ValueError, match="interruption_changed"):
        _decision([spans[0]], interruption_hash=interrupted.interruption_hash)
    with pytest.raises(ValueError, match="interruption_changed"):
        _decision([interrupted], computed_at=_at(449), interruption_hash=interrupted.interruption_hash)
    # A caller-supplied carry cannot omit an interruption already detected
    # before its cutoff without an actual prior decision record.
    with pytest.raises(ValueError, match="carry_invalid"):
        _decision([interrupted], carry=_range(spans[:1]), computed_at=_at(4000),
                  interruption_hash=interrupted.interruption_hash)
    # A later boundary does not erase an accepted earlier live quote.
    assert _decision([interrupted], interruption_hash=interrupted.interruption_hash) == _decision([spans[0]])


def test_timer_carries_earlier_position_even_when_tail_has_older_effective_time(spans):
    # Position 7 arrives before this decision but its effective second has
    # already closed. Position 6 is still open. Anchor the overlap before 6.
    seven = replace(spans[6], first_received_at=_at(3290), last_received_at=_at(3290),
                    known_at=_at(3292), states=(replace(spans[6].states[0], known_at=_at(3291)),))
    original = [*spans[:6], seven]
    assert [q.source_position.receive_ordinal for q in _decision(original, as_of_commit_seq=7)[0]] == [2, 7]
    overlap = original[5:]
    pin = dict(previous_manifest_id="m5", previous_prefix_hash=spans[4].prefix_hash, as_of_commit_seq=7)
    carry = _range(overlap, **pin)
    timer = _decision(overlap, **pin, carry=carry, computed_at=_at(4000), source_cutoff=carry.source_cutoff)
    assert [q.source_position.receive_ordinal for q in timer[0]] == [6]


@pytest.mark.parametrize("changes", [
    dict(previous_manifest_id="m2"), dict(previous_prefix_hash="a" * 64),
    dict(through_manifest_id=""), dict(through_prefix_hash="bad"), dict(as_of_commit_seq=-1),
    dict(computed_at=_at(3300).replace(tzinfo=None)), dict(source_cutoff=_at(3301)),
])
def test_incomplete_delivery_bounds_are_not_an_empty_decision(spans, changes):
    with pytest.raises(ValueError, match="bounds_invalid"):
        _range(spans[:1], **changes)


def test_retained_ladder_budget_charges_peak_and_preserves_ties_and_late_updates(spans):
    from market_data.market_state import ResponsePoint, RetainedBookSelection, select_book_states

    _, contract = unpack_book_contract(_contract())
    first, tied, late = (s.states[0] for s in spans[:3])
    assert first.effective_at == tied.effective_at > late.effective_at
    width = len(first.bids) + len(first.asks)
    for incoming in (tied, late):
        # The incoming view and the old winner coexist before reduction,
        # whether the incoming state wins or loses.
        selection = RetainedBookSelection(contract=contract, max_levels=2 * width - 1)
        states = []
        selection.append(states, first)
        with pytest.raises(ValueError, match="book_response_limit"):
            selection.append(states, incoming)
        assert states == [first]

    selection = RetainedBookSelection(contract=contract, max_levels=2 * width)
    states = []
    for state in (first, tied, late):
        selection.append(states, state)
    assert selection.remaining == width
    assert states[1] is tied
    assert isinstance(states[0], ResponsePoint) and isinstance(states[2], ResponsePoint)
    assert select_book_states(states, contract=contract, computed_at=_at(1000)) == {_at(0): tied}
    with pytest.raises(ValueError, match="candidate_missing"):
        select_book_states(states[:1], contract=contract, computed_at=_at(1000))

    # A carried spool cannot displace a fresh spool's winner or reset its budget.
    fresh = []
    selection.append(fresh, late)
    assert fresh == [late] and selection.remaining == 0
    with pytest.raises(ValueError, match="book_response_limit"):
        selection.append([], first)


def test_response_bounds_count_occupied_utc_seconds_across_offsets_and_out_of_order_states():
    from datetime import timezone
    from portal.backend.service.storage.repos.market_structure import _retained_response_bounds

    base = BASE_TIME.replace(microsecond=0)
    # In this offset each pair straddles a local second. Only the UTC bucket matters.
    offset = timezone(timedelta(milliseconds=500))
    states = [SimpleNamespace(effective_at=(base + timedelta(seconds=i, milliseconds=ms)).astimezone(offset))
              for i in reversed(range(63)) for ms in (750, 250)]
    assert _retained_response_bounds(states) == (base + timedelta(milliseconds=250),
                                                  base + timedelta(seconds=62, milliseconds=750), 252)


def test_response_bounds_keep_both_occurrences_of_a_repeated_hour():
    from datetime import UTC, datetime
    from zoneinfo import ZoneInfo
    from portal.backend.service.storage.repos.market_structure import _retained_response_bounds

    zone = ZoneInfo("America/New_York")
    first = datetime(2026, 11, 1, 5, 5, tzinfo=UTC)
    last = first + timedelta(hours=1)
    for times in ((first, last), (last, first)):
        states = [SimpleNamespace(effective_at=t.astimezone(zone)) for t in times]
        assert _retained_response_bounds(states) == (first, last, 8)
    mixed = [SimpleNamespace(effective_at=first.replace(tzinfo=None)), SimpleNamespace(effective_at=last)]
    assert _retained_response_bounds(mixed) == (first, last, 8)


def test_retained_flow_admission_does_not_extend_research_response_window():
    from market_data.book_calculation import BookResponseRequest, calculate_book_window

    start = BASE_TIME.replace(microsecond=0)
    end = start + timedelta(seconds=61)
    _, contract = unpack_book_contract(_contract())
    with pytest.raises(ValueError, match="at most one minute"):
        calculate_book_window(
            (), definition_id="l2", session_id=SESSION, series_id=10, start=start, end=end,
            cutoff=end, as_of_commit_seq=1, contract=contract, bands_bps=(10,),
            response=BookResponseRequest(30, 1, 31, 1, 22), store=object(),
        )


def test_response_work_counts_actual_eligible_flow_ends_including_aligned_last():
    from portal.backend.service.storage.repos.market_structure import _retained_response_flows

    base = BASE_TIME.replace(microsecond=0)
    flows = [SimpleNamespace(bucket_start=base + timedelta(seconds=i),
                             bucket_end=base + timedelta(seconds=i + 1)) for i in range(-1, 65)]
    # Original maximum of 62 complete ends. Padded edge rows cannot contribute.
    first = base + timedelta(microseconds=1)
    assert _retained_response_flows(flows, first, base + timedelta(seconds=62)) == flows[1:63]
    assert _retained_response_flows(flows[::2], first, base + timedelta(days=1)) == flows[2::2]
    with pytest.raises(ValueError, match="book_response_limit"):
        _retained_response_flows(flows, first, base + timedelta(seconds=63))


@pytest.mark.parametrize("seconds,buckets,two_sided", [
    (76, 44, 5), (76, 44, 28), (76, 44, 29), (73, 42, 42), (73, 43, 43),
    (94, 0, 0), (94, 1, 0), (63, 62, 62), (67, 0, 0), (69, 3, 3), (72, 26, 26), (73, 2, 2),
])
def test_retained_budget_counts_distinct_verified_directions(seconds, buckets, two_sided):
    from market_data.book_calculation import check_response_inputs
    from market_data.market_state import trade_flow_input_fingerprint
    from market_data.structure import MarketSide
    from tests.test_market_data.test_market_state_phase3 import BASE, _contract, _state, _trade
    from portal.backend.service.storage.repos.market_structure import _retained_response_bounds

    states = [_state(i + 1, str(i)) for i in range(seconds)]
    _, _, quote_rows = _retained_response_bounds(states)
    assert quote_rows == 4 * seconds
    trades, flows = [], []
    for i in range(buckets):
        # Multiple trades of the same side produce at most one response.
        sides = (MarketSide.BUY, MarketSide.SELL if i < two_sided else MarketSide.BUY)
        block = [_trade(f"{i}-{j}", offset=f"{i}.{j}", side=side, price="100.02",
                        receive_ordinal=2 * i + j + 1) for j, side in enumerate(sides)]
        trades.extend(block)
        flows.append(SimpleNamespace(
            bucket_start=BASE + timedelta(seconds=i), trade_count=len(block), interval_seconds=1,
            aggregate_material_hash="a" * 64, input_fingerprint=trade_flow_input_fingerprint("a" * 64, block),
        ))

    def check():
        check_response_inputs(states, trades, flows, contract=_contract(), require_complete=False,
                              max_response_rows=376 - quote_rows)

    if quote_rows + buckets + two_sided > 376:
        with pytest.raises(ValueError, match="book_response_limit"):
            check()
    else:
        check()
    if flows:
        flows[-1].input_fingerprint = "f" * 64
        with pytest.raises(ValueError, match="exact directed trades disagree"):
            check()


def test_response_refuses_excess_fresh_winners_before_opening_snapshot(monkeypatch):
    from portal.backend.service.storage.repos import market_structure

    def unexpected(**kwargs):
        pytest.fail("opened a response snapshot before checking fresh output work")

    monkeypatch.setattr(market_structure.market_storage_lifecycle_repository, "dataset_snapshot_session", unexpected)
    states = [SimpleNamespace(effective_at=BASE_TIME + timedelta(seconds=2 * i)) for i in range(95)]
    with pytest.raises(ValueError, match="too many fresh quote seconds"):
        market_structure.market_structure_repository._retained_book_responses(states, contract=_contract(), saved=None)
