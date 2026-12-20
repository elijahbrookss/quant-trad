"""Explicit L2 research derivation never changes recorded values or v1 contracts."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal, localcontext
import json
from types import SimpleNamespace

import pytest

from market_data.book_calculation import BOOK_CALCULATION
from market_data.market_state import derive_book_features
from market_data.order_book import BookValidityStatus
from portal.backend.service.market.frozen_dataset_service import (
    prepare_book_calculation, read_frozen_book_calculation,
)
from tests.test_market_data.test_market_state_phase3 import BASE, _contract, _state


def _span(*states, first=1, last=1, commit=5, seen=2, epoch=1, closures=()):
    return SimpleNamespace(
        series_id=10, session_id="session-1", connection_epoch=epoch,
        first_receive_ordinal=first, last_receive_ordinal=last,
        first_received_at=BASE, last_received_at=BASE + timedelta(seconds=seen - 1),
        known_at=BASE + timedelta(seconds=seen), states=states, closures=closures,
        max_commit_seq=commit, source_hash=f"{last:064x}",
        prefix_hash="b" * 64, contract_hash="a" * 64, valuation_hash=_contract().material_hash,
        verifier_version="market.book.source.v1",
    )


def _prepare(*spans, **changes):
    class Certified:
        def certified_book_spans(self, *, definition_id, session_id, window):
            assert (definition_id, session_id) == ("l2-bip", "session-1")
            yield from spans

    request = {
        "definition_id": "l2-bip", "session_id": "session-1", "series_id": 10,
        "start": BASE, "end": BASE + timedelta(seconds=3),
        "cutoff": BASE + timedelta(seconds=4), "as_of_commit_seq": 15,
        "contract": _contract(), "bands_bps": (5, 15, 25),
        "calculation": BOOK_CALCULATION,
    }
    return prepare_book_calculation(market_structure=Certified(), **(request | changes))


def _material(result):
    return read_frozen_book_calculation(
        result["binding"], expected_binding_hash=result["binding_hash"],
    )


def test_calculated_15bp_uses_exact_levels_and_original_units_without_changing_v1():
    state = _state(
        1, "0.4",
        bids=(("99.7", "100"), ("99.85", "2"), ("99.98", "3")),
        asks=(("100.02", "4"), ("100.15", "7"), ("100.3", "99")),
    )
    result = _prepare(_span(state))
    retained = json.loads(json.dumps(result))
    assert retained["binding"]["recorded_delivery"] is False
    material = _material(retained)
    row, = material["samples"]
    five, fifteen, _ = row["depth"]
    assert five["values"]["bid_quantity"] == "3"
    values = fifteen["values"]
    assert (values["bid_quantity"], values["ask_quantity"]) == ("5", "11")
    assert Decimal(values["bid_base"]) == Decimal("0.05")
    assert Decimal(values["imbalance"]) == Decimal("-0.375")
    assert "known_at" not in row
    assert retained["binding"]["computed_at"] > row["source_known_at"]
    quote, depth = derive_book_features(
        (state,), contract=_contract(), bbo_series_id=20, depth_series_id=21,
        computed_at=BASE + timedelta(seconds=4),
    )
    assert [item.band_bps for item in depth] == [5, 10, 25]
    assert row["quote"]["input_fingerprint"] == quote[0].input_fingerprint
    assert Decimal(five["values"]["imbalance"]) == depth[0].imbalance
    with pytest.raises(ValueError, match="band is unsupported"):
        replace(depth[0], band_bps=15)
    with localcontext() as context:
        context.prec = 8
        regenerated = _prepare(_span(state))
    assert result["binding"]["calculation_hash"] == regenerated["binding"]["calculation_hash"]
    assert result["binding"]["calculation_hash"] != _prepare(
        _span(state), bands_bps=(15,)
    )["binding"]["calculation_hash"]


def test_late_update_and_same_second_tie_across_boundaries_remain_exact():
    s1, s2, s3 = _state(1, "0.5"), _state(2, "0.5"), _state(3, "0.1")
    together = _material(_prepare(_span(s1, s2, s3, last=3)))
    split = _material(_prepare(_span(s1), _span(s2, s3, first=2, last=3)))
    assert split["samples"] == together["samples"]
    assert split["samples"][0]["source_position"]["receive_ordinal"] == 2
    assert len(split["certified_sources"]) == 2
    assert len(split["quality"]["excluded_seconds"]) == 2
    assert not any(row["status"] == "quiet" for row in split["quality"]["excluded_seconds"])


def test_prefix_respects_known_at_and_series_commit_cutoff_and_controls():
    left = _span(_state(1, "0.2"))
    later = _span(_state(2, "0.9"), first=2, last=2, commit=17, seen=5)
    old = _material(_prepare(left))
    assert _material(_prepare(left, later)) == old
    assert _material(_prepare(left, later, as_of_commit_seq=20))['samples'] == old['samples']
    assert _material(_prepare(left, later, cutoff=BASE + timedelta(seconds=6)))['samples'] == old['samples']
    latest = _material(_prepare(
        left, later, as_of_commit_seq=20, cutoff=BASE + timedelta(seconds=6),
    ))
    assert latest["samples"][0]["source_position"]["receive_ordinal"] == 2
    closure = SimpleNamespace(
        series_id=10, version_id="v1", interval_id="valid-1",
        known_at=BASE + timedelta(seconds=2), status=BookValidityStatus.CLOSED_INVALIDATED,
        closing_effective_at=BASE + timedelta(milliseconds=350), closing_quality_hash="f"*64,
    )
    invalid = _material(_prepare(left, _span(first=2, last=2, closures=(closure,))))
    assert not invalid["samples"]
    assert invalid["quality"]["excluded_seconds"][0]["status"] == "validity_boundary"
    assert invalid["quality"]["closures"][0]["quality_hash"] == "f"*64


def test_outside_ladder_is_unknown_and_missing_book_is_not_carried():
    values = _material(_prepare(_span(_state(1, "0.2")), bands_bps=(50,)))
    assert values["samples"][0]["depth"] == [
        {"status": "insufficient_ladder", "band_bps": 50, "values": None}
    ]
    assert len(values["samples"]) == 1
    assert len(_material(_prepare(_span()))["quality"]["excluded_seconds"]) == 3
    assert _material(_prepare(_span(_state(1, "0.2")), bands_bps=()))["samples"][0]["depth"] == []


@pytest.mark.parametrize("bands", [(0,), (10_000,), (True,), (2.5,), (5,5), (25,5), tuple(range(1,10))])
def test_refuse_bad_requests_without_falling_back_to_recorded_series(bands):
    with pytest.raises(ValueError, match="bands"):
        _prepare(_span(), bands_bps=bands)


def test_rejects_unbound_changed_or_reordered_input_and_partial_cut():
    state = _state(1, "0.1")
    with pytest.raises(ValueError, match="prefix"):
        _prepare(_span(state, commit=16))
    with pytest.raises(ValueError, match="span"):
        _prepare(_span(state), _span(first=3, last=3))
    with pytest.raises(ValueError, match="unbound"):
        _prepare(_span(state, state))
    with pytest.raises(ValueError, match="unbound"):
        _prepare(_span(replace(state, series_id=5)))
    with pytest.raises(ValueError, match="unbound"):
        _prepare(_span(replace(state, known_at=BASE+timedelta(seconds=8))))
    with pytest.raises(ValueError, match="valuation"):
        _prepare(_span(state), contract=replace(_contract(), contract_size=Decimal("1")))
    with pytest.raises(ValueError, match="completed seconds"):
        _prepare(_span(state), end=BASE+timedelta(seconds=5))
    with pytest.raises(ValueError, match="unsupported"):
        _prepare(_span(state), calculation="recorded.market.depth")
    with pytest.raises(ValueError, match="limit"):
        _prepare(_span(state, last=250_001))


def test_replay_rejects_value_clock_and_source_tampering():
    result = _prepare(_span(_state(1, "0.2")))
    for key in ("samples", "certified_sources", "quality"):
        changed = json.loads(json.dumps(result))
        changed["binding"]["calculation"][key] = []
        with pytest.raises(ValueError, match="content mismatch"):
            _material(changed)
    result["binding"]["computed_at"] = "2000-01-01T00:00:00Z"
    with pytest.raises(ValueError, match="binding mismatch"):
        _material(result)


def test_response_binds_flow_trade_revision_and_book_horizon():
    from market_data.book_calculation import BookResponseRequest
    from market_data.canonical import CanonicalFactRecord
    from market_data.canonical_adapters import (
        canonicalize_market_trade, canonicalize_trade_flow_feature,
    )
    from market_data.market_state import derive_trade_flow_feature
    from market_data.structure import MarketSide
    from tests.test_market_data.test_market_state_phase3 import SOURCE, _aggregate, _trade

    trade = _trade("buy", offset="0.2", side=MarketSide.BUY, price="100.02",
                   receive_ordinal=10, provider_size="10")
    flow = derive_trade_flow_feature(
        series_id=30, source_trade_flow_series_id=31, aggregate=_aggregate((trade,)),
        trades=(trade,), computed_at=BASE + timedelta(seconds=1),
    )

    def record(series_id, commit, fact):
        return CanonicalFactRecord(
            series_id=series_id, source_id=4, revision=1, market_commit_seq=commit, fact=fact,
        )

    records = {
        29: record(29, 10, canonicalize_market_trade(trade, source=SOURCE)),
        30: record(30, 11, canonicalize_trade_flow_feature(flow)),
    }

    class Store:
        def read_facts(self, *, series_id, start, end, known_at_lte, as_of_commit_seq):
            assert start == BASE and end == BASE + timedelta(seconds=1)
            assert known_at_lte == BASE + timedelta(seconds=4)
            return [records[series_id]]

    args = dict(
        store=Store(), response=BookResponseRequest(
            trade_series_id=29, trade_commit=10, flow_feature_series_id=30,
            flow_feature_commit=11, response_series_id=60,
        ), end=BASE + timedelta(seconds=1),
    )
    states = tuple(
        _state(index, offset, asks=(("100.02", qty), ("100.06", qty), ("100.2", "1")))
        for index, (offset, qty) in enumerate([("0.1", "100"), ("0.6", "40"), ("1.3", "70")], 1)
    )
    span = _span(*states, last=3)
    span.trade_series_id = 29
    result = _material(_prepare(span, **args))["market_response"]
    assert [d["market_commit_seq"] for d in result["dependencies"]] == [10, 11]
    response, = result["responses"]
    assert response["inputs"]["first_trade_id"] == "buy"
    assert response["inputs"]["post_state_hash"] == states[-1].state_hash
    assert response["input_known_at"] > response["effective_at"]
    span.states = states[:2]
    assert not _material(_prepare(span, **args))["market_response"]["responses"]
    with pytest.raises(ValueError, match="outside requested"):
        _prepare(span, **(args | {"response": replace(args["response"], trade_commit=9)}))
    wrong = replace(flow, input_fingerprint="1"*64)
    records[30] = record(30, 11, canonicalize_trade_flow_feature(wrong))
    with pytest.raises(ValueError, match="exact directed trades"):
        _prepare(span, **args)


def test_verified_window_skips_long_prefix_but_keeps_late_events_and_checks_source_chain():
    from portal.backend.service.market.book_projection import _window_manifests, prefix_hash

    rows = []
    prior = chain = None
    for ordinal in range(1000):
        digest = f"{ordinal:064x}"
        chain = prefix_hash(chain, digest)
        # The last update is late, after a segment with no qualifying events.
        effective = BASE + timedelta(seconds=997 if ordinal == 999 else ordinal)
        rows.append((ordinal, digest, {
            "digest": digest, "prefix_hash": chain, "predecessor_digest": prior,
            "known_at": (BASE + timedelta(seconds=ordinal + 1)).isoformat(),
            "max_commit_seq": ordinal + 1, "effective_bounds": [effective.isoformat()] * 2,
        }))
        prior = digest
    args = dict(start=BASE + timedelta(seconds=997), end=BASE + timedelta(seconds=998),
                cutoff=BASE + timedelta(seconds=1000), commit=1000, marker=None)
    assert [id_ for id_, _ in _window_manifests(rows, **args)] == [997, 998, 999]
    assert [id_ for id_, _ in _window_manifests(rows, **(args | {"commit": 999}))] == [997]
    assert _window_manifests([*rows, (1000, "tail", None)], **args) is None
    with pytest.raises(RuntimeError, match="certificate_chain_changed"):
        _window_manifests(rows[:3] + rows[4:], **args)
    with pytest.raises(ValueError, match="limit"):
        _window_manifests(rows, **(args | {"start": BASE}))
