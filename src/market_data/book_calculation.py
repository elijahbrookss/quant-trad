"""Select one bounded, evidence-bound research window from certified L2 history."""
from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from core.execution_control import execution_checkpoint
from .canonical_adapters import (
    canonicalize_response_feature, decode_market_trade_record, decode_trade_flow_feature_record,
)
from .market_state import (
    MarketStateValuationContract, RESPONSE_MAX_STALENESS, calculated_book_values,
    derive_response_features, select_book_states, trade_flow_input_fingerprint,
)
from .order_book import BookValidityStatus
from .range_evidence import iso, utc

if TYPE_CHECKING:
    from .book_certification import CertifiedBookSpan

BOOK_CALCULATION = "research.book_quote_depth.v1"
_SECOND = timedelta(seconds=1)
RESPONSE_MAX_LEVELS = 250_000
RESPONSE_MAX_ROWS = 50_000
RESPONSE_MAX_WINDOW = timedelta(minutes=1)


@dataclass(frozen=True)
class BookResponseRequest:
    trade_series_id: int
    trade_commit: int
    flow_feature_series_id: int
    flow_feature_commit: int
    response_series_id: int

    def __post_init__(self):
        if any(type(i) is not int or i <= 0 for i in vars(self).values()):
            raise ValueError("book_response_invalid: exact series and ceilings required")


def book_input_range(start, end, response):
    """Cover the pre-trade state and the complete response horizon."""
    if response:
        return utc(start) - RESPONSE_MAX_STALENESS, utc(end) + _SECOND + RESPONSE_MAX_STALENESS
    return utc(start), utc(end)


def check_response_inputs(states, trades, flows, *, contract, require_complete,
                          max_response_rows: int | None = None):
    """Live decisions may lack a published bucket. Every selected bucket must still reconcile."""
    if require_complete and (not trades or not flows or not states):
        raise ValueError("book_response_unavailable: book, trades and one-second flow are required")
    by_time = defaultdict(list)
    for trade in trades:
        if (trade.provider_product_id != states[0].source_position.provider_product_id
                or trade.product_definition_version_id != contract.product_definition_version_id
                or trade.provider_size_unit != contract.provider_size_unit):
            raise ValueError("book_response_invalid: trade product mismatch")
        by_time[trade.provider_event_time.replace(microsecond=0)].append(trade)
    for flow in flows:
        bucket = by_time.pop(flow.bucket_start, ())
        if (flow.interval_seconds != 1 or len(bucket) != flow.trade_count
                or trade_flow_input_fingerprint(flow.aggregate_material_hash, bucket) != flow.input_fingerprint):
            raise ValueError("book_response_invalid: flow and exact directed trades disagree")
        if max_response_rows is not None:
            # One response at most per quoted aggressor direction per bucket.
            max_response_rows -= len({t.aggressor_side for t in bucket
                                      if t.aggressor_side is not None and t.quote_notional is not None})
    if require_complete and by_time:
        raise ValueError("book_response_unavailable: missing flow for recorded trades")
    if max_response_rows is not None and max_response_rows < 0:
        raise ValueError("book_response_limit: too many fresh quote and response rows")


def _market_response(request, store, states, *, start, end, cutoff, contract):
    """Reconcile exact directed trades with the stored flow feature before reuse."""
    inputs = []

    def read(series_id, ceiling, decode):
        rows = store.read_facts(series_id=series_id, start=start, end=end,
                                known_at_lte=cutoff, as_of_commit_seq=ceiling)
        if len(rows) > RESPONSE_MAX_ROWS:
            raise ValueError("book_response_limit: reduce selected range")
        for row in rows:
            if (row.series_id != series_id or row.market_commit_seq > ceiling
                    or row.fact.known_at > cutoff or not start <= row.fact.observation_time < end):
                raise ValueError("book_response_invalid: dependency outside requested position")
            inputs.append({
                "fact_version_id": row.fact_version_id, "series_id": row.series_id,
                "revision": row.revision, "row_hash": row.row_hash,
                "market_commit_seq": row.market_commit_seq, "known_at": row.fact.known_at,
            })
            yield decode(row).fact

    trades = tuple(read(request.trade_series_id, request.trade_commit, decode_market_trade_record))
    flows = tuple(read(request.flow_feature_series_id, request.flow_feature_commit,
                       decode_trade_flow_feature_record))
    check_response_inputs(states, trades, flows, contract=contract, require_complete=True)
    response = derive_response_features(
        states, trades, flows, contract=contract, series_id=request.response_series_id, computed_at=cutoff,
    )
    results = []
    for row in response:
        if row.effective_at > cutoff or row.known_at > cutoff:
            raise ValueError("book_response_invalid: horizon beyond cutoff")
        projected = canonicalize_response_feature(row)
        results.append({
            "input_known_at": row.known_at, "effective_at": row.effective_at,
            "values": projected.payload, "inputs": projected.provenance["_qt_response_evidence"],
        })
    return {
        "schema_version": "research.book_response.v1",
        "scope": asdict(request), "dependencies": inputs, "responses": results,
    }


def _source_key(state):
    p = state.source_position
    return (state.effective_at, p.connection_epoch, p.receive_ordinal, p.event_ordinal)


def _checked_identity(value: str) -> str:
    if not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise ValueError("book_calculation_invalid: source fingerprint")
    return value


def calculate_book_window(
    spans: Iterable[CertifiedBookSpan],
    *,
    definition_id: str,
    session_id: str,
    series_id: int,
    start: datetime,
    end: datetime,
    cutoff: datetime,
    as_of_commit_seq: int,
    contract: MarketStateValuationContract,
    bands_bps: tuple[int, ...],
    response: BookResponseRequest | None = None,
    store=None,
) -> dict[str, Any]:
    """A materialization request is separate from recorded feature reads.

    Consume certified spans in their original order. The producer guarantees
    atomic span admission and nondecreasing commit and completion watermarks.
    A caller cannot see half a span. Never infer quiet time from event density.
    """
    start, end, cutoff = utc(start), utc(end), utc(cutoff)
    if (not definition_id or not session_id or type(series_id) is not int or series_id <= 0
            or type(as_of_commit_seq) is not int or as_of_commit_seq < 0
            or start.microsecond or end.microsecond or not start < end <= cutoff
            or end - start > timedelta(hours=1)):
        raise ValueError("book_calculation_invalid: require one bounded session and completed seconds")
    if (not isinstance(bands_bps, tuple) or len(bands_bps) > 8
            or any(type(b) is not int or not 0 < b < 10_000 for b in bands_bps)
            or tuple(sorted(set(bands_bps))) != bands_bps):
        raise ValueError("book_calculation_invalid: up to eight strictly increasing integer bands")

    if response and (store is None or end - start > RESPONSE_MAX_WINDOW):
        raise ValueError("book_response_limit: require a pinned store and at most one minute")
    response_states = []
    level_count = 0
    binding = {
        "definition_id": definition_id, "series_id": series_id, "session_id": session_id,
        "start": iso(start), "end": iso(end), "known_at_lte": iso(cutoff),
        "as_of_commit_seq": as_of_commit_seq, "bands_bps": bands_bps,
        "valuation_hash": contract.material_hash,
        "product_definition_version_id": contract.product_definition_version_id,
        "provider_size_unit": contract.provider_size_unit.value,
        "base_currency": contract.base_currency, "quote_currency": contract.quote_currency,
        "base_multiplier": contract.base_multiplier, "linear_quote_notional": contract.linear_quote_notional,
    }
    # Keep projected scalar values per second. Retaining a full depth ladder
    # per second or collecting all source events would scale with session size.
    selected = {}
    interrupted = set()
    sources = []
    closures = []
    previous = None
    read_count = 0
    input_start, input_end = book_input_range(start, end, response)
    for index, span in enumerate(spans):
        execution_checkpoint()
        if span.max_commit_seq > as_of_commit_seq or span.known_at > cutoff:
            break
        if (not span.verifier_version or span.series_id != series_id or span.session_id != session_id
                or span.valuation_hash != binding["valuation_hash"]
                or not 1 <= span.first_receive_ordinal <= span.last_receive_ordinal
                or not span.first_received_at <= span.last_received_at <= span.known_at):
            raise ValueError("book_calculation_invalid: session, receipt or valuation mismatch")
        if previous is not None and (
            span.contract_hash != previous.contract_hash or span.verifier_version != previous.verifier_version
            or span.connection_epoch < previous.connection_epoch
            or (span.connection_epoch == previous.connection_epoch
                and span.first_receive_ordinal != previous.last_receive_ordinal + 1)
            or span.max_commit_seq < previous.max_commit_seq or span.known_at < previous.known_at
        ):
            raise ValueError("book_calculation_invalid: missing, changed or reordered source span")
        read_count += span.last_receive_ordinal - span.first_receive_ordinal + 1
        if index >= 256 or read_count > 250_000:
            raise ValueError("book_calculation_limit: certified prefix exceeds read budget")
        if response and span.trade_series_id != response.trade_series_id:
            raise ValueError("book_response_invalid: wrong historical trade binding")
        source = {
            "connection_epoch": span.connection_epoch, "first": span.first_receive_ordinal,
            "last": span.last_receive_ordinal, "max_commit_seq": span.max_commit_seq,
            "known_at": iso(span.known_at), "source_hash": _checked_identity(span.source_hash),
            "contract_hash": _checked_identity(span.contract_hash),
            "prefix_hash": _checked_identity(span.prefix_hash), "verifier_version": span.verifier_version,
        }
        bounds = [state.effective_at for state in span.states]
        close_watermark = span.known_at
        visible_closures = span.closures
        interruption = getattr(span, "interrupted_at", None)
        if interruption is not None and interruption <= cutoff and input_start <= span.last_received_at < input_end:
            if interruption < span.known_at:
                raise ValueError("book_calculation_invalid: interruption predates source")
            source["interruption_hash"] = _checked_identity(span.interruption_hash)
            source["interrupted_at"] = iso(interruption)
            bounds.append(span.last_received_at)
            close_watermark = interruption
            if span.interruption is not None:
                visible_closures += (span.interruption,)
        for closure in visible_closures:
            if (closure.series_id != series_id or closure.known_at > close_watermark
                    or closure.closing_effective_at is None
                    or closure.status is BookValidityStatus.OPEN_VALID):
                raise ValueError("book_calculation_invalid: closure mismatch")
            close = utc(closure.closing_effective_at)
            bounds.append(close)
            if not input_start <= close < input_end:
                continue
            closures.append({
                "version_id": closure.version_id, "interval_id": closure.interval_id,
                "status": closure.status.value, "effective_at": iso(close),
                "known_at": iso(closure.known_at), "quality_hash": closure.closing_quality_hash,
            })
            if close.microsecond or closure.status is BookValidityStatus.CLOSED_INVALIDATED:
                interrupted.add(close.replace(microsecond=0))

        # The source binding is identical for an uncached full replay and
        # a restart at the preceding certified checkpoint.
        if bounds and min(bounds) < input_end and max(bounds) >= input_start:
            sources.append(source)
        last_position = None
        for state in span.states:
            pos = state.source_position
            position = (pos.receive_ordinal, pos.event_ordinal)
            if (state.series_id != series_id or pos.definition_id != definition_id
                    or pos.session_id != session_id or pos.connection_epoch != span.connection_epoch
                    or not span.first_receive_ordinal <= pos.receive_ordinal <= span.last_receive_ordinal
                    or (last_position is not None and position <= last_position)
                    or state.known_at > span.known_at):
                raise ValueError("book_calculation_invalid: unbound state or clock")
            last_position = position
            if response and input_start <= state.effective_at < input_end:
                level_count += len(state.bids) + len(state.asks)
                if level_count > RESPONSE_MAX_LEVELS:
                    raise ValueError("book_response_limit: reduce selected range")
                response_states.append(state)

        candidates = select_book_states(
            (state for state in span.states if start <= state.effective_at < end),
            contract=contract, computed_at=cutoff,
        )
        for second, state in candidates.items():
            prior = selected.get(second)
            if prior is None or _source_key(state) > prior[0]:
                selected[second] = (_source_key(state), calculated_book_values(
                    second, state, contract=contract, bands_bps=bands_bps,
                ))
        previous = span

    if previous is None:
        raise ValueError("book_calculation_unavailable: no certified prefix at requested cutoff")

    samples = []
    gaps = []
    for i in range((end - start) // _SECOND):
        second = start + i * _SECOND
        if second in interrupted:
            gaps.append({"second": iso(second), "status": "validity_boundary"})
        elif second not in selected:
            gaps.append({"second": iso(second), "status": "no_qualifying_update"})
        else:
            samples.append(selected[second][1])
    result = {
        "schema_version": BOOK_CALCULATION,
        "scope": binding,
        "certified_sources": sources or [source],
        "samples": samples,
        "quality": {"closures": closures, "excluded_seconds": gaps},
    }
    if response:
        result["market_response"] = _market_response(
            response, store, response_states, start=start, end=end, cutoff=cutoff, contract=contract,
        )
    return result
