"""Select one bounded, evidence-bound research window from certified L2 history."""
from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

from core.execution_control import execution_checkpoint
from .market_state import MarketStateValuationContract, calculated_book_values, select_book_states
from .order_book import BookValidityStatus
from .range_evidence import iso, utc

if TYPE_CHECKING:
    from .book_certification import CertifiedBookSpan

BOOK_CALCULATION = "research.book_quote_depth.v1"
_SECOND = timedelta(seconds=1)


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
    for span in spans:
        execution_checkpoint()
        if span.max_commit_seq > as_of_commit_seq or span.known_at > cutoff:
            break
        if (span.series_id != series_id or span.session_id != session_id
                or span.valuation_hash != binding["valuation_hash"]
                or not 1 <= span.first_receive_ordinal <= span.last_receive_ordinal
                or not span.first_received_at <= span.last_received_at <= span.known_at):
            raise ValueError("book_calculation_invalid: session, receipt or valuation mismatch")
        if previous is not None and (
            span.contract_hash != previous.contract_hash
            or span.connection_epoch < previous.connection_epoch
            or (span.connection_epoch == previous.connection_epoch
                and span.first_receive_ordinal != previous.last_receive_ordinal + 1)
            or span.max_commit_seq < previous.max_commit_seq or span.known_at < previous.known_at
        ):
            raise ValueError("book_calculation_invalid: missing, changed or reordered source span")
        read_count += span.last_receive_ordinal - span.first_receive_ordinal + 1
        if len(sources) >= 256 or read_count > 250_000:
            raise ValueError("book_calculation_limit: certified prefix exceeds read budget")
        sources.append({
            "connection_epoch": span.connection_epoch, "first": span.first_receive_ordinal,
            "last": span.last_receive_ordinal, "max_commit_seq": span.max_commit_seq,
            "known_at": iso(span.known_at), "source_hash": _checked_identity(span.source_hash),
            "contract_hash": _checked_identity(span.contract_hash),
        })
        for closure in span.closures:
            if (closure.series_id != series_id or closure.known_at > span.known_at
                    or closure.closing_effective_at is None
                    or closure.status is BookValidityStatus.OPEN_VALID):
                raise ValueError("book_calculation_invalid: closure mismatch")
            close = utc(closure.closing_effective_at)
            closures.append({
                "version_id": closure.version_id, "interval_id": closure.interval_id,
                "status": closure.status.value, "effective_at": iso(close),
                "known_at": iso(closure.known_at), "quality_hash": closure.closing_quality_hash,
            })
            if close.microsecond or closure.status is BookValidityStatus.CLOSED_INVALIDATED:
                interrupted.add(close.replace(microsecond=0))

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

    if not sources:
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
    return {
        "schema_version": BOOK_CALCULATION,
        "scope": binding,
        "certified_sources": sources,
        "samples": samples,
        "quality": {"closures": closures, "excluded_seconds": gaps},
    }
