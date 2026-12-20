"""Apply the same ordered transport and book decisions on receipt and verification."""
from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Mapping, Optional, Sequence

from data_providers.streams.coinbase import CoinbaseMessageParser
from data_providers.streams.contracts import CanonicalMarketEvent
from market_data.order_book import (
    BookLifecycle, BookQualityEvidence, BookSourcePosition, BookValidityIntervalVersion,
    BookStateView, BookCheckpointFact, L2ProductContract, L2SnapshotFact,
    L2MutationBatchFact, Level2BookReconstructor, translate_coinbase_l2_event,
)
from market_data.structure import RawStreamRecord

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class _EmptyLevel2SnapshotBoundary:
    """One provider-observed empty book boundary without fabricated levels."""

    position: BookSourcePosition
    effective_at: datetime
    known_at: datetime
    evidence: Mapping[str, Any]


def _empty_level2_snapshot_boundary(
    *,
    event: CanonicalMarketEvent,
    record: RawStreamRecord,
    contract: L2ProductContract,
) -> Optional[_EmptyLevel2SnapshotBoundary]:
    """Classify Coinbase's schema-valid empty snapshot as unavailable book state.

    An empty snapshot is provider evidence, but it is not a complete two-sided
    book and therefore cannot become an L2 event Fact. The raw frame remains
    authoritative while the projection records an exact invalidating boundary.
    Empty updates retain the normal fail-loud path because they do not establish
    a replacement snapshot or a valid state transition.
    """

    if event.event_kind != "market_l2_snapshot":
        return None
    payload = dict(event.payload or {})
    updates = payload.get("updates")
    if (
        not isinstance(updates, Sequence)
        or isinstance(updates, (str, bytes))
        or len(updates) != 0
    ):
        return None
    if str(event.provider).upper() != "COINBASE":
        raise ValueError(
            "market_l2_empty_snapshot_invalid: provider must be Coinbase"
        )
    if str(event.product_id or "") != contract.provider_product_id:
        raise ValueError(
            "market_l2_empty_snapshot_invalid: product contract mismatch"
        )
    event_ordinal = int(payload.get("event_ordinal") or 0)
    known_at = record.received_at
    provider_clock = str(event.provider_message_time or "").strip()
    if provider_clock:
        normalized = (
            f"{provider_clock[:-1]}+00:00"
            if provider_clock.endswith("Z")
            else provider_clock
        )
        try:
            effective_at = datetime.fromisoformat(normalized)
        except ValueError as exc:
            raise ValueError(
                "market_l2_empty_snapshot_invalid: provider_message_time "
                "must be ISO-8601"
            ) from exc
        if effective_at.tzinfo is None:
            effective_at = effective_at.replace(tzinfo=UTC)
        effective_at = effective_at.astimezone(UTC)
    else:
        effective_at = known_at
    position = BookSourcePosition(
        definition_id=record.definition_id,
        session_id=record.session_id,
        connection_epoch=record.connection_epoch,
        provider_product_id=contract.provider_product_id,
        provider_sequence_num=event.provider_sequence_num,
        receive_ordinal=record.receive_ordinal,
        event_ordinal=event_ordinal,
    )
    return _EmptyLevel2SnapshotBoundary(
        position=position,
        effective_at=effective_at,
        known_at=known_at,
        evidence={
            "provider": "COINBASE",
            "provider_product_id": contract.provider_product_id,
            "provider_sequence_num": event.provider_sequence_num,
            "provider_message_time": (
                effective_at.isoformat() if provider_clock else None
            ),
            "received_at": known_at.isoformat(),
            "event_kind": event.event_kind,
            "event_ordinal": event_ordinal,
            "update_count": 0,
            "projection_state": "book_unavailable_awaiting_fresh_snapshot",
            "cause": "provider_empty_l2_snapshot",
        },
    )



@dataclass
class BookProjection:
    snapshots: list[L2SnapshotFact]
    batches: list[L2MutationBatchFact]
    validity: list[BookValidityIntervalVersion]
    checkpoints: list[BookCheckpointFact]
    states: list[BookStateView]
    book_quality: list[BookQualityEvidence]
    direct_quality: list[Mapping[str, Any]]
    interval_by_position: dict[tuple[int, int], str]
    final_position: BookSourcePosition
    evidence: dict[str, Any]


def _raw_digest(records):
    digest = hashlib.sha256()
    for record in records:
        digest.update(json.dumps([
            record.raw_record_id, record.definition_id, record.session_id,
            record.connection_epoch, record.receive_ordinal, record.received_at.isoformat(),
            record.provider, record.venue, record.provider_product_id,
            record.requested_channel, record.observed_channel, record.raw_frame_sha256,
        ], separators=(",", ":")).encode())
    return digest.hexdigest()


def reduce_frames(
    reducer: Level2BookReconstructor, records: Sequence[RawStreamRecord], *,
    before=(), after=(), last_sequence_num=None, terminal=False,
    stored=None, previous_clock=None, include_states=True, check_delta=None,
) -> BookProjection:
    first = records[0]
    contract = reducer.contract
    connection_epoch = first.connection_epoch
    last_position = None
    closed_at = None
    decisions = []
    if stored is not None:
        if _raw_digest(records) != stored["raw_hash"]:
            raise RuntimeError("market_book_segment_raw_mismatch")
        controls = [dict(item, detected_at=datetime.fromisoformat(item["detected_at"]))
                    for item in stored["controls"]]
        before = [item for item in controls if item["phase"] == "before"]
        after = [item for item in controls if item["phase"] == "after"]
        terminal = stored["terminal"]
        last_sequence_num = stored["last_sequence_num"]
    controls = [dict(item, detected_at=item["detected_at"].isoformat(), phase=phase)
                for phase, items in (("before", before), ("after", after)) for item in items]
    if any(row["connection_epoch"] != connection_epoch
           or not first.receive_ordinal <= row["receive_ordinal"] <= records[-1].receive_ordinal
           for row in controls):
        raise RuntimeError("market_book_control_outside_segment")
    parser = CoinbaseMessageParser(
        symbol_by_product_id={
            contract.provider_product_id: contract.provider_product_id
        }
    )
    quality_by_ordinal: dict[int, list[Mapping[str, Any]]] = {}
    for quality in before:
        quality_by_ordinal.setdefault(int(quality["receive_ordinal"]), []).append(
            quality
        )

    snapshots = []
    batches = []
    validity_versions = []
    book_checkpoints = []
    book_quality: list[BookQualityEvidence] = []
    direct_quality: list[Mapping[str, Any]] = []
    valid_states = []
    interval_by_position: dict[tuple[int, int], str] = {}
    max_event_ordinal_by_receive: dict[int, int] = {}

    def collect(result) -> None:
        if result.snapshot is not None:
            snapshots.append(result.snapshot)
            interval_by_position[
                (
                    result.snapshot.event.position.receive_ordinal,
                    result.snapshot.event.position.event_ordinal,
                )
            ] = result.snapshot.validity_interval_id
        if result.batch is not None:
            batches.append(result.batch)
            interval_by_position[
                (
                    result.batch.event.position.receive_ordinal,
                    result.batch.event.position.event_ordinal,
                )
            ] = result.batch.validity_interval_id
        validity_versions.extend(result.validity_versions)
        book_checkpoints.extend(result.checkpoints)
        book_quality.extend(result.quality)
        if include_states and result.state is not None:
            valid_states.append(result.state)

    def boundary(method, **kwargs):
        result = getattr(reducer, method)(**kwargs)
        if check_delta:
            check_delta(method, result, **kwargs)
        return result

    for record in records:
        raw_events = parser.parse_raw(
            record.raw_frame,
            received_at=record.received_at.isoformat(),
            raw_ref={
                "raw_record_id": record.raw_record_id,
                "spool_segment_id": record.spool_segment_id,
                "connection_epoch": record.connection_epoch,
                "receive_ordinal": record.receive_ordinal,
            },
        )
        sequence_num = next(
            (
                event.provider_sequence_num
                for event in raw_events
                if event.provider_sequence_num is not None
            ),
            None,
        )
        for quality in quality_by_ordinal.get(record.receive_ordinal, []):
            if not bool(quality.get("invalidating")):
                direct_quality.append(quality)
                continue
            position = BookSourcePosition(
                definition_id=first.definition_id,
                session_id=first.session_id,
                connection_epoch=record.connection_epoch,
                provider_product_id=contract.provider_product_id,
                provider_sequence_num=(
                    int(quality["sequence_after"])
                    if quality.get("sequence_after") is not None
                    else sequence_num
                ),
                receive_ordinal=record.receive_ordinal,
                event_ordinal=0,
            )
            collect(
                boundary("invalidate_transport",
                    position=position,
                    effective_at=quality["detected_at"],
                    known_at=quality["detected_at"],
                    raw_record_id=record.raw_record_id,
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    evidence=dict(quality.get("evidence") or {}),
                )
            )
            last_position = position

        for event in raw_events:
            if event.event_kind not in {
                "market_l2_snapshot",
                "market_l2_update",
            }:
                continue
            empty_snapshot = _empty_level2_snapshot_boundary(
                event=event,
                record=record,
                contract=contract,
            )
            if empty_snapshot is not None:
                max_event_ordinal_by_receive[record.receive_ordinal] = max(
                    empty_snapshot.position.event_ordinal,
                    max_event_ordinal_by_receive.get(
                        record.receive_ordinal, -1
                    ),
                )
                collect(
                    boundary("invalidate_transport",
                        position=empty_snapshot.position,
                        effective_at=empty_snapshot.effective_at,
                        known_at=empty_snapshot.known_at,
                        raw_record_id=record.raw_record_id,
                        classification="book_invalid",
                        reason=(
                            "provider Level 2 snapshot contained no book "
                            "levels; book remains unavailable until a fresh "
                            "complete snapshot"
                        ),
                        evidence=empty_snapshot.evidence,
                    )
                )
                last_position = empty_snapshot.position
                logger.warning(
                    "continuous_l2_empty_snapshot_invalidated | "
                    "definition_id=%s session_id=%s connection_epoch=%s "
                    "receive_ordinal=%s event_ordinal=%s sequence_num=%s",
                    first.definition_id,
                    first.session_id,
                    record.connection_epoch,
                    record.receive_ordinal,
                    empty_snapshot.position.event_ordinal,
                    empty_snapshot.position.provider_sequence_num,
                )
                continue
            accepted_at = datetime.now(UTC)
            if stored is not None:
                if len(decisions) >= len(stored["decisions"]):
                    raise RuntimeError("market_book_decision_missing")
                accepted_at = datetime.fromisoformat(stored["decisions"][len(decisions)]["accepted_at"])
            elif previous_clock is not None:
                probe = translate_coinbase_l2_event(
                    event, raw_record=record, contract=contract, accepted_at=record.received_at)
                accepted_at = previous_clock(probe.position) or accepted_at
            fact = translate_coinbase_l2_event(
                event,
                raw_record=record,
                contract=contract,
                accepted_at=accepted_at,
            )
            max_event_ordinal_by_receive[record.receive_ordinal] = max(
                fact.position.event_ordinal,
                max_event_ordinal_by_receive.get(record.receive_ordinal, -1),
            )
            prior_lifecycle = reducer.lifecycle
            result = reducer.process(fact)
            decisions.append({
                "receive_ordinal": record.receive_ordinal, "event_ordinal": fact.position.event_ordinal,
                "accepted_at": accepted_at.isoformat(), "accepted": result.accepted,
                "quality_hashes": [item.evidence_hash for item in result.quality],
            })
            if check_delta:
                check_delta("process", result, fact)
            collect(result)
            last_position = fact.position
            if (
                result.snapshot is not None
                and prior_lifecycle is BookLifecycle.INVALID
            ):
                book_quality.append(
                    BookQualityEvidence(
                        classification="resync_snapshot_accepted",
                        reason="fresh complete snapshot restored book validity",
                        position=fact.position,
                        known_at=fact.known_at,
                        raw_record_id=fact.raw_record_id,
                        invalidating=False,
                        evidence={
                            "state_hash": result.snapshot.state_hash,
                            "validity_interval_id": (
                                result.snapshot.validity_interval_id
                            ),
                        },
                    )
                )

    last_record = records[-1]
    terminal_position = BookSourcePosition(
        definition_id=first.definition_id,
        session_id=first.session_id,
        connection_epoch=connection_epoch,
        provider_product_id=contract.provider_product_id,
        provider_sequence_num=last_sequence_num,
        receive_ordinal=last_record.receive_ordinal,
        event_ordinal=(
            max_event_ordinal_by_receive.get(last_record.receive_ordinal, -1) + 1
        ),
    )
    for quality in after:
        if not bool(quality.get("invalidating")):
            direct_quality.append(quality)
            continue
        collect(
            boundary("invalidate_transport",
                position=terminal_position,
                effective_at=quality["detected_at"],
                known_at=quality["detected_at"],
                raw_record_id=str(
                    quality.get("raw_record_id") or last_record.raw_record_id
                ),
                classification=str(quality["classification"]),
                reason=str(quality["reason"]),
                evidence=dict(quality.get("evidence") or {}),
            )
        )
        last_position = terminal_position

    if terminal and reducer.lifecycle is BookLifecycle.VALID:
        closed_at = datetime.fromisoformat(stored["closed_at"]) if stored is not None else datetime.now(UTC)
        collect(
            boundary("close_valid_at",
                position=terminal_position,
                effective_at=last_record.received_at,
                known_at=closed_at,
                reason=(
                    "continuous collector stopped at a proven transport boundary"
                ),
            )
        )
        last_position = terminal_position

    final_position = last_position or terminal_position

    evidence = {
        "terminal": terminal,
        "controls": controls,
        "last_sequence_num": last_sequence_num,
        "decisions": decisions,
        "raw_hash": _raw_digest(records),
        "checkpoint_ids": [row.checkpoint_id for row in book_checkpoints],
        "validity_ids": [row.version_id for row in validity_versions],
        "quality_hashes": [row.evidence_hash for row in book_quality],
        "closed_at": closed_at.isoformat() if closed_at else None,
        "state_hash": reducer.current_state_hash,
        "lifecycle": reducer.lifecycle.value,
    }
    if stored is not None and any(stored[key] != value for key, value in evidence.items()):
        raise RuntimeError("market_book_source_reconciliation_failed")
    return BookProjection(
        snapshots, batches, validity_versions, book_checkpoints, valid_states,
        book_quality, direct_quality, interval_by_position, final_position, evidence,
    )


def reconcile_accepted_rows(segment, project):
    """Match every accepted event, independent of its physical location."""
    from market_data.canonical_adapters import canonicalize_l2_mutation_batch, canonicalize_l2_snapshot

    segment.validate()
    provenance = {"stream_definition_id": segment.definition_id, "stream_session_id": segment.session_id}
    rows = sorted(
        (*project.snapshots, *project.batches),
        key=lambda row: (row.event.position.receive_ordinal, row.event.position.event_ordinal),
    )
    if len(rows) != len(segment.records):
        raise RuntimeError("market_book_segment_count_mismatch")
    for actual, expected in zip(rows, segment.records, strict=True):
        build = canonicalize_l2_snapshot if isinstance(actual, L2SnapshotFact) else canonicalize_l2_mutation_batch
        fact = build(actual, source=expected.fact.source, provenance=provenance)
        if fact.to_dict() != expected.fact.to_dict() or fact.row_hash != expected.row_hash:
            raise RuntimeError(f"market_book_segment_row_mismatch: id={expected.fact_version_id}")


def _read_frames(manifests, store):
    """A compacted object can contain several original segments. Verify before yielding."""
    from market_data.archive import iter_raw_archive_parquet, RawArchiveReadLimits
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits

    for row in manifests:
        batch = ArchiveVerificationBatch(store, limits=ArchiveVerificationLimits())
        batch.verify(row["object_key"], row["object_sha256"], expected_bytes=row["byte_count"])
        path = store.local_path(row["object_key"])
        count = 0
        for record in iter_raw_archive_parquet(path, limits=RawArchiveReadLimits()):
            if (row["connection_epoch"] != record.connection_epoch
                    or row["first_receive_ordinal"] + count != record.receive_ordinal):
                raise RuntimeError("market_book_replay_invalid: raw ordinal mismatch")
            count += 1
            yield record, batch
        if count != row["record_count"]:
            raise RuntimeError("market_book_replay_invalid: raw membership mismatch")
        batch.assert_unchanged()


def _certify_checkpoint(reducer, checkpoint, expected, store):
    from market_data.book_archive import read_book_checkpoint_parquet
    from market_data.order_book import checkpoint_canonical_rows

    if (expected is None or expected["state_hash"] != checkpoint.state_hash
            or expected["content_fingerprint"] != checkpoint.content_fingerprint
            or expected["known_at"] != checkpoint.known_at):
        raise RuntimeError("market_book_replay_invalid: checkpoint evidence mismatch")
    rows = read_book_checkpoint_parquet(store.local_path(expected["object_key"]), expected=expected)
    if rows != checkpoint_canonical_rows(checkpoint):
        raise RuntimeError("market_book_replay_invalid: checkpoint typed levels differ")
    return Level2BookReconstructor.from_checkpoint(
        checkpoint, contract=reducer.contract, validity=reducer.current_interval,
    )


def certified_projections(repository, *, definition_id, session_id, store, stop_before=None):
    """Walk a committed session and independently reproduce its typed admissions.

    A restart stops before the retained spool. It never interprets an uncommitted
    raw tail as completed evidence. Normal reads exhaust all manifests.
    """
    from market_data.book_certification import unpack_book_contract

    scope = dict(definition_id=definition_id, session_id=session_id)
    frames = _read_frames(repository.list_session_manifests(**scope), store)
    checkpoints = {row["id"]: row for row in repository.list_book_checkpoints(**scope)}
    frozen = previous = resumed = None
    last_seq = 0
    known_at = None

    def check_delta(method, expected, *args, **kwargs):
        nonlocal resumed
        if resumed is not None:
            replayed = getattr(resumed, method)(*args, **kwargs)
            if (replayed != expected or resumed.current_state_hash != reducer.current_state_hash
                    or resumed.lifecycle != reducer.lifecycle):
                raise RuntimeError("market_book_replay_invalid: checkpoint-plus-delta differs")
        for checkpoint in expected.checkpoints:
            resumed = _certify_checkpoint(
                reducer, checkpoint, checkpoints.pop(checkpoint.checkpoint_id, None), store,
            )

    for segment in repository.iter_book_segments(session_id=session_id):
        if segment.definition_id != definition_id or segment.session_id != session_id:
            raise RuntimeError("market_book_replay_invalid: session scope changed")
        if stop_before and (segment.connection_epoch, segment.first_receive_ordinal) >= stop_before:
            return
        segment.validate()
        evidence = segment.evidence
        contract = evidence["contract"]
        if (frozen is not None and frozen != contract or contract["series_id"] != segment.series_id
                or contract["definition_id"] != definition_id):
            raise RuntimeError("market_book_replay_invalid: contract changed")
        frozen = contract
        if previous is None or segment.connection_epoch != previous.connection_epoch:
            if previous is not None and (
                not previous.evidence["terminal"] or segment.connection_epoch <= previous.connection_epoch
            ):
                raise RuntimeError("market_book_replay_invalid: unclosed or reordered epoch")
            product, _ = unpack_book_contract(contract)
            reducer = Level2BookReconstructor(series_id=segment.series_id, contract=product)
            resumed = None
        elif previous.evidence["terminal"] or previous.last_receive_ordinal + 1 != segment.first_receive_ordinal:
            raise RuntimeError("market_book_replay_invalid: segment discontinuity")
        records = []
        objects = set()
        for ordinal in range(segment.first_receive_ordinal, segment.last_receive_ordinal + 1):
            raw, batch = next(frames, (None, None))
            if (raw is None or raw.session_id != session_id or raw.definition_id != definition_id
                    or raw.connection_epoch != segment.connection_epoch or raw.receive_ordinal != ordinal
                    or raw.provider_product_id != product.provider_product_id):
                raise RuntimeError("market_book_replay_invalid: missing or mismatched raw record")
            records.append(raw)
            objects.add(batch)
        project = reduce_frames(reducer, records, stored=evidence, check_delta=check_delta)
        reconcile_accepted_rows(segment, project)
        for batch in objects:
            batch.assert_unchanged()
        at = datetime.fromisoformat(evidence["known_at"])
        if (at.tzinfo is None or known_at is not None and at < known_at
                or segment.records and segment.records[0].market_commit_seq <= last_seq
                or any(r.received_at > at for r in records)
                or any(row.fact.known_at > at for row in segment.records)
                or any(v.known_at > at for v in project.validity)):
            raise RuntimeError("market_book_replay_invalid: noncausal source receipt")
        last_seq = max(last_seq, segment.max_commit_seq)
        known_at = at
        previous = segment
        yield segment, project, records, reducer, last_seq, known_at
    if not stop_before and (previous is None or checkpoints or next(frames, None) is not None):
        raise RuntimeError("market_book_replay_invalid: unaccounted raw or checkpoint scope")
