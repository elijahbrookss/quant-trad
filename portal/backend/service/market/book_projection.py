"""Apply the same ordered transport and book decisions on receipt and verification."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Mapping, Optional, Sequence

from data_providers.streams.coinbase import CoinbaseMessageParser
from data_providers.streams.contracts import CanonicalMarketEvent
from market_data.market_state import ResponsePoint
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
    states: list[BookStateView | ResponsePoint]
    book_quality: list[BookQualityEvidence]
    direct_quality: list[Mapping[str, Any]]
    interval_by_position: dict[tuple[int, int], str]
    final_position: BookSourcePosition
    evidence: dict[str, Any]
    prefix_hash: str | None = None
    interruption: BookValidityIntervalVersion | None = None
    interrupted_at: datetime | None = None
    interruption_hash: str | None = None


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
    skip_through=None, hydrate=None, quote_selection=None,
) -> BookProjection:
    first = records[0]
    contract = reducer.contract
    connection_epoch = first.connection_epoch
    last_position = None
    closed_at = None
    decisions = []
    skip_decisions = 0
    if skip_through is not None:
        # A verified checkpoint already includes the snapshot/update at its cut.
        # Replay only later decisions, including terminal controls on that frame.
        skip_decisions = sum(
            (item["receive_ordinal"], item["event_ordinal"]) <= skip_through
            for item in stored["decisions"]
        )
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
            if quote_selection is None:
                valid_states.append(result.state)
            else:
                quote_selection.append(valid_states, result.state)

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
            if skip_through and record.receive_ordinal <= skip_through[0]:
                continue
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
            if skip_through:
                ordinal = int(event.payload.get("event_ordinal") or 0)
                if (record.receive_ordinal, ordinal) <= skip_through:
                    max_event_ordinal_by_receive[record.receive_ordinal] = ordinal
                    if (hydrate and event.payload.get("updates")):
                        prior = translate_coinbase_l2_event(
                            event, raw_record=record, contract=contract, accepted_at=record.received_at,
                        )
                        hydrate(prior)
                        if reducer.previous_delivery(prior) is None:
                            reducer.remember_delivery(prior, prior.provider_material_hash)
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
                if skip_decisions + len(decisions) >= len(stored["decisions"]):
                    raise RuntimeError("market_book_decision_missing")
                accepted_at = datetime.fromisoformat(stored["decisions"][skip_decisions + len(decisions)]["accepted_at"])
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
            if hydrate:
                hydrate(fact)
            prior = reducer.previous_delivery(fact) if check_delta else None
            result = reducer.process(fact)
            decisions.append({
                "receive_ordinal": record.receive_ordinal, "event_ordinal": fact.position.event_ordinal,
                "accepted_at": accepted_at.isoformat(), "accepted": result.accepted,
                "quality_hashes": [item.evidence_hash for item in result.quality],
            })
            if check_delta:
                check_delta("process", result, fact, prior=prior)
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
    if skip_through:
        if (stored["decisions"][skip_decisions:] != decisions
                or stored["state_hash"] != reducer.current_state_hash
                or stored["lifecycle"] != reducer.lifecycle.value):
            raise RuntimeError("market_book_checkpoint_tail_mismatch")
    elif stored is not None and any(stored[key] != value for key, value in evidence.items()):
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
        # Compare the normalized fields directly. Recompute both L2 hashes against
        # the receipt because equal Python values can have distinct JSON types.
        if fact != expected.fact or not (fact.row_hash == expected.row_hash == expected.fact.row_hash):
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


def _check_deltas(reducer, checkpoints, store):
    resumed = None
    def check_delta(method, expected, *args, prior=None, **kwargs):
        nonlocal resumed
        if resumed is not None:
            if prior is not None:
                resumed.remember_delivery(args[0], prior)
            replayed = getattr(resumed, method)(*args, **kwargs)
            # Every next delivery supplies its original hash from the primary replay.
            resumed.release_delivery_hashes()
            if (replayed != expected or resumed.current_state_hash != reducer.current_state_hash
                    or resumed.lifecycle != reducer.lifecycle):
                raise RuntimeError("market_book_replay_invalid: checkpoint-plus-delta differs")
        for checkpoint in expected.checkpoints:
            resumed = _certify_checkpoint(
                reducer, checkpoint, checkpoints.pop(checkpoint.checkpoint_id, None), store,
            )

    return check_delta


def certified_projections(repository, *, definition_id, session_id, store, stop_before=None, include_states=True):
    """Walk a committed session and independently reproduce its typed admissions.

    A restart stops before the retained spool. It never interprets an uncommitted
    raw tail as completed evidence. Normal reads exhaust all manifests.
    """
    from market_data.book_certification import unpack_book_contract

    scope = dict(definition_id=definition_id, session_id=session_id)
    marker = repository.book_interruption(session_id=session_id)
    frames = _read_frames(repository.list_session_manifests(**scope), store)
    checkpoints = {row["id"]: row for row in repository.list_book_checkpoints(**scope)}
    frozen = previous = None
    last_seq = 0
    known_at = None

    for segment in repository.iter_book_segments(session_id=session_id, store=store):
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
            if segment.first_receive_ordinal != 1:
                raise RuntimeError("market_book_replay_invalid: missing epoch prefix")
            if previous is not None and segment.connection_epoch > previous.connection_epoch + 1:
                repository.require_empty_book_epochs(
                    session_id=session_id, previous_epoch=previous.connection_epoch,
                    current_epoch=segment.connection_epoch,
                )
            product, _ = unpack_book_contract(contract)
            reducer = Level2BookReconstructor(series_id=segment.series_id, contract=product)
            check_delta = _check_deltas(reducer, checkpoints, store)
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
        project = reduce_frames(
            reducer, records, stored=evidence, check_delta=check_delta, include_states=include_states,
            hydrate=managed_delivery_lookup(repository, records[0], reducer, store),
        )
        reconcile_accepted_rows(segment, project)
        for batch in objects:
            batch.assert_unchanged()
        at = datetime.fromisoformat(evidence["known_at"])
        _check_clock(segment, project, records, at, last_seq, known_at)
        last_seq = max(last_seq, segment.max_commit_seq)
        known_at = at
        if marker and marker["evidence"]["digest"] == segment.digest:
            reconcile_interruption(marker, reducer, segment, records[-1], project)
        reducer.release_delivery_hashes()
        previous = segment
        yield segment, project, records, reducer, last_seq, known_at
    if not stop_before and (previous is None or checkpoints or next(frames, None) is not None
                            or marker and marker["evidence"]["digest"] != previous.digest):
        raise RuntimeError("market_book_replay_invalid: unaccounted raw or checkpoint scope")


def interrupted_book_boundary(reducer, segment, last, at):
    """A restart is a later decision about continuity, never a new provider event."""
    if segment is None:
        return {"connection_epoch": 0, "digest": None, "known_at": at.isoformat()}, None
    if (segment.evidence["terminal"] or last.receive_ordinal != segment.last_receive_ordinal
            or datetime.fromisoformat(segment.evidence["known_at"]) > at):
        raise RuntimeError("market_book_interruption_position_invalid")
    product = reducer.contract.provider_product_id
    parser = CoinbaseMessageParser(symbol_by_product_id={product: product})
    events = parser.parse_raw(last.raw_frame, received_at=last.received_at.isoformat(),
                              raw_ref={"raw_record_id": last.raw_record_id})
    ordinal = max((int(e.payload.get("event_ordinal") or 0) for e in events
                   if e.event_kind in {"market_l2_snapshot", "market_l2_update"}), default=-1) + 1
    position = BookSourcePosition(
        definition_id=segment.definition_id, session_id=segment.session_id,
        connection_epoch=segment.connection_epoch, provider_product_id=product,
        provider_sequence_num=segment.evidence["last_sequence_num"],
        receive_ordinal=last.receive_ordinal, event_ordinal=ordinal,
    )
    result = reducer.invalidate_transport(
        position=position, effective_at=last.received_at, known_at=at,
        raw_record_id=last.raw_record_id, classification="collector_restart_gap",
        reason="worker restart ended continuity after the last committed raw record",
        evidence={"manifest_id": segment.manifest_id, "digest": segment.digest},
    )
    evidence = {
        "digest": segment.digest, "position": position.material(),
        "connection_epoch": segment.connection_epoch, "known_at": at.isoformat(),
        "validity_ids": [v.version_id for v in result.validity_versions],
        "quality_hash": result.quality[0].evidence_hash,
    }
    return evidence, result


def reconcile_interruption(marker, reducer, segment, last, project):
    if not marker or marker["evidence"]["digest"] != segment.digest:
        return
    evidence, result = interrupted_book_boundary(reducer, segment, last, marker["known_at"].astimezone(UTC))
    if evidence != marker["evidence"]:
        raise RuntimeError("market_book_interruption_replay_mismatch")
    project.interrupted_at = marker["known_at"]
    project.interruption_hash = marker["evidence_hash"]
    project.interruption = next(iter(result.validity_versions), None)


def _check_clock(segment, project, records, at, last_seq, known_at):
    if (at.tzinfo is None or known_at is not None and at < known_at
            or segment.records and segment.records[0].market_commit_seq <= last_seq
            or any(r.received_at > at for r in records)
            or any(row.fact.known_at > at for row in segment.records)
            or any(v.known_at > at for v in project.validity)
            or any(q.known_at > at for q in project.book_quality)
            or any(datetime.fromisoformat(q["detected_at"]) > at for q in segment.evidence["controls"])
            or any(datetime.fromisoformat(q["accepted_at"]) > at for q in segment.evidence["decisions"])):
        raise RuntimeError("market_book_replay_invalid: noncausal source receipt")


VERIFIER_VERSION = "market.book.source.v1"


def _mapped_frames(store, segment, raw, mapped):
    frames = [record for record, _ in _read_frames([raw], store)]
    if any(record.session_id != segment.session_id or record.definition_id != segment.definition_id
           or record.provider_product_id != segment.evidence["contract"]["provider_product_id"]
           or mapped[record.receive_ordinal] != record.raw_record_id for record in frames):
        raise RuntimeError("market_book_raw_mapping_mismatch")
    return frames


def managed_delivery_lookup(repository, first, reducer, store):
    """Snapshot the prior span's high-water mark. New positions do no historical I/O."""
    return _delivery_lookup(
        reducer, reducer.delivery_highwater, store,
        lambda seq: repository.prior_book_deliveries(record=first, sequence=seq, store=store),
    )


def _delivery_lookup(reducer, highwater, store, prior_segments, sequences=None):
    # The current span keeps its own hashes. Only unresolved, possibly earlier
    # deliveries need historical raw, in original order, including rejections.
    def hydrate(fact):
        pos = fact.position
        sequence = pos.provider_sequence_num
        if sequence is None:
            return
        if sequences is not None:
            sequences.append(sequence)
        if highwater is None or sequence > highwater or reducer.previous_delivery(fact) is not None:
            return
        parser = CoinbaseMessageParser(symbol_by_product_id={
            pos.provider_product_id: pos.provider_product_id,
        })
        for prior in prior_segments(sequence):
            for raw in _mapped_frames(store, *prior):
                for event in parser.parse_raw(raw.raw_frame, received_at=raw.received_at.isoformat(),
                                              raw_ref={"raw_record_id": raw.raw_record_id}):
                    if (event.provider_sequence_num == sequence and event.payload.get("updates")
                            and event.event_kind in {"market_l2_snapshot", "market_l2_update"}
                            and int(event.payload.get("event_ordinal") or 0) == pos.event_ordinal):
                        original = translate_coinbase_l2_event(
                            event, raw_record=raw, contract=reducer.contract, accepted_at=raw.received_at,
                        )
                        reducer.remember_delivery(fact, original.provider_material_hash)
                        return
    return hydrate


def _restore_previous(scope, segment, product, previous, *, capture=None, restored=None):
    from market_data.book_archive import restore_book_checkpoint_parquet

    if not previous or previous["lifecycle"] != BookLifecycle.VALID.value:
        reducer = Level2BookReconstructor(series_id=segment.series_id, contract=product)
        if previous:
            reducer.lifecycle = BookLifecycle(previous["lifecycle"])
        return reducer

    row, opening = scope.checkpoint(previous["checkpoint_id"])
    if (row["session_id"] != segment.session_id or row["series_id"] != segment.series_id
            or row["connection_epoch"] != segment.connection_epoch):
        raise RuntimeError("market_book_checkpoint_scope_changed")
    checkpoint, reducer = restore_book_checkpoint_parquet(
        scope.store.local_path(row["object_key"]), expected=row, opening=opening,
        definition_id=segment.definition_id, contract=product,
    )
    # Even for in-call reuse, reopen the checkpoint, every accepted body
    # and all mapped raw frames. Only the deterministic state reduction can
    # be skipped, and only for exactly the same ordered inputs.
    proof = None
    if capture is not None or restored is not None:
        proof = hashlib.sha256(json.dumps([dict(row), dict(opening)], default=str, sort_keys=True).encode())

    def history(sequence):
        nonlocal proof
        # Duplicate resolution can consult objects outside the checkpoint
        # tail. Avoid retaining an additional dependency set for that case.
        proof = None
        return scope.prior_segments(prior, sequence=sequence)

    cursor = checkpoint.source_position.receive_ordinal
    cut = (cursor, checkpoint.source_position.event_ordinal)
    for prior, raw, mapped in scope.prior_segments(segment, first=cursor):
        if (cut is not None and prior.first_receive_ordinal > cursor
                or cut is None and prior.first_receive_ordinal != cursor):
            raise RuntimeError("market_book_checkpoint_tail_gap")
        frames = _mapped_frames(scope.store, prior, raw, mapped)
        prefix = scope.previous(prior)
        highwater = (prefix["sequence_highwater"] if prefix
                     and prefix["connection_epoch"] == prior.connection_epoch else None)
        if proof is not None:
            proof.update(json.dumps([prior.digest, raw["object_sha256"], highwater], sort_keys=True).encode())
        if restored is None:
            reduce_frames(
                reducer, frames, stored=prior.evidence, skip_through=cut, include_states=False,
                hydrate=_delivery_lookup(reducer, highwater, scope.store, history),
            )
            reducer.release_delivery_hashes()
        cursor = prior.last_receive_ordinal + 1
        cut = None
    if restored is not None:
        if proof.digest() != restored[2]:
            raise RuntimeError("market_book_checkpoint_inputs_changed")
        reducer = restored[1]
    if (cursor != segment.first_receive_ordinal or previous["state_hash"] != reducer.current_state_hash
            or previous["lifecycle"] != reducer.lifecycle.value):
        raise RuntimeError("market_book_checkpoint_tail_changed")
    if capture is not None and proof is not None:
        from market_data.book_calculation import RESPONSE_MAX_LEVELS

        if len(reducer.bids) + len(reducer.asks) <= RESPONSE_MAX_LEVELS:
            capture.predecessor = previous, deepcopy(reducer), proof.digest()
    return reducer


@dataclass
class BookPublication:
    """One exact source input. Only retained delivery needs a predecessor copy."""
    session_id: str
    manifest_id: str
    delivery: str
    predecessor: tuple[dict, Level2BookReconstructor, bytes] | None = None
    receipt: dict | None = None

    def take_predecessor(self, session_id, selected):
        prior, self.predecessor = self.predecessor, None
        if self.session_id == session_id and selected == [(self.manifest_id, self.receipt)]:
            return prior
        return None


def certify_next_book_segment(session, *, store, day, continuation=None, publication=None):
    """Certify one immutable source span. The maintenance caller owns commit."""
    from ..storage.repos.market_structure import BookCertificationScope

    scope = BookCertificationScope(session, day=day, store=store, version=VERIFIER_VERSION,
                                   publication=publication)
    if scope.pending is None:
        return None
    retained_input = publication if publication and publication.delivery == "retained" else None
    segment, _, _, reducer, receipt = _verify_segment(
        scope, scope.pending, include_states=False, continuation=continuation, retained_input=retained_input,
    )
    scope.save(segment, receipt)
    if retained_input is not None:
        retained_input.receipt = receipt
    return segment.manifest_id, receipt, reducer


def prefix_hash(previous, digest):
    """Bind the ordered source prefix, including controls and zero-event spans."""
    return hashlib.sha256(((previous or "") + digest).encode("ascii")).hexdigest()


def _verify_segment(scope, manifest_id, *, include_states, continuation=None, quote_selection=None,
                    retained_input=None, restored=None):
    from market_data.book_certification import unpack_book_contract

    store = scope.store
    segment, raw, mapped = scope.load(manifest_id)
    previous = scope.previous(segment)
    evidence = segment.evidence
    product, _ = unpack_book_contract(evidence["contract"])
    prefix = previous if previous and previous["connection_epoch"] == segment.connection_epoch else {}
    # Cross exactly one committed edge. The immutable digest includes session,
    # position, policy and evidence. Always resolve the current predecessor first.
    # Cross a newly recorded checkpoint through its persisted opening and
    # typed levels once, even if the checkpoint was the last event of a span.
    reusable = prefix and not prefix["checkpoint_ids"] and prefix["lifecycle"] == BookLifecycle.VALID.value
    if (continuation is not None and reusable and prefix == continuation[0]
            and continuation[1].current_state_hash == prefix["state_hash"]
            and continuation[1].lifecycle == BookLifecycle.VALID):
        reducer = continuation[1]
    else:
        reducer = _restore_previous(
            scope, segment, product, prefix,
            capture=retained_input if reusable else None,
            restored=restored if reusable and restored and restored[0] == prefix else None,
        )
    frames = _mapped_frames(store, segment, raw, mapped)
    checkpoints = scope.checkpoints(evidence["checkpoint_ids"])
    sequences = []
    highwater = prefix.get("sequence_highwater")
    project = reduce_frames(
        reducer, frames, stored=evidence, include_states=include_states, quote_selection=quote_selection,
        hydrate=_delivery_lookup(
            reducer, highwater, store, lambda seq: scope.prior_segments(segment, sequence=seq), sequences,
        ),
        check_delta=_check_deltas(reducer, checkpoints, store),
    )
    reconcile_accepted_rows(segment, project)
    if checkpoints:
        raise RuntimeError("market_book_checkpoint_surplus")
    last_seq = previous["max_commit_seq"] if previous else 0
    _check_clock(segment, project, frames, datetime.fromisoformat(evidence["known_at"]), last_seq,
                 datetime.fromisoformat(previous["known_at"]) if previous else None)
    # Include closure-only segments. Provider effective time need not be in
    # receive order, so neither session positions nor raw clocks suffice.
    times = [row.fact.observation_time for row in segment.records]
    times.extend(v.closing_effective_at for v in project.validity if v.closing_effective_at is not None)
    project.prefix_hash = prefix_hash(previous["prefix_hash"] if previous else None, segment.digest)
    receipt = {
        "digest": segment.digest, "predecessor_digest": previous["digest"] if previous else None,
        "prefix_hash": project.prefix_hash,
        "effective_bounds": [min(times).isoformat(), max(times).isoformat()] if times else [],
        "last_received_at": frames[-1].received_at.isoformat(),
        "connection_epoch": segment.connection_epoch, "raw_sha256": raw["object_sha256"],
        "checkpoint_ids": evidence["checkpoint_ids"], "known_at": evidence["known_at"],
        "checkpoint_id": (evidence["checkpoint_ids"][-1] if evidence["checkpoint_ids"]
                          else prefix.get("checkpoint_id")),
        "state_hash": evidence["state_hash"], "lifecycle": evidence["lifecycle"],
        "max_commit_seq": max(last_seq, segment.max_commit_seq),
        "min_sequence": min(sequences, default=None), "max_sequence": max(sequences, default=None),
        "sequence_highwater": max(sequences + ([highwater] if highwater is not None else []), default=None),
    }
    reducer.release_delivery_hashes()
    return segment, project, frames, reducer, receipt


def past_book_cut(receipt, *, cutoff, commit):
    # Source availability and cumulative commit only advance, including across epochs.
    return receipt["max_commit_seq"] > commit or datetime.fromisoformat(receipt["known_at"]) > cutoff


def _window_manifests(rows, *, start, end, cutoff, commit, marker):
    """Keep only the ordered slice from first to last possible contributor."""
    from core.execution_control import execution_checkpoint

    selected = []
    last_hit = 0
    latest = previous = chain = None
    for manifest_id, digest, receipt in rows:
        execution_checkpoint()
        if not receipt:
            # The pending tail could still contain late events or a closure.
            return None
        chain = prefix_hash(chain, digest)
        if (receipt["digest"] != digest or receipt["prefix_hash"] != chain
                or receipt["predecessor_digest"] != previous):
            raise RuntimeError("market_book_certificate_chain_changed")
        if past_book_cut(receipt, cutoff=cutoff, commit=commit):
            break
        previous = digest
        latest = (manifest_id, receipt)
        bounds = receipt["effective_bounds"]
        hit = (bounds and datetime.fromisoformat(bounds[1]) >= start
               and datetime.fromisoformat(bounds[0]) < end)
        if marker and marker["evidence"]["digest"] == digest and marker["known_at"] <= cutoff:
            hit = hit or start <= datetime.fromisoformat(receipt["last_received_at"]) < end
        if (hit or selected) and len(selected) <= 256:
            selected.append(latest)
        if hit:
            last_hit = len(selected)
            if last_hit > 256:
                raise ValueError("book_calculation_limit: reduce selected range")
    # A request outside the certified timeline still needs a real source
    # witness. Absence of qualifying updates is never evidence of quiet.
    return selected[:last_hit] if last_hit else ([latest] if latest else [])


def _delivery_manifests(rows, delivery, marker):
    """Read all receipts in the recorded slice, including control-only edges."""
    selected = []
    chain = delivery.previous_prefix_hash
    previous = None
    if delivery.previous_manifest_id is not None:
        manifest, previous, receipt = next(rows, (None, None, None))
        if (manifest != delivery.previous_manifest_id or not receipt
                or receipt["prefix_hash"] != chain or receipt["digest"] != previous):
            raise RuntimeError("market_book_delivery_anchor_changed")
    for manifest, digest, receipt in rows:
        chain = prefix_hash(chain, digest)
        if (not receipt or receipt["digest"] != digest or receipt["prefix_hash"] != chain
                or receipt["predecessor_digest"] != previous
                or receipt["max_commit_seq"] > delivery.as_of_commit_seq
                or datetime.fromisoformat(receipt["known_at"]) > delivery.source_cutoff):
            raise RuntimeError("market_book_delivery_receipt_changed")
        previous = digest
        selected.append((manifest, receipt))
        if len(selected) > 256:
            raise ValueError("book_calculation_limit: reduce selected range")
    if (not selected or selected[-1][0] != delivery.through_manifest_id
            or chain != delivery.through_prefix_hash):
        raise RuntimeError("market_book_delivery_end_changed")
    if ((marker["evidence_hash"] if marker else None) != delivery.interruption_hash
            or marker and marker["evidence"]["digest"] != previous):
        raise RuntimeError("market_book_delivery_interruption_changed")
    return selected


def certified_window(repository, *, definition_id, session_id, store, window, delivery=None, quote_retry=None,
                     quote_selection=None, publication=None):
    """Use the same verifier for a research window or an exact decision slice."""
    marker = repository.book_interruption(
        session_id=session_id, through_manifest_id=delivery.through_manifest_id if delivery else None)
    scope_args = dict(version=VERIFIER_VERSION, store=store)
    with repository.book_replay_scope(**scope_args) as scope:
        if delivery is None:
            selected = _window_manifests(scope.ordered_receipts(session_id=session_id), marker=marker, **window)
        else:
            if window is not None:
                raise ValueError("market_book_delivery_window_conflict")
            if marker and marker["known_at"] > delivery.source_cutoff:
                marker = None
            elif marker and not delivery.interruption_hash and quote_retry is not None:
                # Detection can precede the cut while the marker transaction
                # commits later. Only the exact durable pin proves absence.
                from market_data.book_certification import BookDeliveryRange
                _, _, rows = repository.book_quote_context(session_id=session_id, ordinal=quote_retry)
                pin = rows.get((quote_retry, False))
                if pin and BookDeliveryRange.from_bounds(pin["decision"]) == delivery:
                    marker = None
            selected = _delivery_manifests(
                scope.ordered_receipts(session_id=session_id, delivery=delivery), delivery, marker,
            )
    if selected is None:
        yield from certified_projections(
            repository, definition_id=definition_id, session_id=session_id, store=store,
        )
        return

    continuation = restored = None
    if publication is not None and delivery is not None and quote_retry is None and not marker:
        restored = publication.take_predecessor(session_id, selected)
    for manifest_id, expected in selected:
        # One transaction per span. Never retain a database snapshot while
        # the caller calculates features or reopens a frozen result.
        with repository.book_replay_scope(**scope_args) as scope:
            segment, project, frames, reducer, actual = _verify_segment(
                scope, manifest_id, include_states=True, continuation=continuation,
                quote_selection=quote_selection, restored=restored,
            )
            if segment.definition_id != definition_id or segment.session_id != session_id or actual != expected:
                raise RuntimeError("market_book_window_receipt_changed")
        continuation = actual, reducer
        reconcile_interruption(marker, reducer, segment, frames[-1], project)
        yield segment, project, frames, reducer, actual["max_commit_seq"], datetime.fromisoformat(actual["known_at"])
