"""Prove the last accepted collector positions for an approved host shutdown."""

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from functools import partial
import json
import os
from pathlib import Path
import re

from sqlalchemy import text

from core.storage_mounts import require_configured_working_mount
from market_data.archive import RawArchiveReadLimits
from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
from market_data.fact_archive import archive_evidence_hash
from market_data.order_book import BookSourcePosition, BookValidityStatus, book_closing_version_id
from portal.backend.service.storage.repos.collector_operations import _prior_state as _control_state
from portal.backend.service.storage.repos.market_data import PostgresMarketDataRepository
from portal.backend.service.storage.repos.market_structure import verify_session_event_identity
from scripts.db.canonical_cold_custody_audit import _raw_mappings
from scripts.db.canonical_cold_recovery_pending_spool import PendingSpoolScope, measure_pending_spool_before_anchor


VERSION = "qt.canonical_cold_collector_drain.v1"
_CHANNEL_EVENTS = {"level2": "book_segment_canonicalized", "market_trades": "segment_canonicalized"}
_TAIL_EVENTS = (*_CHANNEL_EVENTS.values(), "continuous_capture_stopped", "connected", "reconnected",
                "provider_disconnected", "failed", "interrupted")
_EVENT_FIELDS = "id,session_id,event_ordinal,connection_epoch,event_type,occurred_at,reason,evidence_hash,evidence"


@dataclass(frozen=True)
class CollectorDrainLimits:
    archive: ArchiveVerificationLimits
    raw: RawArchiveReadLimits
    max_events: int
    max_raw_rows: int
    max_spool_entries: int

    def __post_init__(self):
        if (not isinstance(self.archive, ArchiveVerificationLimits) or not isinstance(self.raw, RawArchiveReadLimits)
                or any(type(value) is not int or value <= 0 for value in (
                    self.max_events, self.max_raw_rows, self.max_spool_entries,
                ))):
            raise ValueError("canonical_cold_collector_drain_invalid_limits")


@dataclass(frozen=True)
class InactiveLevel2:
    """An existing failed stream with an exact, separately recoverable sealed tail."""

    scope: PendingSpoolScope
    failed_event_id: str
    failed_event_sha256: str
    published_event_id: str
    published_event_sha256: str

    def __post_init__(self):
        if (not isinstance(self.scope, PendingSpoolScope) or self.scope.requested_channel != "level2"
                or any(not isinstance(value, str) or not 0 < len(value) <= 128
                       for value in (self.failed_event_id, self.published_event_id))
                or self.failed_event_id == self.published_event_id
                or any(not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None
                       for value in (self.failed_event_sha256, self.published_event_sha256))):
            raise ValueError("canonical_cold_collector_invalid_inactive_level2")


def _encode(value):
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value.astimezone(UTC).isoformat(timespec="microseconds")
    raise TypeError(f"unsupported collector drain evidence value: {type(value).__name__}")


def _sealed(evidence):
    wire = json.loads(json.dumps({"schema": VERSION, **evidence}, default=_encode, allow_nan=False))
    return {**wire, "sha256": archive_evidence_hash(wire)}


def _timestamp(connection):
    return connection.scalar(text("SELECT transaction_timestamp()"))


def _roster(connection, *, stream_ids, poll_ids, check):
    for identities in (stream_ids, poll_ids):
        if (not isinstance(identities, tuple) or len(identities) > 128
                or any(not isinstance(value, str) or not 0 < len(value) <= 64 for value in identities)
                or tuple(sorted(set(identities))) != identities):
            raise ValueError("canonical_cold_collector_drain_invalid_approved_roster")
    if not stream_ids and not poll_ids:
        raise ValueError("canonical_cold_collector_drain_empty_roster")
    check()
    streams = connection.execute(text("""
        SELECT d.id,d.provider,d.venue,d.provider_product_id,d.series_id,d.channels,d.generation,d.control_generation,
               d.enabled,d.desired_state,d.control_requested_at,d.control_requested_by,d.control_request_id,
               l.owner_id,l.lease_generation,l.claimed_at,l.expires_at
        FROM market.stream_definitions AS d LEFT JOIN market.stream_lease_state AS l ON l.definition_id=d.id
        WHERE d.enabled AND d.desired_state='running' ORDER BY d.id COLLATE "C" LIMIT :limit
    """), {"limit": len(stream_ids) + 1}).mappings().all()
    check()
    polls = connection.execute(text("""
        SELECT id,source_id,series_id,control_generation,poll_interval_seconds,lease_owner,lease_generation,
               next_scheduled_at,last_attempt_at,last_success_at
        FROM market.collection_definitions WHERE enabled AND desired_state='running'
        ORDER BY id COLLATE "C" LIMIT :limit
    """), {"limit": len(poll_ids) + 1}).mappings().all()
    if tuple(row["id"] for row in streams) != stream_ids or tuple(row["id"] for row in polls) != poll_ids:
        raise RuntimeError("canonical_cold_collector_drain_approved_roster_changed")
    return streams, polls


def _stream_identity(row):
    return {key: row[key] for key in (
        "id", "provider", "venue", "provider_product_id", "series_id", "channels", "generation", "control_generation",
    )}


def _poll_identity(row):
    return {key: row[key] for key in ("id", "source_id", "series_id", "control_generation", "poll_interval_seconds")}


def _manifest(connection, event, *, definition_id, event_kind):
    evidence = event["evidence"]
    identity = evidence.get("manifest_id")
    row = connection.execute(text("""
        SELECT m.* FROM market.raw_archive_manifests AS m
        WHERE m.id=:id AND NOT EXISTS (
            SELECT 1 FROM market.storage_lifecycle_events AS e
            WHERE e.action='archive_expire' AND e.event_type='completed'
            AND e.target_kind='raw_manifest' AND e.target_id=m.id
        )
    """), {"id": identity}).mappings().one_or_none()
    if (event["event_type"] != event_kind or row is None
            or (row["definition_id"], row["session_id"], row["connection_epoch"], row["spool_segment_id"])
            != (definition_id, event["session_id"], event["connection_epoch"], evidence.get("spool_segment_id"))
            or type(evidence.get("record_count")) is not int
            or row["record_count"] != evidence["record_count"]
            or row["record_count"] != row["last_receive_ordinal"] - row["first_receive_ordinal"] + 1):
        raise RuntimeError(f"canonical_cold_collector_drain_segment_receipt_changed: {event['id']}")
    return row


def drain_control_request_id(before, definition_id, action):
    """Bind an idempotent lifecycle request to one pre-stop observation and stream."""
    if action not in ("pause", "resume"):
        raise ValueError("canonical_cold_collector_drain_invalid_action")
    digest = archive_evidence_hash({"tail": before["sha256"], "id": definition_id, "action": action})
    return f"drain-{action}-{digest}"


def _pause_round_trip(connection, *, before, actor, prior, stream, captured, stopped, now):
    """Permit only the two audited transitions around an otherwise identical owner drain."""
    rows = connection.execute(text("""
        SELECT id, request_id, actor_id, action, status, requested_at, recorded_at,
               prior_state, resulting_state, evidence, error
        FROM market.collector_operation_events
        WHERE collector_id=:id AND collector_kind='continuous_stream' AND recorded_at>=:captured
        ORDER BY recorded_at LIMIT 3
    """), {"id": stream["id"], "captured": captured}).mappings().all()
    failed = RuntimeError(f"canonical_cold_collector_drain_control_mismatch: {stream['id']}")
    if len(rows) != 2:
        raise failed
    pause, resume = rows
    if not (captured < pause["requested_at"] <= pause["recorded_at"] <= stopped
            < resume["requested_at"] <= resume["recorded_at"] <= now):
        raise failed
    state = prior["control"]
    for row, action, target in ((pause, "pause", "paused"), (resume, "resume", "running")):
        request_id = drain_control_request_id(before, stream["id"], action)
        if (row["actor_id"] != actor or row["action"] != action or row["request_id"] != request_id
                or row["status"] != "succeeded" or row["error"] is not None
                or row["prior_state"] != state or row["evidence"].get("transition_applied") is not True
                or row["evidence"].get("generation_changed") is not True):
            raise failed
        state = {**state, "desired_state": target, "control_generation": state["control_generation"] + 1,
                 "control_request_id": request_id, "control_requested_by": actor,
                 "control_requested_at": row["requested_at"].astimezone(UTC).isoformat()}
        if row["resulting_state"] != state:
            raise failed
    if state != _control_state(stream):
        raise failed
    return {"pause_id": pause["id"], "resume_id": resume["id"], "actor": actor,
            "resume_requested_at": resume["requested_at"], "resume_request_id": resume["request_id"]}


def _check_resume_order(positions, latest_terminal):
    if any(item["pause_pair"]["resume_requested_at"] <= latest_terminal for item in positions):
        raise RuntimeError("canonical_cold_collector_drain_early_resume")


def _check_book_frame(record, *, stream, manifest):
    if ((record.provider, record.venue, record.provider_product_id, record.requested_channel, record.spool_segment_id)
            != (stream["provider"], stream["venue"], stream["provider_product_id"], "level2", manifest["spool_segment_id"])
            or (record.receive_ordinal == manifest["last_receive_ordinal"] and record.received_at != manifest["last_received_at"])):
        raise RuntimeError(f"canonical_cold_collector_drain_book_frame_changed: {stream['id']}")


def _closed_book(connection, *, stream, stop, receipt, manifest, now):
    """Require the authoritative close and the final projection at the same frame."""
    verify_session_event_identity(stop)
    verify_session_event_identity(receipt)
    evidence = receipt["evidence"]
    if (stop["evidence"].get("invalid_stream_state") is not False
            or evidence.get("lifecycle") != "awaiting_snapshot"
            or "state_hash" not in evidence or evidence["state_hash"] is not None
            or not stop["occurred_at"] <= receipt["occurred_at"] <= now):
        raise RuntimeError(f"canonical_cold_collector_drain_book_terminal_changed: {stream['id']}")

    # A graceful close clears the mutable interval pointer. Match the immutable
    # closing revision by series, close window and exact terminal position.
    rows = connection.execute(text("""
        SELECT v.id, v.interval_id, v.revision, v.last_receive_ordinal, v.last_event_ordinal,
               v.last_state_hash, v.closing_receive_ordinal, v.closing_event_ordinal, v.closing_sequence_num, v.known_at
        FROM market.book_validity_interval_versions v
        JOIN market.book_validity_interval_versions o ON o.interval_id=v.interval_id
          AND o.series_id=v.series_id AND o.revision=1 AND o.status='open_valid'
          AND o.opening_snapshot_id=v.opening_snapshot_id
          AND o.opening_session_id=v.opening_session_id AND o.opening_connection_epoch=v.opening_connection_epoch
          AND o.opening_receive_ordinal=v.opening_receive_ordinal AND o.opening_event_ordinal=v.opening_event_ordinal
          AND o.opening_sequence_num IS NOT DISTINCT FROM v.opening_sequence_num
          AND o.opening_effective_at=v.opening_effective_at AND o.opening_known_at=v.opening_known_at
        JOIN market.book_reconstruction_state s ON s.series_id = v.series_id
        WHERE v.series_id=:series AND v.revision=2 AND v.status='closed_valid'
          AND v.known_at BETWEEN :stopped AND :published
          AND v.opening_session_id=:session AND v.opening_connection_epoch=:epoch
          AND v.last_session_id=:session AND v.last_connection_epoch=:epoch
          AND v.closing_session_id=:session AND v.closing_connection_epoch=:epoch
          AND v.closing_receive_ordinal=:last AND v.closing_effective_at=:received
          AND v.closing_quality_hash IS NULL
          AND (v.last_receive_ordinal, v.last_event_ordinal)
              < (v.closing_receive_ordinal, v.closing_event_ordinal)
          AND s.definition_id=:definition AND s.lease_generation=:generation
          AND s.session_id=:session AND s.connection_epoch=:epoch
          AND s.lifecycle='awaiting_snapshot' AND s.validity_interval_id IS NULL AND s.state_hash IS NULL
          AND s.receive_ordinal=v.closing_receive_ordinal AND s.event_ordinal=v.closing_event_ordinal
          AND s.provider_sequence_num IS NOT DISTINCT FROM v.closing_sequence_num
          AND NOT EXISTS (SELECT 1 FROM market.book_validity_interval_versions newer
                          WHERE newer.interval_id=v.interval_id AND newer.revision>v.revision)
        LIMIT 2
    """), {"series": stream["series_id"], "definition": stream["id"], "generation": stop["lease_generation"],
           "session": stop["session_id"], "epoch": stop["connection_epoch"], "stopped": stop["occurred_at"],
           "published": receipt["occurred_at"], "last": manifest["last_receive_ordinal"],
           "received": manifest["last_received_at"]}).mappings().all()
    if len(rows) != 1:
        raise RuntimeError(f"canonical_cold_collector_drain_book_closure_unconfirmed: {stream['id']}")
    row = rows[0]
    position = BookSourcePosition(
        definition_id=stream["id"], session_id=stop["session_id"], connection_epoch=stop["connection_epoch"],
        provider_product_id=stream["provider_product_id"], provider_sequence_num=row["closing_sequence_num"],
        receive_ordinal=row["closing_receive_ordinal"], event_ordinal=row["closing_event_ordinal"],
    )
    if row["id"] != book_closing_version_id(
        interval_id=row["interval_id"], revision=row["revision"], status=BookValidityStatus.CLOSED_VALID,
        position=position, quality_hash=None,
    ):
        raise RuntimeError(f"canonical_cold_collector_drain_book_closure_identity_changed: {stream['id']}")
    return dict(row)


def _inactive_tail(connection, definition, approved, *, now, check, captured=None):
    scope = approved.scope
    if (definition["owner_id"] is not None or (definition["id"], definition["provider"],
            definition["venue"], definition["provider_product_id"]) !=
            (scope.definition_id, scope.provider, scope.venue, scope.provider_product_id)
            or tuple(definition["channels"]) != ("level2", "heartbeats")):
        raise RuntimeError(f"canonical_cold_collector_inactive_definition_changed: {scope.definition_id}")
    check()
    events = connection.execute(text(f"""
        SELECT {_EVENT_FIELDS},definition_id FROM market.stream_session_events WHERE id=ANY(:ids)
    """), {"ids": [approved.failed_event_id, approved.published_event_id]}).mappings().all()
    by_id = {row["id"]: row for row in events}
    failure = by_id.get(approved.failed_event_id)
    published = by_id.get(approved.published_event_id)
    if (failure is None or published is None
            or any((row["definition_id"], row["session_id"], row["connection_epoch"]) !=
                   (scope.definition_id, scope.session_id, scope.connection_epoch) for row in events)
            or failure["event_type"] != "failed" or failure["evidence_hash"] != approved.failed_event_sha256
            or published["event_type"] != _CHANNEL_EVENTS["level2"]
            or published["evidence_hash"] != approved.published_event_sha256
            or published["event_ordinal"] >= failure["event_ordinal"]
            or not published["occurred_at"] <= failure["occurred_at"] <= now):
        raise RuntimeError(f"canonical_cold_collector_inactive_boundary_changed: {scope.definition_id}")
    manifest = _manifest(connection, published, definition_id=scope.definition_id, event_kind=_CHANNEL_EVENTS["level2"])
    check()
    projection = connection.execute(text("""
        SELECT session_id,connection_epoch,lifecycle,validity_interval_id,checkpoint_id,receive_ordinal,updated_at
        FROM market.book_reconstruction_state WHERE series_id=:series AND definition_id=:definition
    """), {"series": definition["series_id"], "definition": scope.definition_id}).mappings().one_or_none()
    if (projection is None or (projection["session_id"], projection["connection_epoch"], projection["lifecycle"])
            != (scope.session_id, scope.connection_epoch, "invalid")
            or projection["receive_ordinal"] > manifest["last_receive_ordinal"]):
        raise RuntimeError(f"canonical_cold_collector_inactive_projection_changed: {scope.definition_id}")
    if captured is not None:
        check()
        # Only the actual stop window needs an event scan. The current
        # per-series projection already binds the earlier inactive position.
        advanced = connection.scalar(text("""
            SELECT EXISTS(SELECT 1 FROM market.stream_session_events
                WHERE definition_id=:definition AND occurred_at>=:captured
                  AND event_type IN ('book_segment_canonicalized','connected','reconnected','spool_segment_recovered'))
        """), {"definition": scope.definition_id, "captured": captured})
        if advanced:
            raise RuntimeError(f"canonical_cold_collector_inactive_session_advanced: {scope.definition_id}")
    return failure, published, manifest, {**projection, "updated_at": _encode(projection["updated_at"])}


def capture_collector_tail(connection, *, stream_ids, poll_ids, check, inactive_level2=None):
    """Read the live roster and last published position without pausing writers."""
    if (connection.scalar(text("SHOW transaction_read_only")) != "on"
            or connection.scalar(text("SHOW transaction_isolation")) != "repeatable read"):
        raise ValueError("canonical_cold_collector_tail_requires_readonly_snapshot")
    now = _timestamp(connection)
    streams, polls = _roster(connection, stream_ids=stream_ids, poll_ids=poll_ids, check=check)
    inactive_id = None if inactive_level2 is None else inactive_level2.scope.definition_id
    if inactive_id is not None and inactive_id not in stream_ids:
        raise ValueError("canonical_cold_collector_inactive_definition_not_in_roster")
    tails = []
    for row in streams:
        check()
        if row["id"] == inactive_id:
            failure, published, manifest, projection = _inactive_tail(connection, row, inactive_level2, now=now, check=check)
            tails.append({"definition": _stream_identity(row), "channel": "level2", "inactive": asdict(inactive_level2),
                          "failed_at": failure["occurred_at"], "last_receive_ordinal": manifest["last_receive_ordinal"],
                          "last_manifest_id": manifest["id"], "last_segment_event_id": published["id"],
                          "projection": projection})
            continue
        primary = [channel for channel in row["channels"] if channel != "heartbeats"]
        if (row["provider"].upper() != "COINBASE" or len(primary) != 1 or primary[0] not in _CHANNEL_EVENTS
                or not row["owner_id"] or row["expires_at"] <= now):
            raise RuntimeError(f"canonical_cold_collector_tail_stream_not_ready: {row['id']}")
        position = connection.execute(text("""
            SELECT id,session_id,event_ordinal,connection_epoch FROM market.stream_session_events
            WHERE definition_id=:id AND owner_id=:owner AND lease_generation=:generation
            AND occurred_at>=:claimed_at
            ORDER BY occurred_at DESC,event_ordinal DESC LIMIT 1
        """), {"id": row["id"], "owner": row["owner_id"], "generation": row["lease_generation"],
               "claimed_at": row["claimed_at"]}).mappings().one_or_none()
        if position is None:
            raise RuntimeError(f"canonical_cold_collector_tail_session_unobserved: {row['id']}")
        kind = _CHANNEL_EVENTS[primary[0]]
        previous = connection.execute(text(f"""
            SELECT {_EVENT_FIELDS} FROM market.stream_session_events
            WHERE session_id=:session AND definition_id=:id AND connection_epoch=:epoch AND event_type=:kind
            ORDER BY event_ordinal DESC LIMIT 1
        """), {"session": position["session_id"], "id": row["id"], "epoch": position["connection_epoch"],
               "kind": kind}).mappings().one_or_none()
        manifest = None if previous is None else _manifest(connection, previous, definition_id=row["id"], event_kind=kind)
        tails.append({"definition": _stream_identity(row), "position": dict(position), "channel": primary[0],
                      "control": _control_state(row),
                      "owner_id": row["owner_id"], "lease_generation": row["lease_generation"],
                      "last_receive_ordinal": 0 if manifest is None else manifest["last_receive_ordinal"],
                      "last_manifest_id": None if manifest is None else manifest["id"],
                      "last_segment_event_id": None if previous is None else previous["id"],
                      "last_segment_event_hash": None if previous is None else previous["evidence_hash"]})
    check()
    return _sealed({"phase": "pre_stop", "captured_at": now, "streams": tails, "polls": [dict(row) for row in polls],
                    "source_commit_seq": PostgresMarketDataRepository._current_commit_seq_with_session(connection)})


def _assert_spool_drained(spool_root, *, max_entries, check):
    root = Path(spool_root)
    require_configured_working_mount(root)
    if not root.is_absolute() or root.resolve(strict=True) != root or not root.is_dir():
        raise ValueError("canonical_cold_collector_drain_invalid_spool_root")
    pending = [root]
    count = 0
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                check()
                count += 1
                if count > max_entries:
                    raise RuntimeError("canonical_cold_collector_drain_spool_budget_exceeded")
                # The writer keeps acknowledged JSON sidecars after removing
                # the raw spool. They are disposable and cannot hold frames.
                if entry.is_symlink() or entry.name.endswith((".open", ".sealed")):
                    raise RuntimeError(f"canonical_cold_collector_drain_pending_spool: {entry.name}")
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)
    return count


def verify_collector_drain(connection, *, before, source_commit_seq, spool_root, store, limits, check,
                           inactive_level2=None, database_identity=None, pause_actor=None):
    """Use native terminal events and exact archived positions at the writer fence."""
    if (not isinstance(limits, CollectorDrainLimits) or type(source_commit_seq) is not int
            or before.get("schema") != VERSION or before.get("phase") != "pre_stop"
            or archive_evidence_hash({key: item for key, item in before.items() if key != "sha256"}) != before.get("sha256")):
        raise ValueError("canonical_cold_collector_drain_invalid_tail")
    now = _timestamp(connection)
    captured = datetime.fromisoformat(before["captured_at"])
    if (now <= captured or source_commit_seq < before["source_commit_seq"]
            or PostgresMarketDataRepository._current_commit_seq_with_session(connection) != source_commit_seq):
        raise RuntimeError("canonical_cold_collector_drain_commit_boundary_changed")
    streams, polls = _roster(connection, stream_ids=tuple(item["definition"]["id"] for item in before["streams"]),
                             poll_ids=tuple(item["id"] for item in before["polls"]), check=check)
    if any(row["owner_id"] is not None for row in streams) or any(row["lease_owner"] is not None for row in polls):
        raise RuntimeError("canonical_cold_collector_drain_producer_lease_active")
    inactive = [item["inactive"] for item in before["streams"] if "inactive" in item]
    if inactive != ([] if inactive_level2 is None else [asdict(inactive_level2)]):
        raise RuntimeError("canonical_cold_collector_drain_inactive_plan_changed")
    if pause_actor is not None and (inactive or not streams or not isinstance(pause_actor, str)
            or not pause_actor.strip() or not all("control" in stream for stream in before["streams"])
            or connection.scalar(text("SHOW transaction_read_only")) != "on"
            or connection.scalar(text("SHOW transaction_isolation")) != "repeatable read"):
        raise ValueError("canonical_cold_collector_drain_invalid_pause_scope")
    spool_entries = None
    pending_spool = None
    if inactive_level2 is None:
        spool_entries = _assert_spool_drained(spool_root, max_entries=limits.max_spool_entries, check=check)
    else:
        pending_spool = measure_pending_spool_before_anchor(
            source=spool_root, scope=inactive_level2.scope, database_identity=database_identity,
            source_commit_seq=source_commit_seq, timeout_seconds=min(600, max(1, int(check()))),
            max_entries=limits.max_spool_entries, check_held=check,
        )
    files = ArchiveVerificationBatch(store, limits=limits.archive, check_budget=check)
    positions = []
    latest_terminal = captured
    remaining_events = limits.max_events
    remaining_rows = limits.max_raw_rows
    for stream, prior in zip(streams, before["streams"], strict=True):
        check()
        expected = prior["definition"]
        if pause_actor is not None:
            expected = {**expected, "control_generation": expected["control_generation"] + 2}
        if _stream_identity(stream) != expected:
            raise RuntimeError(f"canonical_cold_collector_drain_stream_definition_changed: {stream['id']}")
        if "inactive" in prior:
            failure, published, manifest, projection = _inactive_tail(
                connection, stream, inactive_level2, now=now, check=check, captured=captured,
            )
            last = manifest["last_receive_ordinal"]
            if (manifest["id"] != prior["last_manifest_id"] or last != prior["last_receive_ordinal"]
                    or published["id"] != prior["last_segment_event_id"]
                    or _encode(failure["occurred_at"]) != prior["failed_at"] or projection != prior["projection"]):
                raise RuntimeError(f"canonical_cold_collector_drain_inactive_boundary_changed: {stream['id']}")
            for segment in pending_spool["segments"]:
                if (segment["first_receive_ordinal"] != last + 1
                        or segment["last_receive_ordinal"] - segment["first_receive_ordinal"] + 1 != segment["records"]):
                    raise RuntimeError(f"canonical_cold_collector_drain_pending_ordinal_gap: {segment['segment_id']}")
                last = segment["last_receive_ordinal"]
            remaining_rows -= manifest["record_count"] + sum(segment["records"] for segment in pending_spool["segments"])
            if remaining_rows < 0 or manifest["record_count"] > limits.raw.max_rows:
                raise RuntimeError("canonical_cold_collector_drain_raw_row_budget_exceeded")
            obj = files.verify(manifest["object_key"], manifest["object_sha256"], expected_bytes=manifest["byte_count"])
            exact = _raw_mappings(connection, manifest=manifest, path=store.local_path(obj.object_key), limits=limits.raw, check=check)
            positions.append({"definition_id": stream["id"], "definition": prior["definition"],
                              "channel": "level2", "session_id": failure["session_id"], "epoch": failure["connection_epoch"],
                              "failure_id": failure["id"], "failure_hash": failure["evidence_hash"],
                              "failed_at": failure["occurred_at"], "last_published_receive_ordinal": manifest["last_receive_ordinal"],
                              "last_pending_receive_ordinal": last, "manifest": {"id": manifest["id"], "sha256": obj.object_sha256,
                              "mappings": exact}, "interruption": {"classification": "pre_existing_provider_unavailable",
                                  "after": pending_spool["segments"][-1]["last_received_at"], "before": None, "missing_events": None,
                                  "after_basis": "last_preserved_raw_receipt", "previous_valid_book_end": None}})
            continue
        position = prior["position"]
        scope = {"id": stream["id"], "session": position["session_id"], "previous": position["event_ordinal"],
                 "captured": captured, "kinds": list(_TAIL_EVENTS)}
        # The definition/time index finds any replacement session without
        # scanning the earlier session's event history.
        replaced = connection.scalar(text("""
            SELECT EXISTS(SELECT 1 FROM market.stream_session_events
                WHERE definition_id=:id AND occurred_at>=:captured
                  AND session_id<>:session AND event_type=ANY(:kinds))
        """), scope)
        events = connection.execute(text(f"""
            SELECT {_EVENT_FIELDS},owner_id,lease_generation FROM market.stream_session_events
            WHERE definition_id=:id AND session_id=:session
              AND event_ordinal>:previous AND event_type=ANY(:kinds)
            ORDER BY event_ordinal LIMIT :limit
        """), {**scope, "limit": remaining_events + 1}).mappings().all()
        remaining_events -= len(events)
        if (replaced or any((event["connection_epoch"], event["owner_id"], event["lease_generation"])
                            != (position["connection_epoch"], prior["owner_id"], prior["lease_generation"]) for event in events)):
            raise RuntimeError(f"canonical_cold_collector_drain_session_changed: {stream['id']}")
        if remaining_events < 0:
            raise RuntimeError("canonical_cold_collector_drain_event_budget_exceeded")
        stops = [event for event in events if event["event_type"] == "continuous_capture_stopped"]
        if (len(stops) != 1 or stops[0]["reason"] != "supervisor_stop_requested"
                or not captured <= stops[0]["occurred_at"] <= now
                or any(event["event_type"] not in {"continuous_capture_stopped", _CHANNEL_EVENTS[prior["channel"]]}
                       for event in events)):
            raise RuntimeError(f"canonical_cold_collector_drain_clean_stop_unconfirmed: {stream['id']}")
        stop = stops[0]
        last = prior["last_receive_ordinal"]
        segments = []
        segment_events = [event for event in events if event is not stop]
        count = stop["evidence"].get("raw_record_count")
        baseline_only = not segment_events
        if baseline_only and prior["channel"] == "level2":
            # A pre-stop publication can still leave an open book. Equal raw
            # counts and an empty spool do not establish a clean book boundary.
            raise RuntimeError(f"canonical_cold_collector_drain_book_terminal_missing: {stream['id']}")
        if baseline_only:
            existing = connection.execute(text(f"""
                SELECT {_EVENT_FIELDS} FROM market.stream_session_events WHERE id=:id
            """), {"id": prior["last_segment_event_id"]}).mappings().one_or_none()
            if (existing is None or existing["evidence_hash"] != prior["last_segment_event_hash"]
                    or existing["session_id"] != position["session_id"]
                    or existing["connection_epoch"] != position["connection_epoch"]):
                raise RuntimeError(f"canonical_cold_collector_drain_existing_tail_unconfirmed: {stream['id']}")
            segment_events = [existing]
        for event in segment_events:
            manifest = _manifest(connection, event, definition_id=stream["id"], event_kind=_CHANNEL_EVENTS[prior["channel"]])
            remaining_rows -= manifest["record_count"]
            if remaining_rows < 0 or manifest["record_count"] > limits.raw.max_rows:
                raise RuntimeError("canonical_cold_collector_drain_raw_row_budget_exceeded")
            if baseline_only:
                if manifest["id"] != prior["last_manifest_id"] or manifest["last_receive_ordinal"] != last:
                    raise RuntimeError(f"canonical_cold_collector_drain_existing_tail_changed: {manifest['id']}")
            elif manifest["first_receive_ordinal"] != last + 1:
                raise RuntimeError(f"canonical_cold_collector_drain_ordinal_gap: {manifest['id']}")
            obj = files.verify(manifest["object_key"], manifest["object_sha256"], expected_bytes=manifest["byte_count"])
            exact = _raw_mappings(connection, manifest=manifest, path=store.local_path(obj.object_key),
                                  limits=limits.raw, check=check,
                                  observe=partial(_check_book_frame, stream=stream, manifest=manifest)
                                  if prior["channel"] == "level2" else None)
            segments.append({"manifest_id": manifest["id"], "object_sha256": obj.object_sha256,
                             "first_receive_ordinal": manifest["first_receive_ordinal"], "event_id": event["id"],
                             "event_hash": event["evidence_hash"], "mappings": exact,
                             "last_received_at": manifest["last_received_at"]})
            last = manifest["last_receive_ordinal"]
        last_segment = segment_events[-1]
        if (type(count) is not int or count != last or (not baseline_only and (
                last_segment["event_ordinal"] <= stop["event_ordinal"] or last_segment["evidence"].get("terminal") is not True))):
            raise RuntimeError(f"canonical_cold_collector_drain_terminal_watermark_unconfirmed: {stream['id']}")
        if prior["channel"] == "level2":
            check()
            segments[-1]["book_close"] = _closed_book(
                connection, stream=stream, stop=stop, receipt=last_segment, manifest=manifest, now=now,
            )
        control = {}
        if pause_actor is not None:
            check()
            latest_terminal = max(latest_terminal, stop["occurred_at"], last_segment["occurred_at"])
            control["pause_pair"] = _pause_round_trip(
                connection, before=before, actor=pause_actor, prior=prior, stream=stream,
                captured=captured, stopped=stop["occurred_at"], now=now,
            )
        positions.append({**control, "definition_id": stream["id"], "definition": _stream_identity(stream),
                          "session_id": position["session_id"], "epoch": position["connection_epoch"],
                          "channel": prior["channel"], "stop_id": stop["id"], "stop_hash": stop["evidence_hash"],
                          "stopped_at": stop["occurred_at"], "last_receive_ordinal": last, "segments": segments,
                          "tail_was_published_before_stop": baseline_only,
                          "invalid_stream_state": stop["evidence"].get("invalid_stream_state"),
                          "interruption": {"classification": "unproven_provider_interval",
                                           "after": segments[-1]["last_received_at"], "before": None, "missing_events": None}})
    if pause_actor is not None:
        _check_resume_order(positions, latest_terminal)
    poll_boundaries = []
    for poll, prior in zip(polls, before["polls"], strict=True):
        if _poll_identity(poll) != _poll_identity(prior):
            raise RuntimeError(f"canonical_cold_collector_drain_poll_definition_changed: {poll['id']}")
        poll_boundaries.append({**_poll_identity(poll), "first_due_at_risk": poll["next_scheduled_at"],
                                "last_attempt_at": poll["last_attempt_at"], "last_success_at": poll["last_success_at"]})
    files.assert_unchanged()
    check()
    return _sealed({"phase": "drained", "captured_at": now, "source_commit_seq": source_commit_seq,
                    "pre_stop_sha256": before["sha256"], "streams": positions, "polls": poll_boundaries,
                    "spool_entries_examined": spool_entries, "pending_spool": pending_spool})
