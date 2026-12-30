"""Session-bound L2 through the existing PostgreSQL and archive authorities."""
from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
from collections import defaultdict

from sqlalchemy import text, insert
from market_data.book_segments import BookSegment, MAX_BYTES, MAX_EVENTS, event_id, fact_position, parse_event_id
from market_data.canonical import CanonicalFactRecord
from market_data.canonical_storage import record_to_storage_row
from market_data.fact_archive import _json_bytes
from portal.backend.db.market_data_models import (
    BookSegmentSessionRecord, BookSegmentRecord, BookSegmentBodyRecord,
)
from portal.backend.db.fact_storage_schema import current_fact_storage_day


def installed(session):
    return bool(session.scalar(text("SELECT to_regclass('market.book_segment_sessions') IS NOT NULL")))


def is_segment_session(session, *, session_id):
    return installed(session) and bool(session.scalar(text(
        "SELECT 1 FROM market.book_segment_sessions WHERE session_id=:sid"), {"sid": session_id}))


def has_segment_owner(session, *, definition_id):
    return installed(session) and bool(session.scalar(text(
        "SELECT 1 FROM market.book_segment_sessions WHERE definition_id=:d LIMIT 1"),
        {"d": definition_id}))


def require_directory_placement(session):
    from portal.backend.db.cold_history_models import _assert_hdd_placement
    from .cold_history import cold_layout_active
    if cold_layout_active(session):
        _assert_hdd_placement(session, (
            "book_segment_sessions", "book_segments", "book_segment_certificates",
        ), "book_history_placement_required")


def bind_session(session, *, claim, contract, predecessor=None, legacy_completion_id=None):
    """New stream, fenced initial handoff or a successor of a managed session.

    A legacy production conversion requires its own approved, reconciled fence.
    This entry point cannot convert an existing deployment implicitly.
    """
    from market_data.stream_enrollment import BookDeliveryRelease

    event_id(claim.session_id, 0, 1, 0)
    declaration = claim.config.get("book_delivery_release")
    delivery = (BookDeliveryRelease.active_for(claim.config).delivery
                if "book_delivery_release" in claim.config else "source_only")
    require_directory_placement(session)
    session.execute(text("SELECT pg_advisory_xact_lock(:series)"), {"series": claim.series_id})
    current = session.execute(text("""
        SELECT b.* FROM market.book_segment_sessions b
        WHERE b.definition_id=:d AND NOT EXISTS (
            SELECT FROM market.book_segment_sessions n
            WHERE n.definition_id=b.definition_id AND n.predecessor=b.session_id)
    """), {"d": claim.definition_id}).mappings().one_or_none()
    if (not contract or contract.get("definition_id") != claim.definition_id
            or contract.get("series_id") != claim.series_id
            or contract.get("delivery") != delivery
            or contract.get("config", {}).get("book_delivery_release") != declaration):
        raise ValueError("book_binding_contract_mismatch")
    if legacy_completion_id is not None and (current or predecessor):
        raise RuntimeError("book_legacy_boundary_not_first")
    if current and (current["contract"].get("config", {}).get("book_delivery_release")
                    != contract.get("config", {}).get("book_delivery_release")):
        raise RuntimeError("book_binding_release_mismatch")
    if current and current["session_id"] == claim.session_id:
        if (current["contract"] != contract or current["source_id"] != claim.source_id
                or current["series_id"] != claim.series_id):
            raise RuntimeError("book_binding_resume_mismatch")
        return
    if current is None and legacy_completion_id is None:
        if delivery == "retained" or predecessor is not None or session.scalar(text("""
            SELECT EXISTS (SELECT FROM market.stream_session_events
                  WHERE definition_id=:d AND session_id<>:sid)
                OR EXISTS (SELECT FROM market.raw_archive_manifests WHERE definition_id=:d)
        """), {"d": claim.definition_id, "sid": claim.session_id}):
            raise RuntimeError("book_legacy_boundary_requires_reconciliation")
    elif current:
        from .market_structure import interrupted_book_session
        if predecessor != current["session_id"]:
            raise RuntimeError("book_binding_predecessor_open")
        last = session.execute(text("""
            SELECT terminal,digest FROM market.book_segments WHERE session_id=:sid
            ORDER BY connection_epoch DESC,first_receive_ordinal DESC LIMIT 1
        """), {"sid": predecessor}).first()
        if not (last and last.terminal) and not interrupted_book_session(
                session, session_id=predecessor, digest=last.digest if last else None):
            raise RuntimeError("book_binding_predecessor_open")
    session.execute(insert(BookSegmentSessionRecord.__table__).values(
        session_id=claim.session_id, definition_id=claim.definition_id, series_id=claim.series_id,
        source_id=claim.source_id, contract=contract, predecessor=predecessor,
        legacy_completion_id=legacy_completion_id))


def _members(segment):
    return [((receive-segment.first_receive_ordinal) << 32) | event
            for _, _, receive, event in (fact_position(r.fact) for r in segment.records)]


def object_key(digest):
    return f"canonical/l2/{digest[:2]}/{digest}.parquet"


def _bounds(records):
    observations = [r.fact.observation_time for r in records]
    acceptances = [r.fact.accepted_at for r in records]
    return dict(first_observation_at=min(observations, default=None),
                last_observation_at=max(observations, default=None),
                first_accepted_at=min(acceptances, default=None),
                last_accepted_at=max(acceptances, default=None))


def _read(row, store=None):
    if row["retired"]:
        if store is None:
            from .fact_storage import _read_only_store
            store = _read_only_store()
        with store.local_path(object_key(row["digest"])).open("rb") as stream:
            data = stream.read(MAX_BYTES + 1)
    elif row["body"] is not None:
        data = bytes(row["body"])
    else:
        raise RuntimeError("book_hot_body_missing")
    segment = BookSegment.decode(data, row["digest"], logical_byte_count=row["logical_byte_count"])
    if (any(row[k] != v for k, v in _bounds(segment.records).items())
            or len(data) != row["byte_count"] or _members(segment) != row["members"]
            or segment.evidence["terminal"] != row["terminal"]
            or segment.evidence["contract"] != row["contract"]
            or any(getattr(segment, key) != row[key] for key in (
                "definition_id", "source_id", "session_id", "connection_epoch", "manifest_id",
                "first_receive_ordinal", "last_receive_ordinal", "series_id", "max_commit_seq"))):
        raise RuntimeError("book_directory_mismatch")
    return segment


_SELECT = """
    SELECT s.*, b.contract,b.source_id,b.definition_id,h.body,
           EXISTS (SELECT FROM market.cold_fact_retired_days d
                   WHERE d.storage_day=s.storage_day) AS retired
    FROM market.book_segments s JOIN market.book_segment_sessions b USING(session_id)
    LEFT JOIN market.book_segment_bodies h USING(storage_day,manifest_id)
"""


def _can_release_body_lock(session):
    # Probe once per read scope. Stronger snapshots retain their locks.
    return session.connection().get_isolation_level() == "READ COMMITTED"


def _manifest_row(session, manifest_id, *, buffered):
    statement = text(_SELECT + " WHERE s.manifest_id=:id")
    params = {"id": manifest_id}
    if not buffered:
        return session.execute(statement, params).mappings().one_or_none()

    # Buffer one immutable row (ownership, digest and bytes together).
    # Release only locks acquired by this SELECT before decoding or
    # replay. Use Core so no pending ORM write can flush inside it.
    conn = session.connection()
    conn.exec_driver_sql("SAVEPOINT qt_book_body_read")
    row = conn.execute(statement, params).mappings().one_or_none()
    conn.exec_driver_sql("ROLLBACK TO SAVEPOINT qt_book_body_read")
    conn.exec_driver_sql("RELEASE SAVEPOINT qt_book_body_read")
    return row


def committed_segment(session, *, manifest_id, store=None, reader=False, store_factory=None):
    row = _manifest_row(session, manifest_id, buffered=reader and _can_release_body_lock(session))
    if row and row["retired"] and store_factory is not None:
        store = store_factory()
    return _read(row, store) if row else None


def session_segments(session, *, session_id, store=None):
    # Keep one ordered input set while replaying. Later appends are outside
    # the cursor, but a captured manifest can move to cold during replay.
    buffered = _can_release_body_lock(session)
    select = ("""
        SELECT s.manifest_id,s.digest,s.storage_day,s.connection_epoch,s.first_receive_ordinal
        FROM market.book_segments s
    """ if buffered else _SELECT)
    rows = session.execute(text(select + """
        WHERE s.session_id=:sid ORDER BY s.connection_epoch,s.first_receive_ordinal
    """).execution_options(yield_per=128 if buffered else 2), {"sid": session_id}).mappings()
    try:
        for selected in rows:
            row = selected
            if buffered:
                row = _manifest_row(session, selected["manifest_id"], buffered=True)
                if row is None or row["session_id"] != session_id or any(row[k] != v for k, v in selected.items()):
                    raise RuntimeError("book_replay_manifest_changed")
            yield _read(row, store)
    finally:
        rows.close()


def session_records(session, *, session_id, store=None):
    for segment in session_segments(session, session_id=session_id, store=store):
        yield from segment.records


def body_relation(day):
    return "market.book_segment_bodies_" + day.strftime("%Y%m%d")


def _ensure_day(session, day):
    name = body_relation(day)
    if not session.scalar(text("SELECT to_regclass(:n)"), {"n": name}):
        session.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:n,0))"), {"n": name})
        if not session.scalar(text("SELECT to_regclass(:n)"), {"n": name}):
            # Match the ordinary payload provisioner. Attaching an empty child
            # permits readers of older days to retain their parent read lock.
            session.execute(text(f"CREATE TABLE {name} (LIKE market.book_segment_bodies INCLUDING ALL)"))
            session.execute(text(f"ALTER TABLE market.book_segment_bodies ATTACH PARTITION {name} "
                                 f"FOR VALUES FROM ('{day}') TO ('{day + timedelta(days=1)}')"))


def _raw_scope(session, claim, manifest_id):
    raw = session.execute(text("""
        SELECT a.*,series.dimensions,src.identity_key
        FROM market.raw_archive_manifests a
        JOIN market.series series ON series.id=:series AND series.fact_type='market.l2_book'
        JOIN market.sources src ON src.id=:source
        WHERE a.id=:id AND a.definition_id=:d AND a.session_id=:sid FOR KEY SHARE OF a
    """), {"series": claim.series_id, "source": claim.source_id, "id": manifest_id,
           "d": claim.definition_id, "sid": claim.session_id}).mappings().one()
    if (raw["record_count"] > MAX_EVENTS or raw["last_receive_ordinal"] - raw["first_receive_ordinal"]
            + 1 != raw["record_count"] or session.scalar(text("""
                SELECT EXISTS (SELECT FROM market.storage_lifecycle_events WHERE action='archive_expire'
                 AND target_kind='raw_manifest' AND event_type IN ('planned','completed') AND target_id=:id)
            """), {"id": manifest_id})):
        raise RuntimeError("book_raw_scope_unavailable")
    # Read the entire original in object order. Filtering by spool or session
    # would hide a foreign row from the count and continuity checks.
    mapped = session.execute(text("""
        SELECT receive_ordinal,raw_record_id,object_row_index,
               session_id=:sid AND connection_epoch=:epoch AND spool_segment_id=:spool AS matches_scope
        FROM market.raw_archive_record_mappings
        WHERE manifest_id=:id ORDER BY object_row_index LIMIT :bound
    """), {"id": manifest_id, "sid": claim.session_id, "epoch": raw["connection_epoch"],
           "spool": raw["spool_segment_id"], "bound": raw["record_count"]+1}).all()
    if len(mapped) != raw["record_count"] or any(
            row.matches_scope is not True or row.receive_ordinal != i+raw["first_receive_ordinal"]
            or row.object_row_index != i
            for i, row in enumerate(mapped)):
        raise RuntimeError("book_raw_mapping_discontinuous")
    return raw, {row.receive_ordinal: row.raw_record_id for row in mapped}


def admit_segment(session, *, claim, manifest_id, facts, evidence):
    """Called within the existing stream fence, quality and completion transaction."""
    from .market_structure import PostgresMarketStructureRepository
    from .market_lifecycle import market_storage_lifecycle_repository
    market_storage_lifecycle_repository.acquire_publication_lock(session)
    session.execute(text("SELECT pg_advisory_xact_lock(:series)"), {"series": claim.series_id})
    PostgresMarketStructureRepository._require_fence(session, claim, raw_mapping_access=True)
    binding = session.execute(text("""
        SELECT b.*,EXISTS (SELECT FROM market.book_segments WHERE manifest_id=:manifest) AS retry
        FROM market.book_segment_sessions b WHERE b.session_id=:sid
        AND NOT EXISTS (SELECT FROM market.book_segment_sessions n
                         WHERE n.definition_id=b.definition_id AND n.predecessor=b.session_id)
    """), {"sid": claim.session_id, "manifest": manifest_id}).mappings().one_or_none()
    if (not binding or any(binding[key] != getattr(claim, key)
                           for key in ("series_id","definition_id","source_id"))
            or binding["contract"] != evidence["contract"]):
        raise RuntimeError("book_segment_owner_mismatch")
    raw, mapped = _raw_scope(session, claim, manifest_id)
    facts = tuple(sorted(facts, key=fact_position))
    if len(facts) > MAX_EVENTS:
        raise ValueError("book_segment_event_limit")
    for fact in facts:
        proof = fact.provenance["_qt_l2_evidence"]
        if (proof["raw_record_id"] != mapped.get(proof["receive_ordinal"])
                or proof["provider_product_id"] != claim.provider_product_id
                or fact.source.identity_key != raw["identity_key"]):
            raise ValueError("book_segment_source_mismatch")
    # A new arrival must never read the body parent before obtaining daily
    # creation locks. Only a committed retry needs a historical body here.
    if binding["retry"]:
        previous = committed_segment(session, manifest_id=manifest_id)
        if previous is None:
            raise RuntimeError("book_segment_retry_missing")
        if (_json_bytes(previous.evidence) != _json_bytes(evidence)
                or tuple(r.fact for r in previous.records) != facts):
            raise RuntimeError("book_segment_retry_changed")
        return False, previous.max_commit_seq
    last = session.execute(text("""
        SELECT connection_epoch,last_receive_ordinal,terminal FROM market.book_segments
        WHERE session_id=:sid ORDER BY connection_epoch DESC,first_receive_ordinal DESC LIMIT 1
    """), {"sid": claim.session_id}).first()
    epoch = raw["connection_epoch"]
    first = raw["first_receive_ordinal"]
    if not last:
        valid = first == 1
    elif epoch == last.connection_epoch:
        valid = not last.terminal and first == last.last_receive_ordinal + 1
    else:
        from .market_structure import require_empty_book_epochs
        require_empty_book_epochs(session, session_id=claim.session_id,
                                  previous_epoch=last.connection_epoch, current_epoch=epoch)
        valid = last.terminal and first == 1
    if not valid:
        raise RuntimeError("book_segment_noncontiguous")
    day = current_fact_storage_day(session)
    _ensure_day(session, day)
    commits = session.scalars(text("""
        SELECT nextval('market.fact_commit_seq') FROM generate_series(1,:n)
    """), {"n": len(facts)}).all()
    records = tuple(CanonicalFactRecord(
        series_id=claim.series_id, source_id=claim.source_id, revision=1,
        market_commit_seq=seq, fact=fact, fact_version_id=event_id(*fact_position(fact)),
    ) for seq, fact in zip(commits, facts, strict=True))
    segment = BookSegment(
        manifest_id, claim.definition_id, claim.session_id, epoch, first, raw["last_receive_ordinal"],
        claim.series_id, claim.source_id, raw["dimensions"], evidence, records, "",
    )
    data, logical_bytes = segment.encode()
    session.execute(insert(BookSegmentRecord.__table__).values(
        manifest_id=manifest_id, storage_day=day, session_id=claim.session_id, series_id=claim.series_id,
        connection_epoch=epoch, first_receive_ordinal=first, last_receive_ordinal=raw["last_receive_ordinal"],
        **_bounds(records),
        max_commit_seq=segment.max_commit_seq, members=_members(segment), digest=sha256(data).hexdigest(),
        byte_count=len(data), logical_byte_count=logical_bytes, terminal=evidence["terminal"]))
    session.execute(insert(BookSegmentBodyRecord.__table__).values(
        manifest_id=manifest_id, storage_day=day, body=data))
    return True, segment.max_commit_seq


def group_event_ids(session, ids, *, check_budget=None):
    """Locate candidate segments without fetching their bodies or asserting acceptance."""
    groups = defaultdict(set)
    keys = list(ids)
    for start in range(0, len(keys), 1000):
        if check_budget is not None:
            check_budget()
        batch = keys[start:start + 1000]
        positions = [parse_event_id(key) for key in batch]
        rows = session.execute(text("""
            SELECT p.idx,latest.manifest_id,latest.last_receive_ordinal >= p.ordinal AS covered
            FROM unnest(CAST(:sids AS text[]), CAST(:epochs AS integer[]), CAST(:ords AS bigint[]))
                WITH ORDINALITY AS p(sid,epoch,ordinal,idx)
            LEFT JOIN LATERAL (
                SELECT manifest_id,last_receive_ordinal FROM market.book_segments
                WHERE session_id=p.sid AND connection_epoch=p.epoch AND first_receive_ordinal<=p.ordinal
                ORDER BY first_receive_ordinal DESC LIMIT 1
            ) latest ON true
        """), {"sids": [p[0] for p in positions], "epochs": [p[1] for p in positions],
               "ords": [p[2] for p in positions]})
        for row in rows:
            if not row.covered:
                raise RuntimeError("book_identity_missing")
            groups[row.manifest_id].add(batch[row.idx-1])
    return groups


def rows_by_id(session, ids, store_factory):
    """Resolve exact positions, decode each relevant segment once per input batch."""
    keys = list(ids)
    groups = group_event_ids(session, keys)
    found = {}
    buffered = _can_release_body_lock(session)
    for manifest, selected in groups.items():
        row = _manifest_row(session, manifest, buffered=buffered)
        if row is None:
            raise RuntimeError("book_identity_missing")
        seg = _read(row, store_factory() if row["retired"] else None)
        for record in seg.records:
            if record.fact_version_id in selected:
                found[record.fact_version_id] = record_to_storage_row(record, series_dimensions=seg.dimensions)
    if set(found) != set(keys):
        raise RuntimeError("book_position_not_accepted")
    return found


def range_rows(session, *, series_id, start, end, store_factory):
    rows = session.execute(text(_SELECT + """
        WHERE s.series_id=:series AND s.last_observation_at>=:start AND s.first_observation_at<:end
        ORDER BY s.first_observation_at, s.manifest_id
    """).execution_options(yield_per=2), {"series": series_id, "start": start, "end": end}).mappings()
    try:
        for row in rows:
            segment = _read(row, store_factory() if row["retired"] else None)
            for record in segment.records:
                if start <= record.fact.observation_time < end:
                    yield record_to_storage_row(record, series_dimensions=segment.dimensions)
    finally:
        rows.close()
