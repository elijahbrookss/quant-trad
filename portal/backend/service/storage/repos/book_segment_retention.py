"""Attach book objects to one mixed-day generation. Never switch a book independently."""
from hashlib import sha256
from tempfile import TemporaryDirectory
from pathlib import Path

from sqlalchemy import text

from market_data.fact_archive import _json_bytes
from .book_segments import _SELECT, _read, installed, object_key, body_relation, require_directory_placement


def has_segments(session, day):
    return installed(session) and session.scalar(text(
        "SELECT EXISTS(SELECT FROM market.book_segments WHERE storage_day=:day)"), {"day": day})


def publish_next(archive, session, day):
    """Return progress only after validating the exact body in its final storage location."""
    from ...market.book_projection import certify_next_book_segment

    manifest_id = certify_next_book_segment(session, store=archive.object_store, day=day)
    if manifest_id is None:
        return False
    row = session.execute(text(_SELECT + " WHERE s.manifest_id=:id AND s.storage_day=:day"),
                          {"day": day, "id": manifest_id}).mappings().one()
    if row["retired"] or row["body"] is None:
        raise RuntimeError("book_publication_hot_authority_missing")
    # Certification already decoded this immutable body. Recheck its byte identity
    # through the object store and independently decode only the destination.
    key = object_key(row["digest"])
    archive.temporary_directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=archive.temporary_directory) as folder:
        path = Path(folder) / "accepted.parquet"
        path.write_bytes(bytes(row["body"]))
        archive.object_store.put_verified(object_key=key, source_path=path,
            expected_sha256=row["digest"], check_budget=archive.check_budget)
    # Read-back uses the same exact parser and directory checks as historical access.
    _read({**row, "retired": True}, archive.object_store)
    return True


def _attached(session, day):
    from datetime import timedelta
    name = body_relation(day)
    relation = session.execute(text("""
        SELECT c.oid,pg_get_expr(c.relpartbound,c.oid)
        FROM pg_class c JOIN pg_inherits i ON i.inhrelid=c.oid
        WHERE c.oid=to_regclass(:name) AND i.inhparent='market.book_segment_bodies'::regclass
    """), {"name": name}).one_or_none()
    if not relation or relation[1] != f"FOR VALUES FROM ('{day}') TO ('{day + timedelta(days=1)}')":
        raise RuntimeError("book_day_relation_mismatch")
    return relation[0]


def verify_day(archive, session, day, generic_hash, *, objects, limits, check_budget, retired):
    """Hash immutable membership, independently check all current custody and placements."""
    if not has_segments(session, day):
        return generic_hash
    from ...market.book_projection import VERIFIER_VERSION
    require_directory_placement(session)
    if not retired:
        _attached(session, day)
    # One small commitment per segment. Do not bring live book payloads or event vectors
    # into the final writer fence. The immutable membership projection is bound below.
    rows = session.execute(text("""
        SELECT s.manifest_id,s.digest,s.byte_count,s.series_id,s.session_id,s.connection_epoch,
            s.first_receive_ordinal,s.last_receive_ordinal,s.max_commit_seq,s.terminal,
            s.first_observation_at,s.last_observation_at,
            encode(sha256(array_send(s.members)), 'hex') AS member_hash,
            a.object_key,a.object_sha256,a.byte_count AS raw_size,a.content_fingerprint,
            c.digest AS certified,c.receipt->>'digest' AS receipt_digest,
            c.receipt->'checkpoint_ids' AS checkpoint_ids, c.receipt->>'raw_sha256' AS checked_raw,
            encode(sha256(convert_to(c.receipt::text,'UTF8')),'hex') AS proof
        FROM market.book_segments s
        LEFT JOIN market.raw_archive_manifests a ON a.id=s.manifest_id
        LEFT JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id
            AND c.verifier_version=:version
        WHERE s.storage_day=:day ORDER BY s.manifest_id LIMIT :bound
    """), {"day": day, "version": VERIFIER_VERSION, "bound": limits.max_objects+1}).mappings().all()
    if len(rows) > limits.max_objects:
        raise RuntimeError("book_day_object_limit")
    digest = sha256(_json_bytes({"format": "market.mixed_day.v1", "generic": generic_hash,
                                 "version": VERIFIER_VERSION, "day": day.isoformat()}))
    refs = []
    checkpoints = set()
    for row in rows:
        check_budget()
        if (not row["object_key"] or row["checked_raw"] != row["object_sha256"]
                or row["digest"] != row["certified"]
                or row["digest"] != row["receipt_digest"] or not isinstance(row["checkpoint_ids"], list)):
            raise RuntimeError("book_day_certification_incomplete")
        digest.update(_json_bytes(dict(row)))
        refs.append({"target_kind": "raw_manifest", "target_id": row["manifest_id"]})
        checkpoints.update(row["checkpoint_ids"])
        if objects is not None:
            objects.verify(object_key(row["digest"]), row["digest"], expected_bytes=row["byte_count"])
            objects.verify(row["object_key"], row["object_sha256"], expected_bytes=row["raw_size"])
    if len(refs) + len(checkpoints) > limits.max_objects:
        raise RuntimeError("book_day_dependency_limit")
    if checkpoints:
        targets = session.execute(text("""
            SELECT id,object_key,object_sha256,byte_count FROM market.book_checkpoint_manifests
            WHERE id=ANY(:ids) ORDER BY id
        """), {"ids": sorted(checkpoints)}).mappings().all()
        if {item["id"] for item in targets} != checkpoints:
            raise RuntimeError("book_day_checkpoint_missing")
        for item in targets:
            check_budget()
            digest.update(_json_bytes(dict(item)))
            refs.append({"target_kind": "book_checkpoint", "target_id": item["id"]})
            if objects is not None:
                objects.verify(item["object_key"], item["object_sha256"], expected_bytes=item["byte_count"])
    archive._assert_dependencies_unexpired(session, refs, check_budget=check_budget)
    if not retired:
        matched, total = session.execute(text("""
            SELECT count(s.manifest_id),count(*) FROM market.book_segment_bodies b
            LEFT JOIN market.book_segments s ON s.storage_day=b.storage_day AND s.manifest_id=b.manifest_id
            WHERE b.storage_day=:day
        """), {"day": day}).one()
        if matched != len(rows) or total != len(rows):
            raise RuntimeError("book_hot_coverage_mismatch")
    return digest.hexdigest()


def retire_bodies(session, day, expected_oid):
    """The caller owns the exclusive day transition and the current file checks."""
    if expected_oid is None:
        if has_segments(session, day):
            raise RuntimeError("book_day_appeared_during_retirement")
        return 0
    name = body_relation(day)
    session.execute(text("LOCK TABLE ONLY market.book_segment_bodies IN ACCESS EXCLUSIVE MODE NOWAIT"))
    session.execute(text(f"LOCK TABLE {name} IN ACCESS EXCLUSIVE MODE NOWAIT"))
    if _attached(session, day) != expected_oid:
        raise RuntimeError("book_day_changed_during_retirement")
    size = session.scalar(text("SELECT pg_total_relation_size(:oid)"), {"oid": expected_oid})
    session.execute(text(f"DROP TABLE {name}"))
    return size
