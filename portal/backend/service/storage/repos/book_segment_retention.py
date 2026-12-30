"""Attach book objects to one mixed-day generation. Never switch a book independently."""
from hashlib import sha256
from tempfile import TemporaryDirectory
from pathlib import Path

from sqlalchemy import text

from market_data.fact_archive import _json_bytes
from .book_segments import installed, object_key, body_relation, require_directory_placement


def has_segments(session, day):
    return installed(session) and session.scalar(text(
        "SELECT EXISTS(SELECT FROM market.book_segments WHERE storage_day=:day)"), {"day": day})


def publish_book_input(database, *, storage_root, day, publication, continuation=None, storage_policy_witness=None):
    """Publish one immutable spool into the existing generation, leaving hot authority untouched."""
    from core.settings import get_settings
    from core.storage_mounts import configured_archive_root
    from market_data.archive import FilesystemRawArchiveObjectStore
    from ..history_policy import _archive_policy, _read, require_saved_history_policy
    from .cold_history import cold_layout_active
    from .fact_archival import PostgresCanonicalFactArchiveRepository
    from .fact_retention import archive_admission_blockers, canonical_fact_retention_repository

    if publication is None or publication.delivery not in ("retained", "source_only"):
        raise ValueError("market_book_publication_target_required")
    lifecycle = get_settings().market_data_lifecycle
    policy = lifecycle.canonical_retention
    if not (lifecycle.enabled and lifecycle.execution_enabled and policy.execution_enabled):
        raise RuntimeError("market_book_publication_disabled")
    root = Path(storage_root).expanduser().resolve(strict=True)
    if root != configured_archive_root().resolve(strict=True) or not (root / "objects").is_dir():
        raise RuntimeError("market_book_publication_root_changed")
    archive = PostgresCanonicalFactArchiveRepository(
        database=database, object_store=FilesystemRawArchiveObjectStore(root / "objects"),
        temporary_directory=root / "canonical-staging", statement_timeout_ms=policy.execution_statement_timeout_ms)
    with database.session() as session:
        partition = archive._lock(session, day, book_input=True)
        if partition["state"] not in ("open", "sealed") or not cold_layout_active(session):
            raise RuntimeError("market_book_publication_authority_changed")
        require_directory_placement(session)
        if storage_policy_witness is not None:
            policy = require_saved_history_policy(session, witness=storage_policy_witness,
                                                  policy=policy, storage_root=root)
        else:
            saved, _ = _read(session)
            if saved is None or not saved.movement_enabled:
                raise RuntimeError("market_book_publication_disabled")
            policy = _archive_policy(session, saved, policy, root)
        blockers = archive_admission_blockers(policy=policy, book_publication=True,
            filesystem=canonical_fact_retention_repository._filesystem(root))
        if blockers:
            raise RuntimeError(f"market_book_publication_blocked: {blockers}")
        return publish_next(archive, session, day, continuation, publication=publication)


def publish_next(archive, session, day, continuation, *, publication=None):
    """The caller discards the continuation on any failure or end of visit."""
    from ...market.book_projection import certify_next_book_segment

    certified = certify_next_book_segment(
        session, store=archive.object_store, day=day, continuation=continuation, publication=publication,
    )
    if certified is None:
        return None
    manifest_id, receipt, reducer = certified
    body = session.scalar(text("""
        SELECT body FROM market.book_segment_bodies b
        WHERE b.manifest_id=:id AND b.storage_day=:day AND NOT EXISTS (
            SELECT FROM market.cold_fact_retired_days d WHERE d.storage_day=b.storage_day)
    """), {"day": day, "id": manifest_id})
    if body is None:
        raise RuntimeError("book_publication_hot_authority_missing")
    # The source decoder checked the directory and every accepted event.
    # put_verified binds this copy to that digest. Compare the actual destination
    # byte for byte without constructing the identical event graph a second time.
    key = object_key(receipt["digest"])
    archive.temporary_directory.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=archive.temporary_directory) as folder:
        path = Path(folder) / "accepted.parquet"
        path.write_bytes(body)
        archive.object_store.put_verified(object_key=key, source_path=path,
            expected_sha256=receipt["digest"], check_budget=archive.check_budget)
    with archive.object_store.local_path(key).open("rb") as stream:
        if stream.read(len(body) + 1) != bytes(body):
            raise RuntimeError("book_publication_bytes_changed")
    return receipt, reducer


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
        SELECT s.manifest_id,s.digest,s.byte_count,s.logical_byte_count,s.series_id,s.session_id,s.connection_epoch,
            s.first_receive_ordinal,s.last_receive_ordinal,s.max_commit_seq,s.terminal,
            s.first_observation_at,s.last_observation_at,s.first_accepted_at,s.last_accepted_at,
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
