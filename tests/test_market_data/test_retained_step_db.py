"""One explicit retained advance may certify its exact source. No runtime enrollment."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
from threading import Event
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from core.market_storage_lifecycle import CanonicalFactRetentionPolicy, MarketStorageLifecyclePolicy
from core.storage_mounts import inspect_filesystem
from core.storage_targets import StoragePolicy, StorageTarget
from market_data.archive import FilesystemRawArchiveObjectStore
from portal.backend.service.market import book_projection
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.db.storage_target_models import StoragePolicyRecord, StorageTargetRecord
from portal.backend.service.storage.repos import book_segments
from portal.backend.service.storage.repos.market_lifecycle import MarketStorageLifecycleBusyError
from tests.test_market_data import test_continuous_l2_prefix_recovery_db as raw
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_storage_tiers_db import _ingest, _placement, storage
from tests.test_market_data.test_retained_response_db import _response_source
from tests.test_market_data.test_source_only_book_db import _capture


pytestmark = pytest.mark.db


def _policy(storage, tmp_path, monkeypatch):
    # Simulate two registered volumes on one test filesystem. Exercise the
    # actual saved policy, management lock, target checks and reserve math.
    settings = SimpleNamespace(market_data_lifecycle=MarketStorageLifecyclePolicy(
        enabled=True, execution_enabled=True, canonical_retention=CanonicalFactRetentionPolicy(execution_enabled=True)))
    monkeypatch.setattr("core.settings.get_settings", lambda: settings)
    history = ("activation-fixture",)
    saved = StoragePolicy(recent=("recent",), history=history, archives=history, backups=history,
                          movement_enabled=True, reserve_percent=35)
    with storage.database.session() as session:
        target = session.get(StorageTargetRecord, history[0])
        target.root, target.roles = str(tmp_path), ["archives", "history", "backups"]
        target.filesystem_uuid = "11111111-1111-1111-1111-111111111111"
        session.add(StorageTargetRecord(id="recent", label="Recent", root=str(tmp_path / "recent"),
                                       filesystem_uuid="22222222-2222-2222-2222-222222222222",
                                       medium="ssd", roles=["recent"]))
        session.add(StoragePolicyRecord(id=1, revision=1, policy=saved.to_dict()))
    monkeypatch.setattr(StorageTarget, "inspect", lambda target, **kw:
                        replace(inspect_filesystem(tmp_path, **kw), filesystem_uuid=target.filesystem_uuid))
    return settings, saved


def _counts(storage):
    with storage.database.session() as session:
        return session.execute(text("""
            SELECT (SELECT count(*) FROM market.book_segments),
                   (SELECT count(*) FROM market.book_segment_certificates),
                   (SELECT count(*) FROM market.book_quote_decisions WHERE NOT completed),
                   (SELECT count(*) FROM market.book_quote_decisions WHERE completed)
        """)).one()


@pytest.mark.parametrize("deep", [False, True])
def test_targeted_publication_runs_outside_capture_while_hot(storage, tmp_path, monkeypatch, deep):
    f, flow, _, day, _, _ = _response_source(
        storage, tmp_path, monkeypatch, ends=(354 if deep else 4,), terminal=False, deep=deep, source_day=storage.today)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    with pytest.raises(RuntimeError, match="source_uncertified"):
        f.service.advance_book_quotes(**owner)
    assert _counts(storage) == (1, 0, 0, 0)

    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.fact_versions WHERE storage_day=:day"),
                              {"day": day}) == 0
    _policy(storage, tmp_path, monkeypatch)
    landed, resume = Event(), Event()
    put = FilesystemRawArchiveObjectStore.put_verified

    def pause(store, **options):
        result = put(store, **options)
        if options["object_key"].startswith("canonical/l2/"):
            landed.set()
            assert resume.wait(10)
        return result

    with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=1) as pool:
        patch.setattr(FilesystemRawArchiveObjectStore, "put_verified", pause)
        task = pool.submit(f.service.advance_book_quotes, **owner, publish_source=True)
        try:
            if not landed.wait(5):
                task.result(timeout=2)
                pytest.fail("no accepted-segment publication")
            # Both finalizers must commit on other connections before the
            # certificate transaction can resume. The spool helper asserts ACK.
            assert _ingest(storage).inserted_count == 1
            ordinal = 355 if deep else 5
            patch.setattr(raw, "BASE", flow.start + timedelta(seconds=(59 if deep else 5) - ordinal))
            _capture(f, tmp_path, [(ordinal, "heartbeats", 0, None, [])], ordinal=1, terminal=True)
            assert _counts(storage) == (2, 0, 0, 0)
        finally:
            resume.set()
        first = task.result(timeout=10)
    assert first["response_count"] == 1 and _counts(storage) == (2, 1, 1, 1)
    if deep:
        assert len(first["versions"]) == 233
    with storage.database.session() as session:
        assert session.scalar(text("SELECT state FROM market.fact_retention_partitions WHERE storage_day=:day"),
                              {"day": day}) == "open"
    assert f.service.advance_book_quotes(**owner, publish_source=True)["versions"] == []
    assert f.service.advance_book_quotes(**owner, publish_source=True) is None
    assert _counts(storage) == (2, 2, 2, 2)


def test_explicit_source_admission_fences_policy_day_and_concurrent_publication(storage, tmp_path, monkeypatch):
    f, _, _, day, _, archive = _response_source(storage, tmp_path, monkeypatch, ends=(3, 4))
    settings, saved = _policy(storage, tmp_path, monkeypatch)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    with pytest.raises(ValueError, match="source_only_required"):
        f.repo.publish_book_calculation_inputs(
            **owner, definition_id=f.claim.definition_id, cutoff=raw.BASE, as_of_commit_seq=1, max_segments=1,
        )

    def advance():
        return f.service.advance_book_quotes(**owner, publish_source=True)

    with monkeypatch.context() as patch:
        patch.setattr(settings, "market_data_lifecycle", MarketStorageLifecyclePolicy())
        with pytest.raises(RuntimeError, match="publication_disabled"):
            advance()
    with storage.database.session() as session:
        session.get(StoragePolicyRecord, 1).policy = replace(saved, movement_enabled=False).to_dict()
    with pytest.raises(RuntimeError, match="publication_disabled"):
        advance()
    with storage.database.session() as session:
        session.get(StoragePolicyRecord, 1).policy = saved.to_dict()
        session.get(StorageTargetRecord, "activation-fixture").reserved_bytes = 2**60
    with pytest.raises(RuntimeError, match="archive_free_reserve_reached"):
        advance()
    with storage.database.session() as session:
        session.get(StorageTargetRecord, "activation-fixture").reserved_bytes = 0
    with pytest.raises(RuntimeError, match="root_changed"):
        f.service.advance_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path / "objects",
                                      publish_source=True)
    head = f.repo.book_quote_head(session_id=f.claim.session_id, verifier=book_projection.VERIFIER_VERSION)
    with pytest.raises(RuntimeError, match="canonical_archive_partition_unknown"):
        f.repo.publish_book_quote_source(**owner, day=day - timedelta(days=1), manifest_id=head.manifest_id)
    with storage.database.session() as session:
        archive._lock(session, day)
        with pytest.raises(MarketStorageLifecycleBusyError, match="partition_busy"):
            advance()
    assert _counts(storage) == (2, 0, 0, 0)
    # A competing advance can commit this spool after publication, before
    # the first caller resamples. The stale caller cannot jump to the tail.
    publish = f.repo.publish_book_quote_source

    def race(**kwargs):
        publish(**kwargs)
        assert MarketStructureService(repository=f.repo).advance_book_quotes(**owner)["versions"]

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "publish_book_quote_source", race)
        with pytest.raises(RuntimeError, match="head_changed"):
            advance()
    assert _counts(storage) == (2, 1, 1, 1)


def test_restart_after_object_cert_and_pin_then_normal_mixed_day(storage, tmp_path, monkeypatch):
    f, flow, _, day, _, archive = _response_source(storage, tmp_path, monkeypatch, ends=(4,), terminal=False)
    with monkeypatch.context() as patch:
        patch.setattr(raw, "BASE", flow.start)
        _capture(f, tmp_path, [(5, "heartbeats", 0, None, [])], ordinal=1, terminal=True)
    _policy(storage, tmp_path, monkeypatch)
    _placement(monkeypatch, storage.today)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)

    def advance():
        # No process-local cursor survives this call.
        return MarketStructureService(repository=f.repo).advance_book_quotes(**owner, publish_source=True)

    head = f.repo.book_quote_head(session_id=f.claim.session_id, verifier=book_projection.VERIFIER_VERSION)
    accepted = book_segments.object_key(head.digest)
    put = FilesystemRawArchiveObjectStore.put_verified

    def fail_after_object(store, **options):
        assert options["object_key"] == accepted
        put(store, **options)
        raise RuntimeError("lost after destination write")

    with monkeypatch.context() as patch:
        patch.setattr(FilesystemRawArchiveObjectStore, "put_verified", fail_after_object)
        with pytest.raises(RuntimeError, match="lost after destination"):
            advance()
    assert f.store.local_path(accepted).is_file()
    assert _counts(storage) == (2, 0, 0, 0)

    def fail_after_certificate(*args, **options):
        raise RuntimeError("lost after publication")

    with monkeypatch.context() as patch:
        patch.setattr(MarketStructureService, "retain_book_quotes", fail_after_certificate)
        with pytest.raises(RuntimeError, match="lost after publication"):
            advance()
    assert _counts(storage) == (2, 1, 0, 0)

    ingest = f.repo.ingest_market_state_features

    def fail_before_receipt(**options):
        ingest(**options)
        raise RuntimeError("lost before completion")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", fail_before_receipt)
        with pytest.raises(RuntimeError, match="lost before completion"):
            advance()
    assert _counts(storage) == (2, 1, 1, 0)
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2][1, False]
    assert pin["decision"]["through_manifest_id"] == head.manifest_id
    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "publish_book_quote_source", lambda **kw: pytest.fail("passed unfinished decision"))
        receipt = advance()
    assert receipt["response_count"] == 1
    assert f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2][1, False] == pin
    assert _counts(storage) == (2, 1, 1, 1)

    def check_reuse(store, **options):
        assert options["object_key"] != accepted
        return put(store, **options)

    with monkeypatch.context() as patch:
        patch.setattr(FilesystemRawArchiveObjectStore, "put_verified", check_reuse)
        assert _archive_day(archive, day)["status"] == "partition_verified"
    assert _counts(storage) == (2, 2, 1, 1)
    assert advance()["versions"] == []
    assert advance() is None
    assert f.service.retain_book_quotes(**owner, ordinal=1) == receipt


def test_reuse_is_one_decision_and_rechecks_current_source(storage, tmp_path, monkeypatch):
    f, flow, _, _, _, _ = _response_source(storage, tmp_path, monkeypatch, ends=(1, 2, 3, 4), terminal=False)
    with monkeypatch.context() as patch:
        patch.setattr(raw, "BASE", flow.start)
        _capture(f, tmp_path, [(5, "heartbeats", 0, None, [])], ordinal=4, terminal=True)
    _policy(storage, tmp_path, monkeypatch)
    _placement(monkeypatch, storage.today)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    restore, mapped = book_projection._restore_previous, book_projection._mapped_frames
    restores, reads = [], []

    def load(scope, segment, *args, **kwargs):
        if kwargs.get("restored") is None:
            restores.append(segment.first_receive_ordinal)
        return restore(scope, segment, *args, **kwargs)

    def check(store, segment, *args):
        reads.append(segment.first_receive_ordinal)
        return mapped(store, segment, *args)

    monkeypatch.setattr(book_projection, "_restore_previous", load)
    monkeypatch.setattr(book_projection, "_mapped_frames", check)

    def advance():
        reads.clear()
        restores.clear()
        return f.service.advance_book_quotes(**owner, publish_source=True)

    assert advance() and restores == [1, 1]
    # A newly recorded checkpoint still crosses the stored levels and opening.
    assert advance() and restores == [2, 2]

    with monkeypatch.context() as patch:
        def lose_completion(**kwargs):
            raise RuntimeError("lost after pin")

        patch.setattr(f.repo, "ingest_market_state_features", lose_completion)
        with pytest.raises(RuntimeError, match="lost after pin"):
            advance()
    # The third spool is read and reconciled twice. Its prefix is rebuilt once.
    assert restores == [3] and reads == [1, 2, 3] * 2
    assert _counts(storage) == (5, 3, 3, 2)
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=3)[2][3, False]
    assert advance() and restores == [3] and reads == [1, 2, 3]
    assert f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=3)[2][3, False] == pin

    publish = f.repo.publish_book_quote_source

    def stale(**kwargs):
        publication = publish(**kwargs)
        # A stale in-memory predecessor cannot stand in for the current receipt.
        publication.predecessor[0]["prefix_hash"] = "0" * 64
        return publication

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "publish_book_quote_source", stale)
        assert advance() and restores == [4, 4] and reads == [1, 2, 3, 4] * 2

    # A large predecessor must not force an extra ladder allocation or
    # prevent a control-only publication that needs no feature levels.
    monkeypatch.setattr("market_data.book_calculation.RESPONSE_MAX_LEVELS", 1)
    assert advance()["versions"] == [] and restores == [5, 5]
    assert _counts(storage) == (5, 5, 5, 5)


def test_publication_reuse_rejects_other_scopes_and_cannot_repeat():
    expected = [("current", {"digest": "abc"})]
    prior = ({"digest": "prior"}, object(), b"guard")
    for sid, selected in (("session", expected), ("other", expected),
                          ("session", [("other", {"digest": "abc"})]),
                          ("session", [("current", {"digest": "def"})]),
                          ("session", expected + expected)):
        offered = book_projection.BookPublication("session", "current", "retained", prior, {"digest": "abc"})
        assert (offered.take_predecessor(sid, selected) is prior) == (sid == "session" and selected == expected)
        assert offered.take_predecessor("session", expected) is None


@pytest.mark.parametrize("missing", ["checkpoint", "prior", "current"])
def test_retained_decision_reopens_all_inputs_after_publication(storage, tmp_path, monkeypatch, missing):
    f, _, _, _, _, _ = _response_source(
        storage, tmp_path, monkeypatch, ends=(1, 2, 3, 4), source_day=storage.today)
    _policy(storage, tmp_path, monkeypatch)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path, publish_source=True)
    for _ in range(2):
        assert f.service.advance_book_quotes(**owner)
    with storage.database.session() as tx:
        keys = tx.scalars(text("""
            SELECT a.object_key FROM market.book_segments s
            JOIN market.raw_archive_manifests a ON a.id=s.manifest_id ORDER BY s.first_receive_ordinal
        """)).all()
        checkpoint = tx.scalars(text("SELECT object_key FROM market.book_checkpoint_manifests")).one()
    target = f.store.local_path({"checkpoint": checkpoint, "prior": keys[1], "current": keys[2]}[missing])
    held = target.with_suffix(".unavailable")
    publish = f.repo.publish_book_quote_source

    def interrupt(**kwargs):
        result = publish(**kwargs)
        target.rename(held)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "publish_book_quote_source", interrupt)
        try:
            with pytest.raises(FileNotFoundError):
                f.service.advance_book_quotes(**owner)
        finally:
            if held.exists():
                held.rename(target)
    assert _counts(storage) == (4, 3, 2, 2)
    assert f.service.advance_book_quotes(**owner)
    assert _counts(storage) == (4, 3, 3, 3)


def test_retained_historical_duplicate_disables_tail_reuse(storage, tmp_path, monkeypatch):
    f, flow, _, _, _, _ = _response_source(storage, tmp_path, monkeypatch, ends=(1, 2), terminal=False)
    with monkeypatch.context() as patch:
        # Repeat the second provider event in a new transport position.
        patch.setattr(raw, "BASE", flow.start - timedelta(milliseconds=1600))
        _capture(f, tmp_path, [(3, "l2_data", 1, "update", [("bid", "99.98", "9")])], ordinal=2)
        patch.setattr(raw, "BASE", flow.start)
        _capture(f, tmp_path, [(4, "heartbeats", 0, None, [])], ordinal=3, terminal=True)
    _policy(storage, tmp_path, monkeypatch)
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path, publish_source=True)
    for _ in range(2):
        assert f.service.advance_book_quotes(**owner)
    publish = f.repo.publish_book_quote_source
    copied = []

    def observe(**kwargs):
        result = publish(**kwargs)
        copied.append(result.predecessor is not None)
        if len(copied) == 1:
            previous, reducer, _ = result.predecessor
            result.predecessor = previous, reducer, b"changed"
        return result

    monkeypatch.setattr(f.repo, "publish_book_quote_source", observe)
    with pytest.raises(RuntimeError, match="checkpoint_inputs_changed"):
        f.service.advance_book_quotes(**owner)
    assert _counts(storage) == (4, 3, 2, 2)
    assert f.service.advance_book_quotes(**owner)["versions"] == []
    assert f.service.advance_book_quotes(**owner)["versions"] == []
    assert copied == [True, False]
    with storage.database.session() as tx:
        assert tx.scalar(text("""
            SELECT classification FROM market.stream_quality_events
            WHERE session_id=:sid AND receive_ordinal=3 AND classification='duplicate'
        """), {"sid": f.claim.session_id}) == "duplicate"
