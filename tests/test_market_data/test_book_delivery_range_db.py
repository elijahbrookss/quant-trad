"""Replay pinned inputs with the real source verifier. Retained enrollment stays closed."""

from dataclasses import replace

import pytest
from sqlalchemy import text

from market_data.book_certification import BookDeliveryRange
from portal.backend.service.market import book_projection
from tests.test_market_data.test_fact_storage_tiers_db import storage
from tests.test_market_data.test_source_only_book_db import _capture, managed, SNAPSHOT, UPDATE


pytestmark = pytest.mark.db


def _certify(storage, f):
    with storage.database.session() as session:
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
        while book_projection.certify_next_book_segment(session, store=f.store, day=day):
            pass


def _cut(end, after=None):
    return BookDeliveryRange(
        previous_manifest_id=after.manifest_id if after else None,
        previous_prefix_hash=after.prefix_hash if after else None,
        through_manifest_id=end.manifest_id, through_prefix_hash=end.prefix_hash,
        as_of_commit_seq=end.max_commit_seq, computed_at=end.interrupted_at or end.known_at,
        source_cutoff=end.interrupted_at or end.known_at,
        interruption_hash=end.interruption_hash,
    )


def test_delivery_replays_exact_control_edges_and_ignores_later_growth(storage, managed, tmp_path, monkeypatch):
    f = managed
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)

    def read(delivery):
        return list(f.service.certified_book_spans(**scope, delivery=delivery))

    _capture(f, tmp_path, [SNAPSHOT])
    _capture(f, tmp_path, [(2, "heartbeats", 0, None, [])], ordinal=1)
    _certify(storage, f)
    first, control = f.service.certified_book_spans(**scope)
    assert control.states == control.closures == ()
    assert control.max_commit_seq == first.max_commit_seq > 0
    old_cut = _cut(control)
    assert read(_cut(control, first)) == [control]
    _capture(f, tmp_path, [(3, *UPDATE[1:])], ordinal=2)
    _, _, latest = f.service.certified_book_spans(**scope)
    assert latest.states
    assert read(old_cut) == [first, control]
    with pytest.raises(RuntimeError, match="receipt_changed"):
        read(_cut(latest))
    _certify(storage, f)
    assert read(old_cut) == [first, control]
    partial = _cut(latest, first)
    assert read(partial) == [control, latest]
    for changed in (
        dict(previous_manifest_id="missing"), dict(previous_prefix_hash="0" * 64),
        dict(through_manifest_id="missing"), dict(through_prefix_hash="0" * 64),
        dict(through_manifest_id=control.manifest_id), dict(as_of_commit_seq=first.max_commit_seq),
        dict(source_cutoff=first.known_at),
    ):
        with pytest.raises(RuntimeError, match="market_book_delivery_"):
            read(replace(partial, **changed))
    with pytest.raises(ValueError, match="window_conflict"):
        list(f.service.certified_book_spans(**scope, delivery=partial, window={}))

    verify = book_projection._verify_segment

    def fail_tail(scope, manifest_id, **kwargs):
        if manifest_id == latest.manifest_id:
            raise RuntimeError("interrupted verification")
        return verify(scope, manifest_id, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(book_projection, "_verify_segment", fail_tail)
        with pytest.raises(RuntimeError, match="interrupted verification"):
            read(partial)
    assert read(partial) == [control, latest]


def test_visible_interruption_is_pinned_and_future_marker_does_not_rewrite_prior_decision(
    storage, managed, tmp_path,
):
    f = managed
    scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    _capture(f, tmp_path, [SNAPSHOT, UPDATE])
    _certify(storage, f)
    before, = f.service.certified_book_spans(**scope)
    f.repo.release(f.claim)
    f.runtime._close_interrupted_book(
        definition_id=f.claim.definition_id, owner_id="resume",
        spool_root=tmp_path / "spool", object_store=f.store,
    )
    after, = f.service.certified_book_spans(**scope)
    assert after.interruption and after.interruption_hash
    for span in (before, after, before, after):
        assert list(f.service.certified_book_spans(**scope, delivery=_cut(span))) == [span]
    # Computing later with an earlier captured cut must still exclude the marker.
    earlier = replace(_cut(before), computed_at=after.interrupted_at)
    assert list(f.service.certified_book_spans(**scope, delivery=earlier)) == [before]
    for changed in (dict(interruption_hash=None), dict(interruption_hash="0" * 64),
                    dict(source_cutoff=before.known_at)):
        with pytest.raises(RuntimeError, match="interruption_changed"):
            list(f.service.certified_book_spans(**scope, delivery=replace(_cut(after), **changed)))
