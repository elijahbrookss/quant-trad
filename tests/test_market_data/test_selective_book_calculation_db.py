"""Calculate a new band against real certified segments without polluting Fact history."""
from datetime import UTC, datetime, timedelta
import json

import pytest
from sqlalchemy import text

from market_data.book_calculation import BOOK_CALCULATION
from market_data.market_state import MarketStateValuationContract
from portal.backend.service.market.frozen_dataset_service import (
    prepare_book_calculation, read_frozen_book_calculation,
)
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_source_only_book_db import _capture, managed

pytestmark = pytest.mark.db


def _request(f, root, *, cutoff, commit, seconds=3):
    start = BASE.replace(microsecond=0)
    return dict(
        market_structure=f.service, definition_id=f.claim.definition_id, session_id=f.claim.session_id,
        series_id=f.claim.series_id, storage_root=root, cutoff=cutoff, as_of_commit_seq=commit,
        start=start, end=start + timedelta(seconds=seconds), calculation=BOOK_CALCULATION,
        contract=MarketStateValuationContract(
            product_definition_version_id="segments.product.v1", provider_size_unit="base",
            base_currency="BTC", quote_currency="USD",
        ), bands_bps=(5, 15, 25),
    )


SNAPSHOT = (1, "l2_data", 0, "snapshot", [
    ("bid", "99", "10"), ("bid", "99.9", "3"), ("bid", "99.99", "1"),
    ("offer", "100.01", "2"), ("offer", "100.1", "5"), ("offer", "101", "11"),
])


def test_research_on_managed_session_reuses_original_cut(storage, managed, tmp_path):
    f = managed
    _capture(f, tmp_path, [SNAPSHOT, (2, "l2_data", 1, "update", [("bid", "99.9", "6")])])
    with storage.database.session() as session:
        ceiling = session.scalar(text("SELECT fact_high_water_commit_seq FROM market.book_operational_rollups"))
    request = _request(f, tmp_path, cutoff=datetime.now(UTC), commit=ceiling)
    before = prepare_book_calculation(**request)
    _capture(f, tmp_path, [(3, "heartbeats", 2, None, [])], ordinal=1, terminal=True)
    replay = prepare_book_calculation(**request)
    assert before["binding"]["calculation_hash"] == replay["binding"]["calculation_hash"]
    data = read_frozen_book_calculation(
        json.loads(json.dumps(before["binding"])), expected_binding_hash=before["binding_hash"],
    )
    assert len(data["certified_sources"]) == 1
    assert [sample["depth"][1]["values"]["bid_quantity"] for sample in data["samples"]] == ["4", "7"]
    assert data["samples"][0]["depth"][0]["values"]["bid_quantity"] == "1"
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.fact_identities")) == 0


def test_late_window_hydrates_verified_checkpoint_and_honors_interruption(storage, managed, tmp_path, monkeypatch):
    from portal.backend.service.market import book_projection

    f = managed
    _capture(f, tmp_path, [SNAPSHOT, (2, "l2_data", 1, "update", [("bid", "99.9", "6")])])
    _capture(f, tmp_path, [(3, "l2_data", 2, "update", [("bid", "99.9", "8")])], ordinal=1)
    with storage.database.session() as session:
        ceiling = session.scalar(text("SELECT fact_high_water_commit_seq FROM market.book_operational_rollups"))
        day = session.scalar(text("SELECT min(storage_day) FROM market.book_segments"))
    req = _request(f, tmp_path, cutoff=datetime.now(UTC), commit=ceiling, seconds=4)
    req["start"] += timedelta(seconds=3)
    uncached = prepare_book_calculation(**req)
    f.repo.release(f.claim)
    f.runtime._close_interrupted_book(
        definition_id=f.claim.definition_id, owner_id="resume", spool_root=tmp_path / "spool", object_store=f.store,
    )
    for _ in range(2):
        with storage.database.session() as session:
            assert book_projection.certify_next_book_segment(session, store=f.store, day=day)
    def unexpected_full_scan(*args, **kwargs):
        pytest.fail("certified window replayed entire raw session")
    monkeypatch.setattr(book_projection, "certified_projections", unexpected_full_scan)
    replay = prepare_book_calculation(**req)
    assert replay["binding"]["calculation_hash"] == uncached["binding"]["calculation_hash"]
    output = replay["binding"]["calculation"]
    assert len(output["certified_sources"]) == 1
    assert output["certified_sources"][0]["first"] == 3
    assert output["samples"][0]["depth"][1]["values"]["bid_quantity"] == "9"
    req["cutoff"] = datetime.now(UTC)
    changed = prepare_book_calculation(**req)["binding"]["calculation"]
    assert changed["certified_sources"][0]["interruption_hash"]
    assert not changed["samples"]
    assert changed["quality"]["excluded_seconds"][0]["status"] == "validity_boundary"


def test_requested_source_publication_resumes_at_first_unverified_input(storage, managed, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos import book_segment_retention
    from tests.test_market_data.test_mixed_book_retirement_db import _prepare_day
    from tests.test_market_data.test_retained_step_db import _counts, _policy

    def capture(f, root):
        _capture(f, root, [SNAPSHOT])
        _capture(f, root, [(2, "l2_data", 1, "update", [("bid", "99.9", "6")])], ordinal=1)

    f = managed
    *_, scope = _prepare_day(storage, f, tmp_path, monkeypatch, False, capture=capture, day=storage.today)
    _policy(storage, tmp_path, monkeypatch)
    with storage.database.session() as session:
        commit = session.scalar(text("SELECT fact_high_water_commit_seq FROM market.book_operational_rollups"))
    req = _request(f, tmp_path, cutoff=datetime.now(UTC), commit=commit)
    cut = dict(**scope, cutoff=req["cutoff"], as_of_commit_seq=commit)
    prepare = f.repo.publish_book_calculation_inputs
    original = prepare_book_calculation(**req)["binding"]["calculation_hash"]
    assert _counts(storage) == (2, 0, 0, 0)
    with pytest.raises(ValueError, match="source_only_required"):
        prepare(**(cut | {"definition_id": "another"}), max_segments=1)
    with pytest.raises(ValueError, match="cut_invalid"):
        prepare(**cut, max_segments=0)
    with pytest.raises(ValueError, match="target_required"):
        book_segment_retention.publish_book_input(storage.database, storage_root=tmp_path,
                                                  day=storage.today, publication=None)

    assert prepare(**cut, max_segments=1) == 1
    assert _counts(storage) == (2, 1, 0, 0)
    publish = book_segment_retention.publish_book_input

    def competing_publisher(*args, **kwargs):
        assert publish(*args, **kwargs)
        return publish(*args, **kwargs)

    with monkeypatch.context() as other:
        other.setattr(book_segment_retention, "publish_book_input", competing_publisher)
        assert prepare(**cut, max_segments=2) == 0
    assert _counts(storage) == (2, 2, 0, 0)

    # Later zero-event inputs do not advance the commit ceiling. Certify the
    # first past the availability cutoff, leaving the following closure pending.
    _capture(f, tmp_path, [(3, "heartbeats", 0, None, [])], ordinal=2)
    _capture(f, tmp_path, [(4, "heartbeats", 1, None, [])], ordinal=3, terminal=True)
    assert prepare(**cut, max_segments=2) == 1
    assert prepare(**cut, max_segments=2) == 0
    assert _counts(storage) == (4, 3, 0, 0)
    assert prepare_book_calculation(**req)["binding"]["calculation_hash"] == original
    assert prepare(**(cut | {"cutoff": datetime.now(UTC)}), max_segments=2) == 1
    assert _counts(storage) == (4, 4, 0, 0)
