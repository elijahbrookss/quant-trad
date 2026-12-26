"""Retained quote qualification. No collector release is available."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
from threading import Barrier

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy import text

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.book_certification import book_contract
from market_data.contracts import DatasetSeriesRequest
from portal.backend.service.market import book_projection, continuous_stream_collector as collector, market_structure_service
from portal.backend.service.storage.repos import book_segments, market_data, market_structure
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data import test_continuous_l2_prefix_recovery_db as raw
from tests.test_market_data.test_book_delivery_range_db import _cut
from tests.test_market_data.test_book_handoff_db import _cold, _enroll, _review
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_reclamation_db import _physical
from tests.test_market_data.test_fact_storage_tiers_db import BASE, _placement, storage
from tests.test_market_data.test_source_only_book_db import _capture, managed, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


@pytest.fixture
def quotes(storage, tmp_path, monkeypatch):
    f = _enroll(storage, monkeypatch)
    prior = f.repo.claim_stream(definition_id=f.definition["id"], owner_id="isolated",
                                lease_seconds=600, bounded=True)
    review = replace(_review(prior, f.definition["control_generation"]), delivery="retained")
    assert not review.releases(prior)
    with pytest.raises(ValueError, match="retained_delivery_unavailable"):
        review.require_producer()
    # Construct a new synthetic owner directly in this disposable database.
    # No existing managed binding, enrollment code or activation guard changes.
    f.claim = replace(prior, segmented_book=True, session_id="mss_"+"9"*32,
                      definition_generation=prior.definition_generation+1,
                      config=review.successor_config(prior.config))
    with storage.database.session() as tx:
        tx.execute(text("""
            UPDATE market.stream_definitions SET generation=:generation,config=CAST(:config AS jsonb)
            WHERE id=:definition
        """), dict(definition=prior.definition_id, generation=f.claim.definition_generation,
                   config=json.dumps(f.claim.config)))
        tx.execute(text("""
            INSERT INTO market.book_segment_sessions(session_id,definition_id,series_id,source_id,contract)
            VALUES(:session,:definition,:series,:source,CAST(:contract AS jsonb))
        """), dict(session=f.claim.session_id, definition=prior.definition_id, series=prior.series_id,
                   source=prior.source_id, contract=json.dumps(book_contract(f.claim))))
    f.writer = collector._SessionEventWriter(f.repo, f.claim)
    f.store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    f.reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store, read_cache_factory=lambda: None)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    for module in (market_data, market_structure):
        monkeypatch.setattr(module, "canonical_fact_storage_repository", f.reader)
    monkeypatch.setattr(market_structure, "market_data_repo", storage.repo)
    f.day = storage.today - timedelta(days=16)
    _placement(monkeypatch, f.day)
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls.at

    with monkeypatch.context() as clock:
        for module in (book_projection, collector):
            clock.setattr(module, "datetime", Clock)
        for i, event in enumerate((SNAPSHOT, (2, "heartbeats", 0, None, []), (3, *UPDATE[1:]))):
            clock.setattr(raw, "BASE", BASE - timedelta(milliseconds=750*i))
            Clock.at = BASE + timedelta(seconds=(1.2, 2.2, 2.6)[i])
            _capture(f, tmp_path, [event], ordinal=i, terminal=i == 2)
    _cold(storage, f.store)
    f.archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=f.store, temporary_directory=tmp_path / "stage")
    assert _archive_day(f.archive, f.day)["status"] == "partition_verified"
    _placement(monkeypatch, f.day + timedelta(days=1))
    f.scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    f.spans = tuple(f.service.certified_book_spans(**f.scope))
    return f


def test_no_quote_authority_for_source_only_session(storage, managed, tmp_path):
    _cold(storage, managed.store)
    with pytest.raises(ValueError, match="retained_contract_required"):
        managed.service.retain_book_quotes(session_id=managed.claim.session_id, ordinal=1, storage_root=tmp_path)


def test_quote_timer_correction_retry(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    first, control, changed = f.spans

    def submit(n, cut=None):
        return f.service.retain_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path,
                                             ordinal=n, decision=cut)

    def race(n, cuts):
        commit = f.repo._commit_book_quote
        barrier = Barrier(2)

        def pause(**kwargs):
            barrier.wait(timeout=15)
            return commit(**kwargs)

        def attempt(cut):
            try:
                return submit(n, cut)
            except RuntimeError as exc:
                assert str(exc) == "market_book_quote_claim_changed"
                return None

        with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=2) as pool:
            patch.setattr(f.repo, "_commit_book_quote", pause)
            return list(pool.map(attempt, cuts))

    early = _cut(first)
    with pytest.raises(RuntimeError, match="uncertified_or_future"):
        submit(1, replace(early, computed_at=datetime.now(UTC)+timedelta(days=1)))
    with monkeypatch.context() as patch:
        patch.setattr("market_data.book_segments.MAX_EVENTS", 1)
        with pytest.raises(ValueError, match="quote_limit"):
            submit(1, _cut(changed))
    alternate = replace(early, computed_at=early.computed_at+timedelta(microseconds=1))
    results = race(1, [early, alternate])
    assert results.count(None) == 1
    assert submit(1)["versions"] == []
    ready = replace(early, computed_at=BASE.replace(microsecond=0) + timedelta(seconds=2))
    with pytest.raises(ValueError, match="timer_not_due"):
        submit(2, replace(ready, computed_at=ready.computed_at-timedelta(microseconds=1)))
    with pytest.raises(ValueError, match="carry_invalid"):
        submit(2, _cut(changed, control))

    write = f.repo.ingest_market_state_features

    def crash(**options):
        assert write(**options).inserted_count == 4
        raise RuntimeError("interrupted before receipt")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", crash)
        with pytest.raises(RuntimeError, match="interrupted before receipt"):
            submit(2, ready)
    with storage.database.session() as tx:
        assert tx.scalar(text("SELECT count(*) FROM market.fact_versions")) == 0
        assert tx.scalar(text("SELECT count(*) FROM market.book_quote_decisions")) == 3
    with pytest.raises(RuntimeError, match="claim_changed"):
        submit(2, replace(ready, computed_at=ready.computed_at+timedelta(microseconds=1)))
    with pytest.raises(RuntimeError, match="predecessor_incomplete"):
        submit(3, _cut(control, first))

    project = market_structure_service.retained_book_features

    def altered(*args, **kwargs):
        bbo, depth = project(*args, **kwargs)
        if change is None:
            return bbo, tuple(reversed(depth))
        prior = (bbo, depth)[change][0]
        changed_clock = replace(prior, known_at=prior.known_at+timedelta(microseconds=1))
        assert prior.material_hash == changed_clock.material_hash
        if change == 0:
            return (changed_clock,), depth
        return bbo, (changed_clock, *depth[1:])

    # A changed canonical availability must fail before publication even when
    # the typed values match. Reordering the same depth candidates is benign.
    with monkeypatch.context() as patch:
        patch.setattr(market_structure_service, "retained_book_features", altered)
        for change in (0, 1):
            with pytest.raises(RuntimeError, match="claim_changed"):
                submit(None)
        change = None
        a, twin = race(None, [None, None])
    assert a == twin and a["inserted"] == len(a["versions"]) == 4
    series = [f.claim.config[k] for k in ("bbo_series_id", "depth_series_id")]
    requests = [DatasetSeriesRequest(s, BASE, BASE+timedelta(seconds=4)) for s in series]
    frozen = storage.repo.freeze_dataset(requests)

    def reopen():
        return {r.fact_version_id for key in series for r in storage.repo.read_dataset_fact_revisions(
            dataset_id=frozen.dataset_id, series_id=key)}

    assert reopen() == set(a["versions"])
    with pytest.raises(ValueError, match="source_skipped"):
        submit(3, _cut(changed, control))
    assert submit(3, _cut(control, first))["versions"] == []
    b = submit(4, _cut(changed, control))
    assert b["inserted"] == len(b["versions"]) == 4
    assert submit(2, ready) == a and submit(None) == b

    def exact():
        ids = a["versions"] + b["versions"]
        with storage.database.session() as tx:
            rows = f.reader.read_rows_by_ids(tx, ids)
            assert len(rows) == 8
            assert [rows[key]["revision"] for key in ids] == [1]*4+[2]*4
            for group in (a, b):
                # Input order for depth bands need not equal writer key order.
                keys = [(rows[k]["fact_type"], rows[k]["series_id"], rows[k]["observation_time"],
                         rows[k]["observation_key"]) for k in group["versions"]]
                assert keys == sorted(keys)
                ordinal = 2 if group == a else 4
                commitment = tx.scalar(text("""
                    SELECT evidence->>'candidates' FROM market.book_quote_decisions
                    WHERE session_id=:sid AND ordinal=:ordinal AND NOT completed
                """), {"sid": f.claim.session_id, "ordinal": ordinal})
                assert commitment == market_structure._stable_hash({"rows": [
                    [rows[k]["fact_type"], rows[k]["series_id"], rows[k]["observation_time"].astimezone(UTC).isoformat(),
                     rows[k]["observation_key"], rows[k]["row_hash"]]
                    for k in group["versions"]
                ]})
            assert tx.scalar(text("SELECT count(*) FROM market.book_quote_decisions")) == 8
        return {k: {name: value for name, value in r.items() if name != "storage_day"}
                for k, r in rows.items()}

    original = exact()
    with storage.database.session() as tx:
        assert tx.scalar(text("SELECT count(*) FROM market.fact_versions")) == 8
    with pytest.raises(DBAPIError), storage.database.session() as tx:
        tx.execute(text("UPDATE market.book_quote_decisions SET evidence='{}' WHERE ordinal=2"))
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=f.archive, enabled=True)
    assert reclaim.reclaim_partition(f.day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"
    output_day = f.day + timedelta(days=1)
    assert _archive_day(f.archive, output_day)["status"] == "partition_verified"
    for _ in range(8):
        if (result := reclaim.reclaim_partition(
                output_day, eligible_before=storage.today, execute=True))["status"] != "cold_page_admitted":
            break
    assert result["status"] == "partition_reclaimed"
    assert _physical(storage, output_day)["relation"] is None
    assert submit(2, ready) == a and submit(4) == b
    assert exact() == original and reopen() == set(a["versions"])
