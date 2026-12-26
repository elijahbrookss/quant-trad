"""Retained quote qualification. No collector release is available."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
from threading import Barrier

import pytest
from sqlalchemy.exc import DBAPIError
from sqlalchemy import insert, text

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.book_certification import BookDeliveryRange, book_contract
from market_data.contracts import DatasetSeriesRequest
from portal.backend.db.market_data_models import MarketStreamLeaseStateRecord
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
def quotes(storage, tmp_path, monkeypatch, request):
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

    mode = getattr(request, "param", None)
    clocks = (1.2, 1.4, 1.7) if mode == "carry" else (1.2, 2.2, 2.6)
    with monkeypatch.context() as clock:
        for module in (book_projection, collector):
            clock.setattr(module, "datetime", Clock)
        events = (SNAPSHOT, (2, "heartbeats", 0, None, []), (3, *UPDATE[1:]))
        if mode == "empty":
            events = ()
        elif mode == "control":
            events = ((1, "heartbeats", 0, None, []),)
        elif mode == "open":
            events = (SNAPSHOT,)
        for i, event in enumerate(events):
            clock.setattr(raw, "BASE", BASE - timedelta(milliseconds=750*i))
            Clock.at = BASE + timedelta(seconds=clocks[i])
            _capture(f, tmp_path, [event], ordinal=i, terminal=i == len(events)-1 and mode not in ("interrupted", "open"))
    _cold(storage, f.store)
    f.archive = PostgresCanonicalFactArchiveRepository(
        database=storage.database, object_store=f.store, temporary_directory=tmp_path / "stage")
    if events:
        assert _archive_day(f.archive, f.day)["status"] == "partition_verified"
    _placement(monkeypatch, f.day + timedelta(days=1))
    f.scope = dict(definition_id=f.claim.definition_id, session_id=f.claim.session_id, storage_root=tmp_path)
    f.spans = tuple(f.service.certified_book_spans(**f.scope)) if events else ()
    return f


def test_no_quote_authority_for_source_only_session(storage, managed, tmp_path):
    _cold(storage, managed.store)
    with pytest.raises(ValueError, match="retained_contract_required"):
        managed.service.advance_book_quotes(session_id=managed.claim.session_id, storage_root=tmp_path)
    with pytest.raises(ValueError, match="retained_contract_required"):
        managed.service.advance_book_quotes(session_id=managed.claim.session_id, storage_root=tmp_path, publish_source=True)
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


def _bind(storage, f, digit, lease=None):
    # Like the first synthetic binding, create only the isolated input to the
    # quote producer. No retained enrollment or lease issuance is enabled.
    previous = f.claim
    f.claim = replace(previous, session_id="mss_" + digit*32)
    with storage.database.session() as tx:
        if lease is not None:
            f.claim = replace(f.claim, lease_generation=previous.lease_generation + 1)
            tx.execute(insert(MarketStreamLeaseStateRecord.__table__).values(
                **dict(lease, lease_generation=f.claim.lease_generation)))
        tx.execute(text("""
            INSERT INTO market.book_segment_sessions(session_id,definition_id,series_id,source_id,contract,predecessor)
            SELECT :next,definition_id,series_id,source_id,contract,session_id
            FROM market.book_segment_sessions WHERE session_id=:previous
        """), {"next": f.claim.session_id, "previous": previous.session_id})


def _successor(storage, f, tmp_path, monkeypatch, lease=None, event=SNAPSHOT):
    _bind(storage, f, "8", lease)
    f.states = {}
    f.writer = collector._SessionEventWriter(f.repo, f.claim)
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)
    monkeypatch.setattr(raw, "BASE", BASE + timedelta(milliseconds=650))
    _capture(f, tmp_path, [event], terminal=True)
    assert _archive_day(f.archive, f.day + timedelta(days=1))["status"] == "partition_verified"
    _placement(monkeypatch, f.day + timedelta(days=2))
    successor, = f.service.certified_book_spans(**dict(f.scope, session_id=f.claim.session_id))
    return _cut(successor)


@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
def test_successor_waits_for_terminal_quote_including_due_second(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    sid = f.claim.session_id
    origin = _cut(f.spans[-1])
    successor = _successor(storage, f, tmp_path, monkeypatch)

    def prior(n, cut=None):
        return f.service.retain_book_quotes(session_id=sid, storage_root=tmp_path, ordinal=n, decision=cut)

    def advance():
        return f.service.retain_book_quotes(
            session_id=f.claim.session_id, storage_root=tmp_path, ordinal=1, decision=successor)

    with pytest.raises(RuntimeError, match="predecessor_incomplete"):
        advance()
    assert prior(1, origin)["versions"] == []
    with pytest.raises(RuntimeError, match="predecessor_incomplete"):
        advance()
    # The successor source already exists. Only the real later decision can
    # close the earlier session and a stale successor clock cannot precede it.
    ready = replace(origin, computed_at=datetime.now(UTC))
    write = f.repo.ingest_market_state_features
    gate = Barrier(2)

    def pause(**kwargs):
        result = write(**kwargs)
        assert result.inserted_count == 4
        gate.wait(timeout=15)
        gate.wait(timeout=15)
        return result

    with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=1) as pool:
        patch.setattr(f.repo, "ingest_market_state_features", pause)
        future = pool.submit(prior, 2, ready)
        gate.wait(timeout=15)
        try:
            with pytest.raises(RuntimeError, match="predecessor_incomplete"):
                advance()
            with storage.database.session() as tx:
                assert tx.scalar(text("SELECT count(*) FROM market.book_quote_decisions")) == 3
                assert tx.scalar(text("SELECT count(*) FROM market.fact_versions")) == 0
        finally:
            gate.wait(timeout=15)
        previous = future.result(timeout=15)
    with pytest.raises(ValueError, match="continuity_invalid"):
        advance()
    successor = replace(successor, computed_at=datetime.now(UTC))

    def fail(**kwargs):
        assert write(**kwargs).inserted_count == 4
        raise RuntimeError("lost first successor write")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", fail)
        with pytest.raises(RuntimeError, match="lost first successor write"):
            advance()
    with storage.database.session() as tx:
        assert tx.scalar(text("SELECT count(*) FROM market.book_quote_decisions")) == 5
        assert tx.scalar(text("SELECT count(*) FROM market.fact_versions")) == 4
    current = f.service.retain_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path, ordinal=None)
    assert previous["inserted"] == current["inserted"] == 4
    assert prior(2, ready) == previous and advance() == current
    with pytest.raises(ValueError, match="timer_not_due"):
        prior(3, ready)
    with storage.database.session() as tx:
        pin = tx.scalar(text("""
            SELECT evidence FROM market.book_quote_decisions
            WHERE session_id=:sid AND ordinal=1 AND NOT completed
        """), {"sid": f.claim.session_id})
        assert pin["predecessor"] == dict(session=sid, ordinal=2)
        assert pin["prior"] == market_structure._stable_hash(previous)
        ids = previous["versions"] + current["versions"]
        actual = f.reader.read_rows_by_ids(tx, ids)
        assert [actual[key]["revision"] for key in ids] == [1]*4 + [2]*4


def _lease(storage):
    with storage.database.session() as tx:
        return tx.execute(text("SELECT * FROM market.stream_lease_state")).mappings().one()


def _interrupt(f, tmp_path, reducer=None, segment=None, last=None, at=None):
    at = at or datetime.now(UTC)
    evidence, result = book_projection.interrupted_book_boundary(reducer, segment, last, at)
    f.repo.interrupt_book_session(f.claim, at=at, evidence=evidence, result=result, spool_root=tmp_path / "spool")
    return f.repo.book_interruption(session_id=f.claim.session_id)["evidence_hash"]


@pytest.mark.parametrize("quotes", ["interrupted"], indirect=True)
def test_interrupted_empty_session_cannot_hide_unresolved_quote(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    sid = f.claim.session_id
    lease = _lease(storage)

    def prior(n, cut=None):
        return f.service.retain_book_quotes(session_id=sid, storage_root=tmp_path, ordinal=n, decision=cut)

    tail = f.spans[-1]
    segment, _, records, reducer, _, _ = list(f.runtime._managed_recovery_prefix(f.claim, f.store))[-1]
    _interrupt(f, tmp_path, reducer, segment, records[-1])
    closed = list(f.service.certified_book_spans(**f.scope))[-1]
    assert closed.interruption_hash and closed.manifest_id == tail.manifest_id
    empty = {}
    for digit in ("7", "6"):
        _bind(storage, f, digit, lease)
        empty[f.claim.session_id] = _interrupt(f, tmp_path)
    successor = _successor(storage, f, tmp_path, monkeypatch, lease)

    def advance():
        return f.service.retain_book_quotes(
            session_id=f.claim.session_id, storage_root=tmp_path, ordinal=1, decision=successor)

    control = f.spans[1]
    original = prior(1, _cut(control))
    with pytest.raises(RuntimeError, match="predecessor_unresolved"):
        advance()  # Not through the committed source tail.
    prior(2, _cut(tail, control))
    with pytest.raises(RuntimeError, match="predecessor_unresolved"):
        advance()  # Through the source, but not its interruption.
    closure = prior(3, _cut(closed, control))
    assert closure["versions"] == []
    assert advance()["inserted"] == 4
    assert prior(1, _cut(control)) == original
    with storage.database.session() as tx:
        pin = tx.scalar(text("""
            SELECT evidence FROM market.book_quote_decisions WHERE session_id=:sid AND NOT completed
        """), {"sid": f.claim.session_id})
        assert pin["predecessor"] == dict(session=sid, ordinal=3)
        assert pin["prior"] == market_structure._stable_hash(closure)
        assert pin["empty_sessions_hash"] == market_structure._stable_hash(empty)


@pytest.mark.parametrize("quotes", ["control", "empty"], indirect=True)
def test_first_quote_after_control_or_empty_history(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    sid = f.claim.session_id
    lease = None
    if not f.spans:
        lease = _lease(storage)
        empty = {sid: _interrupt(f, tmp_path)}
        _bind(storage, f, "7", lease)
        empty[f.claim.session_id] = _interrupt(f, tmp_path)
    successor = _successor(storage, f, tmp_path, monkeypatch, lease)

    def advance():
        return f.service.retain_book_quotes(
            session_id=f.claim.session_id, storage_root=tmp_path, ordinal=1, decision=successor)

    if f.spans:
        control, = f.spans
        assert not control.states and control.max_commit_seq == 0
        with pytest.raises(RuntimeError, match="predecessor_incomplete"):
            advance()
        receipt = f.service.retain_book_quotes(
            session_id=sid, storage_root=tmp_path, ordinal=1, decision=_cut(control))
        assert receipt["versions"] == []
    result = advance()
    assert result["inserted"] == 4 and advance() == result
    with storage.database.session() as tx:
        pin = tx.scalar(text("""
            SELECT evidence FROM market.book_quote_decisions WHERE session_id=:sid AND NOT completed
        """), {"sid": f.claim.session_id})
        count = tx.scalar(text("SELECT count(*) FROM market.book_quote_decisions"))
        if f.spans:
            assert count == 4
            assert pin["predecessor"] == dict(session=sid, ordinal=1)
            assert pin["prior"] == market_structure._stable_hash(receipt)
        else:
            assert count == 2
            assert "predecessor" not in pin and pin["prior"] is None
            assert pin["empty_sessions_hash"] == market_structure._stable_hash(empty)


@pytest.mark.parametrize("quotes", ["empty"], indirect=True)
def test_quote_head_is_one_visible_cut_including_zero_event_progress(storage, quotes, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos.book_segment_retention import publish_next

    f = quotes
    day = f.day + timedelta(days=1)
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)

    def advance():
        return f.service.advance_book_quotes(session_id=f.claim.session_id, storage_root=tmp_path)

    def publish():
        with storage.database.session() as tx:
            f.archive._lock(tx, day)
            assert publish_next(f.archive, tx, day, None)

    assert advance() is None
    _capture(f, tmp_path, [SNAPSHOT])
    with pytest.raises(RuntimeError, match="source_uncertified"):
        advance()
    publish()
    first, = f.service.certified_book_spans(**f.scope)
    writer = f.service.retain_book_quotes

    def grow(**kwargs):
        cut = kwargs["decision"]
        assert cut.through_manifest_id == first.manifest_id
        assert cut.as_of_commit_seq == first.max_commit_seq
        assert first.known_at <= cut.source_cutoff <= cut.computed_at
        _capture(f, tmp_path, [(2, "heartbeats", 0, None, [])], ordinal=1)
        publish()
        return writer(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(f.service, "retain_book_quotes", grow)
        assert advance()["inserted"] == 4
    assert advance()["versions"] == []
    assert advance() is None
    _, control = f.service.certified_book_spans(**f.scope)
    with storage.database.session() as tx:
        cuts = tx.scalars(text("""
            SELECT evidence->'decision' FROM market.book_quote_decisions WHERE NOT completed ORDER BY ordinal
        """)).all()
    assert [cut["through_manifest_id"] for cut in cuts] == [first.manifest_id, control.manifest_id]
    assert cuts[1]["previous_manifest_id"] == first.manifest_id
    assert cuts[0]["as_of_commit_seq"] == cuts[1]["as_of_commit_seq"]


@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
def test_quote_head_timer_without_source_progress(storage, quotes, tmp_path):
    f = quotes
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    assert f.service.retain_book_quotes(**owner, ordinal=1, decision=_cut(f.spans[-1]))["versions"] == []
    assert f.service.advance_book_quotes(**owner)["inserted"] == 4
    assert f.service.advance_book_quotes(**owner) is None


@pytest.mark.parametrize("quotes", ["interrupted"], indirect=True)
def test_quote_head_restarts_before_later_committed_interruption(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    segment, _, records, reducer, _, _ = list(f.runtime._managed_recovery_prefix(f.claim, f.store))[-1]
    assert f.service.advance_book_quotes(**owner)["inserted"] == 4
    assert f.service.advance_book_quotes(**owner)["versions"] == []
    detected = datetime.now(UTC)
    write = f.repo.ingest_market_state_features

    def fail(**kwargs):
        assert write(**kwargs).inserted_count == 4
        raise RuntimeError("stop before completion")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", fail)
        with pytest.raises(RuntimeError, match="stop before completion"):
            f.service.advance_book_quotes(**owner)
    marker = _interrupt(f, tmp_path, reducer, segment, records[-1], at=detected)
    start = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=3)[2][3, False]
    cut = BookDeliveryRange.from_bounds(start["decision"])
    assert detected <= cut.source_cutoff and cut.interruption_hash is None
    with pytest.raises(RuntimeError, match="interruption_changed"):
        list(f.service.certified_book_spans(**f.scope, delivery=cut))
    with pytest.raises(RuntimeError, match="interruption_changed"):
        changed = replace(cut, computed_at=cut.computed_at+timedelta(microseconds=1))
        list(f.service.certified_book_spans(**f.scope, delivery=changed, _quote_retry=3))
    prior = f.service.advance_book_quotes(**owner)
    assert prior["inserted"] == 4
    assert f.service.advance_book_quotes(**owner)["versions"] == []
    assert f.service.advance_book_quotes(**owner) is None
    _, _, rows = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=4)
    assert rows[3, False] == start and rows[3, True] == prior
    assert rows[4, False]["decision"]["interruption_hash"] == marker


def test_quote_head_zero_event_successor_keeps_prior_commit_boundary(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    prior = f.claim.session_id
    control = _successor(storage, f, tmp_path, monkeypatch, event=(1, "heartbeats", 0, None, []))
    assert control.as_of_commit_seq == 0
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    with pytest.raises(RuntimeError, match="predecessor_incomplete"):
        f.service.advance_book_quotes(**owner)
    previous = dict(session_id=prior, storage_root=tmp_path)
    assert f.service.advance_book_quotes(**previous)["inserted"] == 4
    assert f.service.advance_book_quotes(**previous)["versions"] == []
    with pytest.raises(RuntimeError, match="predecessor_unresolved"):
        f.service.advance_book_quotes(**owner)
    assert f.service.advance_book_quotes(**previous)["inserted"] == 4
    assert f.service.advance_book_quotes(**owner)["versions"] == []
    assert f.service.advance_book_quotes(**owner) is None
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=1)[2][1, False]
    assert pin["decision"]["as_of_commit_seq"] == f.spans[-1].max_commit_seq > 0


@pytest.mark.parametrize("quotes", ["open"], indirect=True)
def test_due_timer_uses_its_own_cut_while_next_spool_waits(storage, quotes, tmp_path, monkeypatch):
    from portal.backend.service.storage.repos.book_segment_retention import publish_next

    f = quotes
    owner = dict(session_id=f.claim.session_id, storage_root=tmp_path)
    initial = _cut(f.spans[0])
    assert f.service.retain_book_quotes(**owner, ordinal=1, decision=initial)["versions"] == []
    monkeypatch.setattr(book_segments, "current_fact_storage_day", market_data.current_fact_storage_day)
    _capture(f, tmp_path, [UPDATE], ordinal=1, terminal=True)
    timer = f.service.advance_book_quotes(**owner, publish_source=True)
    assert timer["inserted"] == 4 and "response_count" not in timer
    with pytest.raises(RuntimeError, match="source_uncertified"):
        f.service.advance_book_quotes(**owner)
    pin = f.repo.book_quote_context(session_id=f.claim.session_id, ordinal=2)[2][2, False]
    assert pin["decision"]["through_manifest_id"] == initial.through_manifest_id
    assert pin["decision"]["source_cutoff"] == initial.source_cutoff.isoformat()
    day = f.day + timedelta(days=1)
    with storage.database.session() as tx:
        f.archive._lock(tx, day)
        assert publish_next(f.archive, tx, day, None)
    assert f.service.advance_book_quotes(**owner)["inserted"] == 4
    assert f.service.advance_book_quotes(**owner) is None
