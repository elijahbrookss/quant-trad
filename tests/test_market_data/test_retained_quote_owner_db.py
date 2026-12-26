"""Restart one retained stream definition using the existing immutable session chain."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from types import SimpleNamespace

import pytest
from sqlalchemy import text
from sqlalchemy.exc import MultipleResultsFound

from portal.backend.service.market.book_projection import VERIFIER_VERSION
from portal.backend.service.market.market_structure_service import MarketStructureService
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from tests.test_market_data.test_book_quote_decision_db import (
    _bind, _cut, _interrupt, _lease, _successor, quotes,
)
from tests.test_market_data.test_fact_storage_tiers_db import storage

pytestmark = pytest.mark.db


def _step(f, root):
    # No former session ID or volatile progress survives the simulated restart.
    return MarketStructureService(repository=f.repo).advance_book_quotes(
        definition_id=f.claim.definition_id, storage_root=root)


def _receipts(storage):
    with storage.database.session() as tx:
        return {(s, n): result for s, n, result in tx.execute(text("""
            SELECT session_id, ordinal, evidence FROM market.book_quote_decisions WHERE completed
        """))}


def test_unstarted_sources_drain_in_order_behind_new_empty_owner(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    old = f.claim.session_id
    _successor(storage, f, tmp_path, monkeypatch)
    second = f.claim.session_id
    _bind(storage, f, "6")
    expected = {}
    for position in ((old, 1), (old, 2), (old, 3), (second, 1)):
        expected[position] = _step(f, tmp_path)
        assert _receipts(storage) == expected
    assert _step(f, tmp_path) is None


@pytest.mark.parametrize("quotes", ["carry"], indirect=True)
def test_definition_resumes_earlier_timer_before_successor(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    old = f.claim.session_id
    origin = _cut(f.spans[-1])
    _successor(storage, f, tmp_path, monkeypatch)
    early = f.service.retain_book_quotes(session_id=old, storage_root=tmp_path, ordinal=1, decision=origin)
    assert not early["versions"]
    timer = _step(f, tmp_path)
    assert timer["inserted"] == 4 and _receipts(storage) == {(old, 1): early, (old, 2): timer}
    following = _step(f, tmp_path)
    assert following["inserted"] == 4
    assert _receipts(storage) == {(old, 1): early, (old, 2): timer, (f.claim.session_id, 1): following}
    assert _step(f, tmp_path) is None


@pytest.mark.parametrize("quotes", ["interrupted"], indirect=True)
def test_restart_resumes_reserved_tail_then_marker_across_empty_sessions_and_cold_source(
    storage, quotes, tmp_path, monkeypatch,
):
    f = quotes
    old = f.claim.session_id
    lease = _lease(storage)
    assert _step(f, tmp_path)["inserted"] == 4
    assert _step(f, tmp_path)["versions"] == []
    write = f.repo.ingest_market_state_features

    def lose(**kwargs):
        assert write(**kwargs).inserted_count == 4
        raise RuntimeError("simulated lost completion")

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "ingest_market_state_features", lose)
        with pytest.raises(RuntimeError, match="lost completion"):
            _step(f, tmp_path)
    pin = f.repo.book_quote_context(session_id=old, ordinal=3)[2][3, False]
    segment, _, records, reducer, _, _ = list(f.runtime._managed_recovery_prefix(f.claim, f.store))[-1]
    marker = _interrupt(f, tmp_path, reducer, segment, records[-1])
    for digit in ("7", "6"):
        _bind(storage, f, digit, lease)
        _interrupt(f, tmp_path)
    _successor(storage, f, tmp_path, monkeypatch, lease)
    reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=f.archive, enabled=True)
    assert reclaim.reclaim_partition(f.day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"

    prior = _step(f, tmp_path)
    assert prior["inserted"] == 4
    assert f.repo.book_quote_context(session_id=old, ordinal=3)[2][3, False] == pin
    assert _receipts(storage)[old, 3] == prior
    assert not any(s != old for s, _ in _receipts(storage))
    assert _step(f, tmp_path)["versions"] == []
    assert f.repo.book_quote_context(session_id=old, ordinal=4)[2][4, False]["decision"]["interruption_hash"] == marker
    successor = _step(f, tmp_path)
    assert successor["inserted"] == 4
    assert _receipts(storage)[f.claim.session_id, 1] == successor
    assert _step(f, tmp_path) is None


@pytest.mark.parametrize("quotes", ["control"], indirect=True)
def test_restart_racing_first_owner_never_claims_successor_early(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    old = f.claim.session_id
    _successor(storage, f, tmp_path, monkeypatch)
    gate = Barrier(2)
    write = f.repo.ingest_market_state_features

    def block(**kwargs):
        result = write(**kwargs)
        gate.wait(timeout=15)
        gate.wait(timeout=15)
        return result

    with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=2) as pool:
        patch.setattr(f.repo, "ingest_market_state_features", block)
        first = pool.submit(_step, f, tmp_path)
        gate.wait(timeout=15)
        try:
            committing = Event()
            commit = f.repo._commit_book_quote

            def observe(**kwargs):
                assert kwargs["pin"]["session"] == old
                committing.set()
                return commit(**kwargs)

            patch.setattr(f.repo, "_commit_book_quote", observe)
            second = pool.submit(_step, f, tmp_path)
            assert committing.wait(10)
            assert not _receipts(storage)
        finally:
            gate.wait(timeout=15)
        original = first.result(timeout=15)
        assert second.result(timeout=15) == original
    assert _receipts(storage) == {(old, 1): original}
    assert not original["versions"]
    assert _step(f, tmp_path)["inserted"] == 4


@pytest.mark.parametrize("quotes", ["empty"], indirect=True)
def test_unknown_ambiguous_and_open_empty_binding_fail_closed(storage, quotes, tmp_path):
    f = quotes
    assert _step(f, tmp_path) is None
    with pytest.raises(ValueError, match="owner_required"):
        f.service.advance_book_quotes(**f.scope)
    with pytest.raises(ValueError, match="retained_contract_required"):
        f.service.advance_book_quotes(definition_id="unknown", storage_root=tmp_path)
    _bind(storage, f, "7")  # invalid successor after a source with no interruption or terminal
    with pytest.raises(RuntimeError, match="predecessor_open"):
        _step(f, tmp_path)
    assert not _receipts(storage)


@pytest.mark.parametrize("quotes", ["open"], indirect=True)
def test_illegal_successor_never_closes_admitted_source(storage, quotes, tmp_path):
    f = quotes
    old = f.claim.session_id
    _bind(storage, f, "7")  # simulate a malformed binding with an unclosed predecessor
    prior = _step(f, tmp_path)
    assert prior["inserted"] == 4
    with pytest.raises(RuntimeError, match="predecessor_open"):
        _step(f, tmp_path)
    assert _receipts(storage) == {(old, 1): prior}


@pytest.mark.parametrize("quotes", ["empty"], indirect=True)
def test_definition_rejects_missing_cycles_and_multiple_tails(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    sid = f.claim.session_id
    head = f.repo.book_quote_head(session_id=sid, verifier=VERIFIER_VERSION)
    other = "mss_" + "7" * 32

    def broken(session_id, **kwargs):
        # Simulate a corrupt read that the qualified binding constraints disallow.
        values = dict(head._mapping, session_id=session_id,
                      predecessor=other if session_id == sid else sid, interruption="a" * 64)
        return SimpleNamespace(**values)

    with monkeypatch.context() as patch:
        patch.setattr(f.repo, "book_quote_head", broken)
        with pytest.raises(RuntimeError, match="binding_changed"):
            _step(f, tmp_path)
    read = f.repo.book_quote_head
    with monkeypatch.context() as patch:
        def missing(session_id, **kwargs):
            if session_id == sid:
                return SimpleNamespace(**dict(head._mapping, predecessor=other))
            return read(session_id=session_id, **kwargs)

        patch.setattr(f.repo, "book_quote_head", missing)
        with pytest.raises(ValueError, match="retained_contract_required"):
            _step(f, tmp_path)

    with storage.database.session() as tx:
        tx.execute(text("""
            INSERT INTO market.book_segment_sessions(session_id,definition_id,series_id,source_id,contract,predecessor)
            SELECT :other,definition_id,series_id,source_id,contract,'missing'
            FROM market.book_segment_sessions WHERE session_id=:sid
        """), {"other": other, "sid": sid})
    with pytest.raises(MultipleResultsFound):
        _step(f, tmp_path)
    assert not _receipts(storage)


@pytest.mark.parametrize("quotes", ["control"], indirect=True)
def test_wrong_bound_stream_prevents_prior_work(storage, quotes, tmp_path):
    f = quotes
    with storage.database.session() as tx:
        tx.execute(text("""
            INSERT INTO market.book_segment_sessions(session_id,definition_id,series_id,source_id,contract,predecessor)
            SELECT :other,definition_id,series_id,source_id,contract || '{"definition_id":"other"}'::jsonb,session_id
            FROM market.book_segment_sessions WHERE session_id=:sid
        """), {"other": "mss_" + "7" * 32, "sid": f.claim.session_id})
    with pytest.raises(RuntimeError, match="binding_changed"):
        _step(f, tmp_path)
    assert not _receipts(storage)


@pytest.mark.parametrize("quotes", ["control"], indirect=True)
def test_orphan_receipt_prevents_first_successor_after_restart(storage, quotes, tmp_path, monkeypatch):
    f = quotes
    old = f.claim.session_id
    _step(f, tmp_path)
    _successor(storage, f, tmp_path, monkeypatch)
    with storage.database.session() as tx:
        tx.execute(text("""
            INSERT INTO market.book_quote_decisions(session_id,ordinal,completed,manifest_id,evidence)
            SELECT session_id,2,true,manifest_id,evidence FROM market.book_quote_decisions
            WHERE session_id=:sid AND completed
        """), {"sid": old})
    with pytest.raises(RuntimeError, match="receipt_changed"):
        _step(f, tmp_path)
    assert set(_receipts(storage)) == {(old, 1), (old, 2)}


def test_definition_can_publish_only_one_missing_input(storage, tmp_path, monkeypatch):
    from tests.test_market_data.test_retained_response_db import _response_source
    from tests.test_market_data.test_retained_step_db import _counts, _policy

    f, *_ = _response_source(storage, tmp_path, monkeypatch, ends=(1, 4), source_day=storage.today)
    with pytest.raises(RuntimeError, match="source_uncertified"):
        _step(f, tmp_path)
    assert _counts(storage) == (2, 0, 0, 0)
    _policy(storage, tmp_path, monkeypatch)
    assert f.service.advance_book_quotes(definition_id=f.claim.definition_id, storage_root=tmp_path,
                                         publish_source=True) is not None
    assert _counts(storage) == (2, 1, 1, 1)
