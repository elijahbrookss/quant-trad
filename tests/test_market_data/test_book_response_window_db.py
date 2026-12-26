"""Response windows preserve every eligible event, including non-endpoints."""
from dataclasses import replace
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

from market_data.canonical_storage import record_to_storage_row
from portal.backend.service.market import book_projection
from portal.backend.service.storage.repos import book_segments, fact_dependencies as deps
from portal.backend.service.storage.repos.fact_archival import PostgresCanonicalFactArchiveRepository
from portal.backend.service.storage.repos.fact_reclamation import PostgresCanonicalFactReclamationRepository
from portal.backend.service.storage.repos.fact_response_admission import resolve_response_source_revisions
from tests.test_market_data.test_fact_derived_retention_db import _archive_day
from tests.test_market_data.test_fact_response_retention_db import _response_fixture
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_mixed_book_retirement_db import _prepare_day
from tests.test_market_data.test_source_only_book_db import SNAPSHOT, UPDATE, _capture, managed


pytestmark = pytest.mark.db


@pytest.mark.parametrize("split", [False, True])
def test_causal_book_windows_preserve_clocks_and_budgets_across_retirement(
        storage, managed, tmp_path, monkeypatch, split):
    day, reader, ids, original, _, _ = _prepare_day(storage, managed, tmp_path, monkeypatch, False, split=split)
    first, last = (original[key] for key in ids)
    request = dict(root_id="both", fact_type="market.l2_book", instrument_id="storage-fixture",
                   series_id=managed.claim.series_id, source_id=managed.claim.source_id,
                   range_start=first["observation_time"], range_end=last["observation_time"], include_end=True,
                   root_commit=last["market_commit_seq"], known_at=last["known_at"])
    windows = [
        request,
        dict(request, root_id="all", series_id=None, source_id=None),
        dict(request, root_id="commit", root_commit=first["market_commit_seq"]),
        dict(request, root_id="before", known_at=first["known_at"] - timedelta(microseconds=1)),
        dict(request, root_id="open", include_end=False),
        dict(request, root_id="only", range_start=last["observation_time"]),
        dict(request, root_id="empty", range_start=last["observation_time"], include_end=False),
        dict(request, root_id="wrong-series", series_id=storage.series_id),
        dict(request, root_id="wrong-source", source_id=managed.claim.source_id+1),
        dict(request, root_id="wrong-instrument", instrument_id="opaque"),
    ]
    with storage.database.session() as session:
        size = session.scalar(text("""
            SELECT sum(logical_byte_count) FROM market.book_segments WHERE max_commit_seq>0
        """))
    seen = []
    decode = book_segments._read

    def observe(row, store=None):
        seen.append(row["retired"])
        return decode(row, store)

    monkeypatch.setattr(book_segments, "_read", observe)

    def read(requests=windows, rows=32, budget=size):
        with storage.database.session() as session:
            return deps.resolve_causal_window_revisions(session, requests=requests, reader=reader,
                                                        max_rows=rows, max_logical_bytes=budget)

    expected = {"both": ids, "all": ids, "commit": ids[:1], "open": ids[:1], "only": ids[1:]}
    count = 2 if split else 1
    for retired in (False, True):
        seen.clear()
        with pytest.raises(deps.CanonicalSourceByteBudgetExceeded):
            read(budget=size - 1)
        with monkeypatch.context() as patch:
            patch.setattr(reader, "limits", replace(reader.limits, max_file_bytes=1))
            with pytest.raises(RuntimeError, match="canonical_window_book_file_budget"):
                read()
        assert seen == []
        found, selected = read()
        assert selected == expected
        assert found == original
        assert seen == [retired] * count
        with pytest.raises(RuntimeError, match="canonical_window_.*budget"):
            read(windows[:2], rows=2)
        if not retired:
            archive = PostgresCanonicalFactArchiveRepository(
                database=storage.database, object_store=managed.store, temporary_directory=tmp_path/"stage")
            assert _archive_day(archive, day)["status"] == "partition_verified"
            reclaim = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True)
            assert reclaim.reclaim_partition(day, eligible_before=storage.today, execute=True)["status"] == "partition_reclaimed"

    def unrelated(*args):
        pytest.fail("an unrelated source family queried the managed directory")
    monkeypatch.setattr(book_segments, "installed", unrelated)
    assert read([dict(request, fact_type="market.trade")]) == ({}, {})


def test_response_preserves_unnamed_managed_states_with_legacy_endpoints(
        storage, managed, tmp_path, monkeypatch):
    # Two committed events on the same series inside the response window,
    # from a different source than the three named legacy endpoints.
    class AcceptanceClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return BASE + timedelta(seconds=4)

    with monkeypatch.context() as clock:
        clock.setattr(book_projection, "datetime", AcceptanceClock)
        _capture(managed, tmp_path, [SNAPSHOT, UPDATE], terminal=True)

    flow, book, series, response, _ = _response_fixture(storage, tmp_path, monkeypatch)
    assert managed.claim.series_id == book.series_id and managed.claim.source_id != book.source_id
    root, = storage.repo.read_facts(series_id=series, start=flow.start, end=flow.start + timedelta(seconds=5))
    with storage.database.session() as session:
        managed_ids = {r.fact_version_id for r in book_segments.session_records(
            session, session_id=managed.claim.session_id)}
        sources = resolve_response_source_revisions(
            session, rows=[record_to_storage_row(root, series_dimensions={})],
            object_store=flow.store, max_rows=100, max_logical_bytes=64 * 1024**2)
    books = [row for row in sources if row["fact_type"] == "market.l2_book"]
    assert len(managed_ids) == 2
    assert {r["id"] for r in books if r["source_id"] == managed.claim.source_id} == managed_ids
    # A fifth legacy event observed inside the window became known too late.
    assert len(books) == 6 and all(r["known_at"] <= response.known_at for r in books)
