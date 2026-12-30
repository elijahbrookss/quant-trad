"""Real PostgreSQL admission with captured frames, without a network provider."""
from datetime import timedelta
import pytest
from sqlalchemy import text
from market_data.book_segments import event_id, fact_position
from portal.backend.service.storage.repos import book_segments as segments
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data.test_fact_raw_lineage_db import _raw_book_fixture
from tests.test_market_data.test_fact_storage_tiers_db import storage, BASE

pytestmark = pytest.mark.db


def _fixture(storage, tmp_path, monkeypatch):
    contract = {"delivery": "source_only", "parser": "fixture.v1"}
    f = _raw_book_fixture(storage, tmp_path, monkeypatch, segment_contract=contract)
    f.items = []
    for i, manifest in enumerate(f.manifests, 1):
        facts = [x for x in f.facts if fact_position(x)[2] == i]
        decisions = [dict(receive_ordinal=i, event_ordinal=fact_position(x)[3],
                          accepted_at=x.accepted_at.isoformat(), accepted=True) for x in facts]
        f.items.append(dict(claim=f.claim, manifest_id=manifest, facts=facts,
                            evidence=dict(contract=contract,terminal=i == 3,
                                          controls=[], decisions=decisions,checkpoint_ids=[])))
    return f


def test_managed_admission_checks_every_original_mapping(storage, tmp_path, monkeypatch):
    from portal.backend.db import MarketRawArchiveManifestRecord, MarketRawArchiveRecordMappingRecord

    f = _fixture(storage, tmp_path, monkeypatch)
    original = f.manifests[0]
    with storage.database.session() as session:
        raw = session.execute(text("SELECT * FROM market.raw_archive_manifests WHERE id=:id"),
                              {"id": original}).mappings().one()
        row = session.execute(text("SELECT * FROM market.raw_archive_record_mappings WHERE manifest_id=:id"),
                              {"id": original}).mappings().one()
    # A valid first row must not hide a foreign-spool suffix in the same object.
    foreign = dict(row, raw_record_id="extra", object_row_index=1, spool_segment_id="another")
    for mappings in ([row, foreign], [], [dict(row, spool_segment_id="another")],
                     [dict(row, session_id="another")], [dict(row, connection_epoch=row["connection_epoch"]+1)],
                     [dict(row, receive_ordinal=row["receive_ordinal"]+1)], [dict(row, object_row_index=1)]):
        # Roll back each synthetic placement. Never edit an acknowledged mapping.
        with pytest.raises(RuntimeError, match="book_raw_mapping_discontinuous"), storage.database.session() as session:
            session.execute(MarketRawArchiveManifestRecord.__table__.insert(), dict(
                raw, id="probe", object_uri="fixture/probe", object_sha256="a"*64,
            ))
            for mapping in mappings:
                session.execute(MarketRawArchiveRecordMappingRecord.__table__.insert(),
                                dict(mapping, manifest_id="probe"))
            segments.admit_segment(session, **dict(f.items[0], manifest_id="probe"))


def test_committed_position_retry_continuity_and_causal_reads(storage, tmp_path, monkeypatch):
    f = _fixture(storage, tmp_path, monkeypatch)
    with pytest.raises(RuntimeError, match="noncontiguous"), storage.database.session() as session:
        segments.admit_segment(session, **f.items[1])
    with pytest.raises(RuntimeError, match="abort"), storage.database.session() as session:
        assert segments.admit_segment(session, **f.items[0])[0]
        raise RuntimeError("abort")
    seq = []
    for item in f.items:
        with storage.database.session() as session:
            inserted, commit = segments.admit_segment(session, **item)
            assert inserted
            seq.append(commit)
        with storage.database.session() as session:
            assert segments.admit_segment(session, **item) == (False, commit)
    assert seq[2] > seq[0] > seq[1] == 0
    with storage.database.session() as session:
        # Both event and control-only segments pay for the immutable header.
        for row in session.execute(text(segments._SELECT)).mappings():
            size = row["logical_byte_count"]
            data, measured = segments._read(row).encode()
            assert measured == size and data == bytes(row["body"])
            for bad in (size - 1, size + 1):
                with pytest.raises(ValueError, match="book_segment_logical_size_mismatch"):
                    segments._read(dict(row, logical_byte_count=bad))
            with pytest.raises(ValueError, match="book_segment_logical_limit"):
                segments._read(dict(row, logical_byte_count=64 * 1024**2 + 1))
    changed = dict(f.items[1], evidence={**f.items[1]["evidence"], "terminal": True})
    with pytest.raises(RuntimeError, match="retry_changed"), storage.database.session() as session:
        segments.admit_segment(session, **changed)
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store)
    ids = [event_id(*fact_position(x)) for x in f.facts]
    with storage.database.session() as session:
        assert set(reader.read_rows_by_ids(session, ids)) == set(ids)
        assert [x.fact for x in segments.session_records(session, session_id=f.claim.session_id)] == f.facts
        assert not session.scalar(text("SELECT count(*) FROM market.fact_identities WHERE series_id=:s"),
                                  {"s": f.series_id})
        assert storage.repo._series_commit_seq_with_session(session, f.series_id) == seq[-1]
        assert storage.repo._current_commit_seq_with_session(session) == seq[-1]
    with pytest.raises(RuntimeError, match="not_accepted"), storage.database.session() as session:
        reader.read_rows_by_ids(session, [event_id(f.claim.session_id, 0, 2, 0)])
    def selected(**filters):
        return storage.repo.read_facts(series_id=f.series_id, start=BASE,
                                       end=BASE+timedelta(minutes=1), **filters)
    assert [r.fact_version_id for r in selected()] == ids
    assert len(selected(as_of_commit_seq=seq[0])) == 1
    assert not selected(known_at_lte=BASE)


def test_first_new_day_allows_an_existing_parent_reader(storage, tmp_path, monkeypatch):
    f = _fixture(storage, tmp_path, monkeypatch)
    day = storage.today
    with storage.database.session() as reader:
        reader.execute(text("SELECT 1 FROM ONLY market.book_segment_bodies LIMIT 1"))
        with storage.database.session() as writer:
            writer.execute(text("SET LOCAL lock_timeout = '500ms'"))
            assert writer.scalar(text("SELECT to_regclass(:n)"), {"n": segments.body_relation(day)}) is None
            def no_history(*args, **kwargs):
                pytest.fail("a new arrival read a historical body before daily creation")
            with monkeypatch.context() as patch:
                patch.setattr(segments, "committed_segment", no_history)
                assert segments.admit_segment(writer, **f.items[0])[0]
    with storage.database.session() as session:
        assert not segments.admit_segment(session, **f.items[0])[0]


def test_buffered_reads_yield_parent_before_decode_without_ending_caller_transaction(storage, tmp_path, monkeypatch):
    from market_data.canonical_storage import record_from_storage_row
    from portal.backend.service.storage.repos.market_structure import BookCertificationScope

    f = _fixture(storage, tmp_path, monkeypatch)
    with storage.database.session() as writer:
        segments.admit_segment(writer, **f.items[0])
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store)
    key = event_id(*fact_position(f.facts[0]))
    decode = segments._read
    seen = []

    def check_unlocked(row, store=None):
        with storage.database.session() as other:
            other.execute(text("LOCK TABLE ONLY market.book_segment_bodies IN ACCESS EXCLUSIVE MODE NOWAIT"))
        seen.append(row["manifest_id"])
        return decode(row, store)

    monkeypatch.setattr(segments, "_read", check_unlocked)
    with storage.database.session() as session:
        tx = session.scalar(text("SELECT txid_current()"))
        session.execute(text("CREATE TEMP TABLE caller_state AS SELECT 7 AS n"))
        row = reader.read_rows_by_ids(session, [key])[key]
        assert record_from_storage_row(row).fact == f.facts[0]
        scope = BookCertificationScope(session, day=None, version=None, store=f.store)
        segment, _, _ = scope.load(f.manifests[0])
        assert segment.records[0].fact == f.facts[0]
        assert seen == [f.manifests[0]] * 2
        assert session.scalar(text("SELECT txid_current()")) == tx
        assert session.scalar(text("SELECT n FROM caller_state")) == 7


def test_buffered_reads_preserve_prior_locks_stronger_snapshots_and_admission(storage, tmp_path, monkeypatch):
    f = _fixture(storage, tmp_path, monkeypatch)
    with storage.database.session() as writer:
        segments.admit_segment(writer, **f.items[0])
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: f.store)
    key = event_id(*fact_position(f.facts[0]))
    held = text("""
        SELECT EXISTS(SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND granted
                      AND relation='market.book_segment_bodies'::regclass AND mode='AccessShareLock')
    """)
    with storage.database.session() as session:
        session.execute(text("SELECT 1 FROM ONLY market.book_segment_bodies LIMIT 1"))
        assert key in reader.read_rows_by_ids(session, [key])
        assert session.scalar(held)
    with storage.database.session() as session:
        session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"))
        assert key in reader.read_rows_by_ids(session, [key])
        assert session.scalar(held)
    with storage.database.session() as session:
        assert not segments.admit_segment(session, **f.items[0])[0]
        assert session.scalar(held)


def test_session_cursor_excludes_a_later_append(storage, tmp_path, monkeypatch):
    f = _fixture(storage, tmp_path, monkeypatch)
    with storage.database.session() as writer:
        for item in f.items[:2]:
            assert segments.admit_segment(writer, **item)[0]
    with storage.database.session() as session:
        rows = segments.session_segments(session, session_id=f.claim.session_id)
        assert next(rows).manifest_id == f.manifests[0]
        with storage.database.session() as writer:
            assert segments.admit_segment(writer, **f.items[2])[0]
        assert [s.manifest_id for s in rows] == f.manifests[1:2]
        assert [s.manifest_id for s in segments.session_segments(session, session_id=f.claim.session_id)] == f.manifests
