from dataclasses import replace

import pytest

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
from market_data.cold_history import ColdFactLocation, ColdHistoryReader
from market_data.fact_archive import publish_canonical_fact_archive
from portal.backend.service.storage.repos.source_verification import SourceVerification
from tests.test_market_data.test_canonical_fact_archive import BASE, _row


def test_interrupted_sources_resume_with_current_claims_and_current_bytes(tmp_path, monkeypatch):
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    reader = ColdHistoryReader(store)
    locations, expected = {}, {}
    for row in [_row(), _row(2)]:
        page = publish_canonical_fact_archive([row], object_store=store, temporary_directory=tmp_path / "work")
        locations[row["id"]] = ColdFactLocation(page, 0)
        expected[row["id"]] = row["row_hash"]

    def run(version="v12", interrupt=False):
        def budget():
            if interrupt and proof.decoded:
                raise TimeoutError
        proof = SourceVerification(tmp_path, BASE.date(), version, budget)
        with ArchiveVerificationBatch(store, limits=ArchiveVerificationLimits()).distinct_references() as batch:
            proof.verify(reader, locations, expected, batch)
            assert len(batch.objects) == 2
        return proof

    with pytest.raises(TimeoutError):
        run(interrupt=True)
    resumed = run()
    assert (resumed.decoded, resumed.resumed) == (1, 1)
    assert run().resumed == 2
    assert run("v13").decoded == 2
    next(resumed.directory.iterdir()).write_bytes(b"x" * 64)
    assert run("v13").decoded == 1
    key = next(iter(expected))
    source = locations[key].manifest
    with monkeypatch.context() as changed:
        changed.setitem(expected, key, "0" * 64)
        with pytest.raises(RuntimeError, match="hash_mismatch"):
            run("v13")
    with monkeypatch.context() as changed:
        changed.setitem(locations, key, ColdFactLocation(replace(source, content_fingerprint="0" * 64), 0))
        with pytest.raises((ValueError, RuntimeError), match="mismatch"):
            run("v13")
    path = store.local_path(source.object_key)
    path.write_bytes(b"x" * source.byte_count)
    with pytest.raises(RuntimeError, match="checksum_mismatch"):
        run("v13")
