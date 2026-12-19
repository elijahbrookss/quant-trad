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


def test_progress_is_scoped_to_seal_version_and_exact_durable_binding(tmp_path):
    from portal.backend.service.storage.repos.source_verification import discard_retired_progress
    day = BASE.date()
    partition = {"sealed_at": BASE, "expected_rows": 5}
    proof = SourceVerification(tmp_path, day, "v12", lambda: None)
    assert proof.resume_at(partition, 3) == 0
    proof.advance(1)
    assert proof.resume_at(partition, 3) == 1
    assert proof.resume_at(dict(partition, expected_rows=6), 3) == 0
    assert SourceVerification(tmp_path, day, "v13", lambda: None).resume_at(partition, 3) == 0
    root = {"manifest_hash": "a", "catalog_hash": "b", "verification_hash": "c"}
    proof.begin_page(root, {"generation": 1})
    original = proof._binding
    proof.begin_page(root, {"generation": 2})
    assert proof._binding != original
    proof.begin_page(dict(root, catalog_hash="d"), {"generation": 1})
    assert proof._binding != original
    discard_retired_progress(tmp_path, day)
    assert not proof.directory.exists()


def test_source_batches_preserve_complete_scope_and_refuse_late_change(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from portal.backend.service.storage.repos.fact_handoff import FactHandoffProof

    proof = SourceVerification(tmp_path, BASE.date(), "v12", lambda: None)
    proof.begin_page({"manifest_id": "root"}, None)
    manifest = SimpleNamespace(manifest_id="source", manifest_hash="h", row_count=1)
    monkeypatch.setattr(proof, "_current_manifest", lambda row: manifest)
    ids = [f"id{i}" for i in range(9)]
    addresses = {f"(100,{i+1})": key for i, key in enumerate(ids)}
    reverse = {key: tid for tid, key in addresses.items()}
    sizes = []
    stale = False

    def execute(statement, params):
        if "tids" in params:
            sizes.append(len(params["tids"]))
            records = [(addresses[t], "source", "h", 0, "00") for t in params["tids"]]
            return SimpleNamespace(all=lambda: records)
        values = params["values"]
        sizes.append(len(values))
        rows = [dict(tid=reverse[key], requested_id=key, ordinal=0, row_hash=b"\0")
                for key in (addresses.get(value, value) for value in values)]
        if stale and rows[-1]["requested_id"] == ids[-1]:
            rows.pop()
        return SimpleNamespace(mappings=lambda: SimpleNamespace(all=lambda: rows))

    session = SimpleNamespace(execute=execute)
    claims, tids = proof.claims(session, ids)
    assert sizes == [4, 4, 1]
    proof.finish_page()
    sizes.clear()
    assert proof.claims(session, ids) == (claims, tids)
    assert sizes == [8, 1]
    stale = True
    with pytest.raises(RuntimeError, match="source_dependency_missing"):
        proof.claims(session, ids)

    handoff = FactHandoffProof(check_budget=lambda: None)
    handoff.source_batches["root"] = []
    handoff.capture_canonical_cold_sources("root", claims, tids, proof.manifest_hash)
    handoff.admitted = handoff.headers_current = True
    handoff.fresh_catalogs.add("root")
    sizes.clear()
    handoff.verify_sources(session, "root", lambda: None)
    assert sizes == [8, 1]
    addresses["(100,9)"] = "substitution"
    with pytest.raises(RuntimeError, match="handoff_cold_source_changed"):
        handoff.verify_sources(session, "root", lambda: None)
