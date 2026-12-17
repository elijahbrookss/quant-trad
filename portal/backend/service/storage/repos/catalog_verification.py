"""Disposable page results. PostgreSQL owns validity, HDD bytes never do."""
from hashlib import sha256
import json
import zlib

from sqlalchemy import text

from market_data.fact_archive import _json_bytes, archive_evidence_hash
from portal.backend.db import catalog_checks

_MAX_BYTES = 16 * 1024**2


def _markers(session, ids):
    return dict(session.execute(text("""
        SELECT manifest_id,binding FROM market.fact_archive_catalog_checks
        WHERE manifest_id=ANY(CAST(:ids AS text[]))
    """), {"ids": list(ids)}).all())


def _cached(progress, path, digest):
    try:
        size = path.lstat().st_size
    except FileNotFoundError:
        return None
    if not 0 < size <= _MAX_BYTES:
        return None
    data = progress._read(path, size)
    if not data:
        return None
    decoder = zlib.decompressobj()
    try:
        raw = decoder.decompress(data, _MAX_BYTES + 1)
    except zlib.error:
        return None
    if (not decoder.eof or decoder.unused_data or len(raw) > _MAX_BYTES
            or sha256(raw).hexdigest() != digest):
        return None
    return json.loads(raw)


class CatalogProof:
    """Only these bounded identities survive into the exclusive transaction."""
    def __init__(self, session):
        self.guard = catalog_checks.guard(session)
        self.checked = {}

    def assert_current(self, session, check_budget):
        if not self.checked:
            return
        check_budget()
        catalog_checks.lock(session)
        session.execute(text("""
            LOCK TABLE market.fact_archive_catalog_checks, market.fact_archive_verifications,
                market.fact_archive_verification_generations IN SHARE MODE NOWAIT
        """))
        if (session.execute(text("SHOW transaction_isolation")).scalar_one() != "read committed"
                or catalog_checks.guard(session) != self.guard):
            raise RuntimeError("canonical_handoff_relation_changed: canonical_catalog_invalidation_changed")
        ids = list(self.checked)
        for offset in range(0, len(ids), 500):
            check_budget()
            expected = {key: self.checked[key] for key in ids[offset:offset+500]}
            if _markers(session, expected) != expected:
                raise RuntimeError("canonical_archive_verification_missing_or_stale: catalog changed")


class CatalogVerification:
    def __init__(self, archive, session, partition, progress):
        self.archive = archive
        self.progress = progress
        self.proof = CatalogProof(session)
        self.scope = {
            "contract": "qt-active-catalog-v1", "guard": self.proof.guard,
            "day": partition["storage_day"].isoformat(), "rows": partition["expected_rows"],
            "sealed": partition["sealed_at"].isoformat(),
        }
        self.fresh = self.reused = 0

    def begin_batch(self, session, generations):
        self.markers = _markers(session, [key for key, value in generations.items() if value])

    def page(self, page, generation, receipt):
        from .fact_archival import _receipt
        key = page["id"]
        if receipt is None or dict(receipt) != _receipt(page, receipt["catalog_hash"]):
            raise RuntimeError(f"canonical_archive_verification_missing_or_stale: manifest_id={key}")
        digest = receipt["catalog_hash"]
        binding = archive_evidence_hash({
            **self.scope, "generation": generation, "receipt": dict(receipt),
            "ordinal": page["page_ordinal"], "page_rows": page["row_count"],
            "object": page["object_sha256"],
        })
        path = self.progress.directory / ("catalog-" + sha256(key.encode()).hexdigest())
        catalogs = _cached(self.progress, path, digest) if self.markers.get(key) == binding else None
        if catalogs is None:
            catalogs, raw = self._check(key, generation, receipt, binding)
            if len(raw) <= _MAX_BYTES:
                self.progress._checkpoint(path, zlib.compress(raw, 1))
            self.fresh += 1
        else:
            for name, limit in self.archive._catalog_limits().items():
                if len(catalogs[name]) > limit:
                    raise RuntimeError(f"canonical_archive_catalog_budget_exceeded: manifest_id={key} catalog={name}")
            self.reused += 1
        self.proof.checked[key] = binding
        return catalogs

    def _check(self, key, generation, receipt, binding):
        # Independent commit only after matching the actual ordered SQL rows
        # against the exact receipt. No transaction survives a worker visit.
        from .fact_archival import _verified_generation_bindings
        self.archive._check_budget()
        with self.archive.database.session() as work:
            work.execute(text("SELECT set_config('statement_timeout',:timeout,true)"),
                         {"timeout": str(min(self.archive.statement_timeout_ms or 60000, 60000))})
            catalog_checks.lock(work)
            if (work.execute(text("SHOW transaction_isolation")).scalar_one() != "read committed"
                    or catalog_checks.guard(work) != self.proof.guard
                    or _verified_generation_bindings(work, [key])[key] != generation):
                raise RuntimeError("canonical_archive_verification_generation_changed")
            current = work.execute(text("""
                SELECT v.manifest_id,v.verifier_version,v.manifest_hash,v.catalog_hash,v.verification_hash
                FROM market.fact_archive_verifications v
                JOIN market.fact_archive_preparations p ON p.manifest_id=v.manifest_id
                WHERE v.manifest_id=:id AND v.verifier_version=:version AND p.id=:prep
                  AND p.generation=:generation AND p.catalog_commitment=:commitment
            """), {"id": key, "version": receipt["verifier_version"], "prep": generation["preparation_id"],
                   "generation": generation["generation"], "commitment": generation["catalog_commitment"]}).mappings().one_or_none()
            catalogs = self.archive._page_catalogs(work, key)
            raw = _json_bytes(catalogs)
            if current != receipt or sha256(raw).hexdigest() != receipt["catalog_hash"]:
                raise RuntimeError(f"canonical_archive_verification_missing_or_stale: manifest_id={key}")
            self.archive._check_budget()
            work.execute(text("""
                INSERT INTO market.fact_archive_catalog_checks (manifest_id,binding) VALUES (:id,:binding)
                ON CONFLICT (manifest_id) DO UPDATE SET binding=EXCLUDED.binding
            """), {"id": key, "binding": binding})
        return catalogs, raw
