"""Resumable decoding of previously admitted, immutable canonical source pages.

A checkpoint is scoped to one sealed day. It can only avoid decoding an
identical source again. The canonical page receipt, current SQL placements,
file checksums, dependency expiry, counts and exclusive handoff stay live.
"""
from __future__ import annotations

from collections import OrderedDict
from hashlib import sha256
import json
import logging
import stat
import struct
import os
import re
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow.parquet as pq
from sqlalchemy import text

from core.storage_mounts import require_configured_archive_mount
from market_data.fact_archive import archive_evidence_hash
from market_data.cold_history import ColdFactLocation
from .cold_history import _manifest, cold_page_is_visible
from .fact_handoff import _tid_key

logger = logging.getLogger(__name__)
_MAX_INDEX_BYTES = 64 * 1024**2
_DIGEST = 32


def discard_retired_progress(directory, day):
    """Best-effort removal of this day's private scratch after SQL commit."""
    path = Path(directory) / "source-verification" / day.isoformat()
    try:
        require_configured_archive_mount(path)
        if path.resolve() != path.absolute() or not path.is_dir():
            return
        for item in path.iterdir():
            if (re.fullmatch(r"cursor|(?:locations-|catalog-)?[0-9a-f]{64}", item.name)
                    and stat.S_ISREG(item.lstat().st_mode)):
                item.unlink()
        path.rmdir()
    except (OSError, RuntimeError):
        logger.warning("canonical_source_cleanup_deferred | storage_day=%s", day, exc_info=True)


def _identity_digest(identity, row_hash):
    return sha256(identity.encode("utf8") + b"\x00" + bytes.fromhex(row_hash)).digest()


def _projection(path, manifest):
    # Read only the two columns needed to bind current locator ordinals.
    # The caller has freshly verified the whole object's checksum and checks
    # the same descriptor stamp again on leaving the distinct-object scope.
    with pq.ParquetFile(path, page_checksum_verification=True,
                        thrift_string_size_limit=8 * 1024**2,
                        thrift_container_size_limit=100_000) as parquet:
        if parquet.metadata.num_rows != manifest.row_count:
            raise RuntimeError("canonical_source_projection_count_changed")
        columns = parquet.read(columns=["id", "row_hash"], use_threads=False)
        return b"".join(_identity_digest(identity, digest) for identity, digest in
                        zip(columns["id"].to_pylist(), columns["row_hash"].to_pylist(), strict=True))


class SourceVerification:
    """One in-memory projection per distinct source, bounded across a pass."""

    def __init__(self, directory, day, version, check_budget):
        self.directory = Path(directory) / "source-verification" / day.isoformat()
        self.day = day
        self.version = version
        self.check_budget = check_budget
        self.decoded = 0
        self.resumed = 0
        self._indexes = OrderedDict()
        self._bytes = 0
        self._descriptors = OrderedDict()
        self._descriptor_bytes = 0
        self._hashes = {}
        self.routed = 0
        self._pending = []

    def _read(self, path, size):
        require_configured_archive_mount(path.parent, require_writable=False)
        if path.parent.resolve() != path.parent.absolute():
            raise RuntimeError("canonical_source_checkpoint_path_invalid")
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as handle:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                raise RuntimeError("canonical_source_checkpoint_path_invalid")
            data = handle.read(size + 1)
            return data if len(data) == size else None

    def resume_at(self, partition, count):
        # A scheduling hint only. The caller must wrap around and check every
        # ordinal exactly once before it can admit a partition.
        self._scope = bytes.fromhex(archive_evidence_hash({
            "day": self.day.isoformat(), "sealed_at": partition["sealed_at"].isoformat(),
            "expected_rows": partition["expected_rows"], "count": count, "verifier": self.version,
        }))
        data = self._read(self.directory / "cursor", 40)
        if data and sha256(self._scope + data[32:]).digest() == data[:32]:
            ordinal = int.from_bytes(data[32:], "big")
            if ordinal < count:
                return ordinal
        return 0

    def advance(self, ordinal):
        data = ordinal.to_bytes(8, "big")
        self._checkpoint(self.directory / "cursor", sha256(self._scope + data).digest() + data)

    def begin_page(self, receipt, generation):
        self._binding = archive_evidence_hash({
            "format": "qt.verification_routing.v1", "day": self.day.isoformat(),
            "verifier": self.version, "receipt": dict(receipt), "generation": generation,
        })
        self._pending.clear()

    def finish_page(self):
        for path, data in self._pending:
            self._checkpoint(path, data)
        self._pending.clear()

    def manifest_hash(self, manifest):
        saved = self._hashes.get(id(manifest))
        if saved is not None and saved[0] is manifest:
            return saved[1]
        return manifest.manifest_hash

    def _current_manifest(self, row):
        # Compare *all* fields consumed by _manifest, including the full JSON
        # returned by this statement. Neither the ID nor SQL hash alone suffices.
        key = row["id"]
        fields = tuple(row[k] for k in ("manifest_hash", "object_key", "object_sha256", "row_count",
                                        "byte_count", "first_commit_seq", "last_commit_seq", "descriptor"))
        cached = self._descriptors.get(key)
        if cached is not None:
            if cached[0] != fields:
                raise RuntimeError("canonical_cold_manifest_conflict")
            self._descriptors.move_to_end(key)
            return cached[1]
        manifest = _manifest({**row, "descriptor": json.loads(row["descriptor"])})
        cost = len(row["descriptor"].encode()) + 1024
        while self._descriptors and self._descriptor_bytes + cost > 8 * 1024**2:
            _, (_, prior, size) = self._descriptors.popitem(last=False)
            self._descriptor_bytes -= size
            del self._hashes[id(prior)]
        if cost <= 8 * 1024**2:
            self._descriptors[key] = fields, manifest, cost
            self._descriptor_bytes += cost
            self._hashes[id(manifest)] = manifest, manifest.manifest_hash
        return manifest

    def claims(self, session, ids):
        # Only physical addresses survive an interruption. Reread the current
        # tuples and visible page descriptors; stale hints retry via the PK.
        binding = bytes.fromhex(archive_evidence_hash({"page": self._binding, "ids": ids}))
        path = self.directory / ("locations-" + binding.hex())
        saved = self._read(path, 32 + 6 * len(ids))
        hints = None
        if saved and sha256(binding + saved[32:]).digest() == saved[:32]:
            hints = [f"({block},{slot})" for block, slot in struct.iter_unpack(">IH", saved[32:])]

        def fetch(where, values, size):
            statement = text(f"""
                SELECT loc.ctid::text AS tid, loc.id AS requested_id, loc.ordinal, loc.row_hash,
                       page.id, page.manifest_hash, page.object_key, page.object_sha256,
                       page.row_count, page.byte_count, page.first_commit_seq, page.last_commit_seq,
                       page.descriptor::text AS descriptor
                FROM market.cold_fact_locators loc
                JOIN market.cold_fact_pages page ON loc.page_id=page.id
                WHERE {where} AND {cold_page_is_visible("page")}
            """)
            # One current read per small group of random HDD lookups. Keep
            # the original complete ID check and the same checkpoint binding.
            result = []
            for offset in range(0, len(values), size):
                self.check_budget()
                result.extend(session.execute(
                    statement, {"values": values[offset:offset + size]},
                ).mappings().all())
            return result

        rows = fetch("loc.ctid=ANY(CAST(:values AS tid[]))", hints, 8) if hints else []
        if sorted(r["requested_id"] for r in rows) != ids:
            rows = fetch("loc.id=ANY(:values)", ids, 4)
            if sorted(r["requested_id"] for r in rows) != ids:
                raise RuntimeError("canonical_source_dependency_missing")
            packed = b"".join(struct.pack(">IH", *_tid_key(r["tid"])) for r in rows)
            self._pending.append((path, sha256(binding + packed).digest() + packed))
        else:
            self.routed += len(ids)
        claims, tids = {}, {}
        for row in rows:
            identity = row["requested_id"]
            location = ColdFactLocation(self._current_manifest(row), row["ordinal"])
            claims[identity] = location, bytes(row["row_hash"]).hex()
            tids[identity] = row["tid"]
        return claims, tids

    def _checkpoint(self, path, digest):
        require_configured_archive_mount(self.directory)
        if self.directory.resolve() != self.directory.absolute():
            raise RuntimeError("canonical_source_checkpoint_path_invalid")
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        with NamedTemporaryFile(dir=self.directory, delete=False) as temporary:
            name = Path(temporary.name)
            try:
                temporary.write(digest)
                temporary.flush()
                os.fsync(temporary.fileno())
                os.replace(name, path)
                fd = os.open(self.directory, os.O_DIRECTORY | os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
            finally:
                name.unlink(missing_ok=True)

    def _index(self, reader, manifest):
        key = self.manifest_hash(manifest)
        cached = self._indexes.get(key)
        if cached is not None:
            self._indexes.move_to_end(key)
            return cached
        if (manifest.row_count > reader.limits.max_rows
                or manifest.logical_byte_count > reader.limits.max_logical_bytes
                or manifest.byte_count > reader.limits.max_file_bytes):
            raise RuntimeError("canonical_source_checkpoint_limit_exceeded")
        checkpoint = self.directory / key
        binding = archive_evidence_hash({
            "format": "qt.cold_source_projection.v1", "verifier": self.version,
            "day": self.day.isoformat(), "manifest": key,
            "content": manifest.object_sha256, "rows": manifest.row_count,
            "limits": vars(reader.limits),
        })
        receipt = self._read(checkpoint, 64)
        projection = None
        if receipt is not None and len(receipt) == 64:
            reader._validate_contracts(manifest)
            candidate = _projection(reader.object_store.local_path(manifest.object_key), manifest)
            if sha256(binding.encode() + candidate).hexdigest().encode() == receipt:
                projection = candidate
                self.resumed += 1
        if projection is None:
            rows = reader.read_page(manifest)
            projection = b"".join(_identity_digest(row["id"], row["row_hash"]) for row in rows)
            if len(projection) != manifest.row_count * _DIGEST:
                raise RuntimeError("canonical_source_projection_count_changed")
            self._checkpoint(checkpoint, sha256(binding.encode() + projection).hexdigest().encode())
            self.decoded += 1
            if self.decoded == 1 or self.decoded % 8 == 0:
                logger.info("canonical_source_progress | storage_day=%s decoded=%s resumed=%s",
                            self.day, self.decoded, self.resumed)
        while self._indexes and self._bytes + len(projection) > _MAX_INDEX_BYTES:
            self._bytes -= len(self._indexes.popitem(last=False)[1])
        if len(projection) <= _MAX_INDEX_BYTES:
            self._indexes[key] = projection
            self._bytes += len(projection)
        return projection

    def verify(self, reader, locations, expected, objects):
        for identity, location in locations.items():
            self.check_budget()
            manifest = location.manifest
            objects.verify(manifest.object_key, manifest.object_sha256, expected_bytes=manifest.byte_count)
            ordinal = location.ordinal
            if type(ordinal) is not int or not 0 <= ordinal < manifest.row_count:
                raise RuntimeError("canonical_source_ordinal_invalid")
            index = self._index(reader, manifest)
            if index[ordinal * _DIGEST:(ordinal + 1) * _DIGEST] != _identity_digest(identity, expected[identity]):
                raise RuntimeError("canonical_source_dependency_hash_mismatch")
