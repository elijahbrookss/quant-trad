"""Resumable decoding of previously admitted, immutable canonical source pages.

A checkpoint is scoped to one sealed day. It can only avoid decoding an
identical source again. The canonical page receipt, current SQL placements,
file checksums, dependency expiry, counts and exclusive handoff stay live.
"""
from __future__ import annotations

from collections import OrderedDict
from hashlib import sha256
import logging
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import pyarrow.parquet as pq

from core.storage_mounts import require_configured_archive_mount
from market_data.fact_archive import archive_evidence_hash

logger = logging.getLogger(__name__)
_MAX_INDEX_BYTES = 64 * 1024**2
_DIGEST = 32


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

    def _checkpoint(self, path, digest):
        require_configured_archive_mount(self.directory)
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        if self.directory.resolve() != self.directory.absolute():
            raise RuntimeError("canonical_source_checkpoint_path_invalid")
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
        key = manifest.manifest_hash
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
        require_configured_archive_mount(self.directory, require_writable=False)
        try:
            with checkpoint.open("rb") as handle:
                receipt = handle.read(65)
        except FileNotFoundError:
            receipt = None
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
