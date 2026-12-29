"""Durable local spool and immutable raw-object archive for market streams.

The spool is block-storage/WAL behavior. The archive store is object-storage
behavior with immutable keys and upload verification. A caller must still
commit the returned manifest and record mappings to the canonical database
before any evidence is considered archive-complete or dataset-eligible.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import shutil
import stat
import tempfile
import threading
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from typing import Any, Callable, Protocol

from core.settings import get_settings
from core.storage_mounts import (
    StorageMountError, require_configured_archive_mount, require_configured_working_mount,
    require_configured_staging_mount,
)
from .archive_namespace import archive_namespace
from .structure import (
    RawStreamRecord, _validated_raw_stream_record_values, build_spool_segment_id,
)


SPOOL_SCHEMA_VERSION = "market.raw_spool.v1"
RAW_ARCHIVE_SCHEMA_VERSION = "market.raw_archive.v1"
RAW_ARCHIVE_FORMAT = "parquet"
RAW_ARCHIVE_COMPRESSION = "zstd"


class SpoolBackpressureError(RuntimeError):
    """Raised before a frame write would violate the configured spool bound."""


@dataclass(frozen=True)
class SpoolRecoveryEvidence:
    spool_segment_id: str
    path: Path
    recovered_record_count: int
    truncated_tail_bytes: int
    last_receive_ordinal: int
    first_receive_ordinal: int


@dataclass(frozen=True)
class EncodedRawArchive:
    spool_segment_id: str
    path: Path
    sha256: str
    content_fingerprint: str
    byte_count: int
    record_count: int
    first_receive_ordinal: int
    last_receive_ordinal: int
    first_received_at: datetime
    last_received_at: datetime


@dataclass(frozen=True)
class ArchiveObjectAcknowledgement:
    object_key: str
    object_uri: str
    sha256: str
    byte_count: int
    acknowledged_at: datetime
    reused_existing: bool = False


@dataclass(frozen=True)
class ArchiveObjectDeletionAcknowledgement:
    object_key: str
    sha256: str
    byte_count: int
    deleted_at: datetime
    already_absent: bool = False


class RawArchiveObjectStore(Protocol):
    def put_verified(
        self, *, object_key: str, source_path: Path, expected_sha256: str
    ) -> ArchiveObjectAcknowledgement:
        ...

    def local_path(self, object_key: str) -> Path:
        ...

    def delete_verified(
        self, *, object_key: str, expected_sha256: str, allow_missing: bool = False
    ) -> ArchiveObjectDeletionAcknowledgement:
        ...


def _canonical_json_bytes(payload: Mapping[str, Any]) -> bytes:
    return json.dumps(
        dict(payload),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")


def raw_archive_content_fingerprint(*, raw_record_ids: Iterable[str], raw_frame_sha256: Iterable[str],
                                    check_budget=None) -> str:
    """Hash the unchanged v1 canonical JSON, without materializing both arrays.

    The two streams must have the same physical record order. Frame hashes
    precede IDs because v1 sorts JSON object keys; changing that changes identity.
    """
    digest = hashlib.sha256()
    counts = []
    digest.update(b"{")
    for name, values in (("raw_frame_sha256", raw_frame_sha256), ("raw_record_ids", raw_record_ids)):
        if counts:
            digest.update(b",")
        digest.update(json.dumps(name).encode("ascii") + b":[")
        count = 0
        for value in values:
            if check_budget is not None:
                check_budget()
            if not isinstance(value, str) or not value:
                raise RuntimeError(f"market_archive_content_identity_invalid: field={name}")
            if count:
                digest.update(b",")
            digest.update(json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode("utf-8"))
            count += 1
        digest.update(b"]")
        counts.append(count)
    if not counts[0] or counts[0] != counts[1]:
        raise RuntimeError("market_archive_content_identity_count_mismatch")
    digest.update(b',"schema_version":"market.raw_archive_content.v1"}')
    return digest.hexdigest()


def _sha256_file(path: Path, *, check_budget: Callable[[], None] | None = None) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            if check_budget is not None:
                check_budget()
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _safe_component(value: str) -> str:
    raw = str(value or "").strip()
    safe = "".join(char if char.isalnum() or char in "-_." else "_" for char in raw)
    if not safe or safe in {".", ".."}:
        raise ValueError("market_archive_invalid: unsafe path component")
    return safe


def checked_spool_directory(
    root: Path, *, definition_id: str | None, require_writable: bool = True,
) -> Path | None:
    directory = Path(root)
    if definition_id is not None:
        directory /= _safe_component(definition_id)
    try:
        mode = directory.lstat().st_mode
    except FileNotFoundError:
        require_configured_working_mount(directory, require_writable=require_writable)
        return None  # No segment yet.
    if not stat.S_ISDIR(mode):
        raise NotADirectoryError(str(directory))
    require_configured_working_mount(directory, require_writable=require_writable)
    if not os.access(directory, os.R_OK | os.X_OK):
        raise PermissionError(str(directory))
    return directory


def _spool_entries(directory: Path) -> Iterator[os.DirEntry[str]]:
    # Glob can silently skip unreadable subtrees. Neither accounting nor
    # recovery may use a partial walk as evidence that the spool is empty.
    pending = [str(directory)]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                if entry.is_symlink():
                    raise OSError(f"market_spool_unexpected_link: {entry.path}")
                if entry.is_dir(follow_symlinks=False):
                    pending.append(entry.path)
                elif entry.name.endswith((".open", ".sealed")):
                    yield entry


def spool_backlog_bytes(
    root: Path, *, definition_id: str | None = None, require_directory: bool = False,
) -> int:
    directory = checked_spool_directory(root, definition_id=definition_id)
    if directory is None:
        if require_directory:
            raise FileNotFoundError("market_spool_directory_lost: tracked bytes remain")
        return 0
    total = 0
    for entry in _spool_entries(directory):
        try:
            info = entry.stat()
        except FileNotFoundError:
            # Only live accounting can tolerate seal/discard races. Tracker
            # reconciliation rejects measurements overlapping a mutation.
            continue
        if stat.S_ISREG(info.st_mode):
            total += info.st_size
    return total


@dataclass(frozen=True)
class SpoolBacklogReconciliation:
    tracked_bytes_before: int
    observed_bytes: int
    tracked_bytes_after: int
    drift_bytes: int
    applied: bool


class SpoolBacklogTracker:
    """Definition-scoped, constant-time accounting for live spool bytes.

    One exact filesystem scan seeds the tracker before acquisition starts.
    Segment writes and acknowledged deletions then adjust the value by their
    successful byte deltas. Reconciliation scans may run off-thread; a scan is
    applied only when no tracked filesystem mutation overlapped it.
    """

    def __init__(
        self,
        *,
        root: Path,
        definition_id: str,
        initial_bytes: int,
    ) -> None:
        self.root = Path(root).expanduser().resolve()
        self.definition_id = str(definition_id or "").strip()
        if not self.definition_id:
            raise ValueError("market_spool_invalid: definition_id is required")
        initial = int(initial_bytes)
        if initial < 0:
            raise ValueError("market_spool_invalid: backlog bytes cannot be negative")
        self._bytes = initial
        self._mutation_version = 0
        self._active_mutations = 0
        self._uncertain = False
        self._scan_failed = False
        self._lock = threading.Lock()

    @classmethod
    def from_disk(
        cls,
        *,
        root: Path,
        definition_id: str,
    ) -> "SpoolBacklogTracker":
        return cls(
            root=root,
            definition_id=definition_id,
            initial_bytes=spool_backlog_bytes(
                root,
                definition_id=definition_id,
            ),
        )

    def owns(self, *, root: Path, definition_id: str) -> bool:
        return (
            Path(root).expanduser().resolve() == self.root
            and str(definition_id or "").strip() == self.definition_id
        )

    @property
    def current_bytes(self) -> int:
        with self._lock:
            return self._bytes

    @property
    def confirmed_bytes(self) -> int | None:
        """Completed durable deltas only. Uncertain accounting cannot qualify a stream."""
        with self._lock:
            return None if self._uncertain or self._scan_failed else self._bytes

    def require_capacity(
        self,
        *,
        max_backlog_bytes: int,
        next_frame_bytes: int,
    ) -> None:
        limit = int(max_backlog_bytes)
        incoming = int(next_frame_bytes)
        if limit <= 0 or incoming < 0:
            raise ValueError(
                "market_spool_invalid: backlog bound and frame size are invalid"
            )
        with self._lock:
            if self._uncertain:
                raise RuntimeError(
                    "market_spool_accounting_uncertain: reconciliation is required"
                )
            current = self._bytes
        if current + incoming > limit:
            raise SpoolBackpressureError(
                "market_spool_backpressure: frame would exceed bounded local backlog "
                f"current_bytes={current} next_frame_bytes={incoming} "
                f"max_backlog_bytes={limit}"
            )

    def _begin_mutation(self, *, acknowledged_cleanup: bool = False) -> None:
        with self._lock:
            if not self._uncertain:
                self._mutation_version += 1
                self._active_mutations += 1
                return
        if not acknowledged_cleanup:
            raise RuntimeError(
                "market_spool_accounting_uncertain: reconciliation is required"
            )
        # A later failed write can strand a previously published predecessor.
        # Only its finalizer may try one clean scan before the normal guard.
        self.reconcile()
        self._begin_mutation()

    def _finish_mutation(self, byte_delta: int) -> None:
        delta = int(byte_delta)
        with self._lock:
            if self._active_mutations <= 0:
                self._uncertain = True
                raise RuntimeError(
                    "market_spool_accounting_invalid: no active mutation"
                )
            self._active_mutations -= 1
            self._mutation_version += 1
            updated = self._bytes + delta
            if updated < 0:
                self._uncertain = True
                raise RuntimeError(
                    "market_spool_accounting_invalid: backlog became negative"
                )
            self._bytes = updated

    def _abandon_mutation(self) -> None:
        with self._lock:
            if self._active_mutations > 0:
                self._active_mutations -= 1
            self._mutation_version += 1
            self._uncertain = True

    def reconcile(self) -> SpoolBacklogReconciliation:
        with self._lock:
            start_version = self._mutation_version
            start_active = self._active_mutations
            require_directory = self._bytes > 0
        try:
            observed = spool_backlog_bytes(
                self.root,
                definition_id=self.definition_id,
                require_directory=require_directory,
            )
        except (StorageMountError, OSError):
            # Retain all durable deltas and the per-frame guard. Require a
            # fresh measurement for supervision until a clean scan applies.
            with self._lock:
                self._scan_failed = True
            raise
        with self._lock:
            tracked_before = self._bytes
            applied = (
                start_active == 0
                and self._active_mutations == 0
                and self._mutation_version == start_version
            )
            if applied:
                # A concurrent older scan may no longer replace this one.
                self._mutation_version += 1
                self._bytes = observed
                self._uncertain = False
                self._scan_failed = False
            tracked_after = self._bytes
        return SpoolBacklogReconciliation(
            tracked_bytes_before=tracked_before,
            observed_bytes=observed,
            tracked_bytes_after=tracked_after,
            drift_bytes=observed - tracked_before,
            applied=applied,
        )


def require_spool_capacity(
    *,
    root: Path,
    max_backlog_bytes: int,
    next_frame_bytes: int,
    definition_id: str | None = None,
) -> None:
    limit = int(max_backlog_bytes)
    incoming = int(next_frame_bytes)
    if limit <= 0 or incoming < 0:
        raise ValueError("market_spool_invalid: backlog bound and frame size are invalid")
    current = spool_backlog_bytes(root, definition_id=definition_id)
    if current + incoming > limit:
        raise SpoolBackpressureError(
            "market_spool_backpressure: frame would exceed bounded local backlog "
            f"current_bytes={current} next_frame_bytes={incoming} max_backlog_bytes={limit}"
        )


class DurableRawSpoolSegment:
    """Append-only fsynced JSONL WAL segment with crash-tail recovery."""

    def __init__(
        self,
        *,
        root: Path,
        definition_id: str,
        session_id: str,
        connection_epoch: int,
        segment_ordinal: int = 0,
        create: bool = True,
        backlog_tracker: SpoolBacklogTracker | None = None,
    ) -> None:
        self.root = Path(root)
        self.definition_id = str(definition_id or "").strip()
        self.session_id = str(session_id or "").strip()
        self.connection_epoch = int(connection_epoch)
        self.segment_ordinal = int(segment_ordinal)
        self.backlog_tracker = backlog_tracker
        if self.backlog_tracker is not None and not self.backlog_tracker.owns(
            root=self.root,
            definition_id=self.definition_id,
        ):
            raise ValueError(
                "market_spool_invalid: backlog tracker scope does not match segment"
            )
        self.spool_segment_id = build_spool_segment_id(
            definition_id=self.definition_id,
            session_id=self.session_id,
            connection_epoch=self.connection_epoch,
            segment_ordinal=self.segment_ordinal,
        )
        directory = (
            self.root
            / _safe_component(self.definition_id)
            / _safe_component(self.session_id)
            / f"epoch={self.connection_epoch}"
        )
        require_configured_working_mount(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self.open_path = directory / f"{self.spool_segment_id}.open"
        self.sealed_path = directory / f"{self.spool_segment_id}.sealed"
        self.ack_path = directory / f"{self.spool_segment_id}.ack.json"
        self._descriptor: int | None = None
        self._current_bytes = 0
        self._record_count = 0
        self._last_receive_ordinal = 0
        self._acknowledged_spool_discarded = False
        self.recovery_evidence: SpoolRecoveryEvidence | None = None
        if self.sealed_path.exists() and create:
            raise RuntimeError(
                f"market_spool_sealed: segment={self.spool_segment_id}"
            )
        if create:
            self._open_or_create()

    @classmethod
    def from_path(
        cls, path: Path, *, repair_open_tail: bool = True,
    ) -> "DurableRawSpoolSegment":
        """Inspect the validated prefix. Discovery must defer repair until admission."""
        source = Path(path)
        header, rows, truncated = _read_spool_file(
            source, repair_tail=repair_open_tail and source.suffix == ".open",
        )
        if truncated and source.suffix != ".open":
            raise RuntimeError("market_spool_corrupt: sealed segment has an incomplete tail")
        segment = cls(
            root=_infer_spool_root(source, header),
            definition_id=str(header["definition_id"]),
            session_id=str(header["session_id"]),
            connection_epoch=int(header["connection_epoch"]),
            segment_ordinal=int(header["segment_ordinal"]),
            create=False,
        )
        if header.get("spool_segment_id") != segment.spool_segment_id:
            raise RuntimeError("market_spool_corrupt: unexpected header identity")
        segment._current_bytes = source.stat().st_size
        segment._record_count = len(rows)
        segment._last_receive_ordinal = (
            int(rows[-1]["receive_ordinal"]) if rows else 0
        )
        segment.recovery_evidence = SpoolRecoveryEvidence(
            spool_segment_id=segment.spool_segment_id,
            path=source,
            recovered_record_count=len(rows),
            truncated_tail_bytes=truncated,
            last_receive_ordinal=segment._last_receive_ordinal,
            first_receive_ordinal=int(rows[0]["receive_ordinal"]) if rows else 0,
        )
        return segment

    def _open_or_create(self) -> None:
        existed = self.open_path.exists()
        if existed:
            before = self.open_path.stat().st_size
            if self.backlog_tracker is not None:
                self.backlog_tracker._begin_mutation()
            try:
                evidence = self.recover_open_tail()
                after = self.open_path.stat().st_size
            except BaseException:
                if self.backlog_tracker is not None:
                    self.backlog_tracker._abandon_mutation()
                raise
            else:
                if self.backlog_tracker is not None:
                    self.backlog_tracker._finish_mutation(after - before)
            self.recovery_evidence = evidence
            self._record_count = evidence.recovered_record_count
            self._last_receive_ordinal = evidence.last_receive_ordinal
            self._current_bytes = after
        flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT
        self._descriptor = os.open(self.open_path, flags, 0o600)
        if not existed:
            header = {
                "record_kind": "header",
                "schema_version": SPOOL_SCHEMA_VERSION,
                "spool_segment_id": self.spool_segment_id,
                "definition_id": self.definition_id,
                "session_id": self.session_id,
                "connection_epoch": self.connection_epoch,
                "segment_ordinal": self.segment_ordinal,
                "created_at": datetime.now(UTC).isoformat(),
            }
            self._write_line(_canonical_json_bytes(header) + b"\n")
            _fsync_directory(self.open_path.parent)

    @property
    def record_count(self) -> int:
        return self._record_count

    @property
    def current_bytes(self) -> int:
        return self._current_bytes

    def _write_line(self, payload: bytes) -> None:
        if self._descriptor is None:
            raise RuntimeError("market_spool_closed: append rejected")
        if self.backlog_tracker is not None:
            self.backlog_tracker._begin_mutation()
        offset = 0
        try:
            while offset < len(payload):
                written = os.write(self._descriptor, payload[offset:])
                if written <= 0:
                    raise OSError("market_spool_write_failed: zero-byte write")
                offset += written
            os.fsync(self._descriptor)
        except BaseException:
            if self.backlog_tracker is not None:
                self.backlog_tracker._abandon_mutation()
            raise
        self._current_bytes += offset
        if self.backlog_tracker is not None:
            self.backlog_tracker._finish_mutation(offset)

    def append(self, record: RawStreamRecord) -> None:
        if record.spool_segment_id != self.spool_segment_id:
            raise ValueError("market_spool_invalid: record belongs to another segment")
        if (
            record.definition_id != self.definition_id
            or record.session_id != self.session_id
            or record.connection_epoch != self.connection_epoch
        ):
            raise ValueError("market_spool_invalid: record source identity mismatch")
        if record.receive_ordinal <= self._last_receive_ordinal:
            raise ValueError(
                "market_spool_invalid: receive ordinals must be strictly increasing"
            )
        payload = {
            "record_kind": "raw_frame",
            "schema_version": SPOOL_SCHEMA_VERSION,
            "raw_record_id": record.raw_record_id,
            "spool_segment_id": record.spool_segment_id,
            "definition_id": record.definition_id,
            "session_id": record.session_id,
            "connection_epoch": record.connection_epoch,
            "receive_ordinal": record.receive_ordinal,
            "received_at": record.received_at.isoformat(),
            "provider": record.provider,
            "venue": record.venue,
            "provider_product_id": record.provider_product_id,
            "requested_channel": record.requested_channel,
            "observed_channel": record.observed_channel,
            "raw_frame_base64": base64.b64encode(record.raw_frame).decode("ascii"),
            "raw_frame_sha256": record.raw_frame_sha256,
        }
        self._write_line(_canonical_json_bytes(payload) + b"\n")
        self._record_count += 1
        self._last_receive_ordinal = record.receive_ordinal

    def close(self) -> None:
        if self._descriptor is None:
            return
        os.fsync(self._descriptor)
        os.close(self._descriptor)
        self._descriptor = None

    def seal(self) -> Path:
        if self._record_count <= 0:
            raise ValueError("market_spool_empty: cannot seal an empty segment")
        self.close()
        if self.sealed_path.exists() and not self.open_path.exists():
            return self.sealed_path
        if self.sealed_path.exists():
            if _sha256_file(self.sealed_path) != _sha256_file(self.open_path):
                raise RuntimeError("market_spool_conflict: sealed segment differs")
            return self.sealed_path
        if self.backlog_tracker is not None:
            self.backlog_tracker._begin_mutation()
        try:
            os.replace(self.open_path, self.sealed_path)
            _fsync_directory(self.sealed_path.parent)
        except BaseException:
            if self.backlog_tracker is not None:
                self.backlog_tracker._abandon_mutation()
            raise
        if self.backlog_tracker is not None:
            self.backlog_tracker._finish_mutation(0)
        return self.sealed_path

    def records(self) -> Iterator[RawStreamRecord]:
        path = self.sealed_path if self.sealed_path.exists() else self.open_path
        _header, rows, tail = _read_spool_file(path, repair_tail=False)
        if tail:
            raise RuntimeError("market_spool_corrupt: incomplete tail")
        for row in rows:
            yield _raw_record_from_spool_row(row)

    def recover_open_tail(self) -> SpoolRecoveryEvidence:
        if not self.open_path.exists():
            raise FileNotFoundError(self.open_path)
        _header, rows, truncated = _read_spool_file(
            self.open_path, repair_tail=True
        )
        return SpoolRecoveryEvidence(
            spool_segment_id=self.spool_segment_id,
            path=self.open_path,
            recovered_record_count=len(rows),
            truncated_tail_bytes=truncated,
            last_receive_ordinal=(int(rows[-1]["receive_ordinal"]) if rows else 0),
            first_receive_ordinal=int(rows[0]["receive_ordinal"]) if rows else 0,
        )

    def mark_database_acknowledged(
        self, *, manifest_id: str, object_key: str, object_sha256: str
    ) -> None:
        """Write a disposable local projection only after DB mapping commit."""

        payload = {
            "schema_version": "market.raw_spool_ack.v1",
            "spool_segment_id": self.spool_segment_id,
            "manifest_id": str(manifest_id),
            "object_key": str(object_key),
            "object_sha256": str(object_sha256),
            "acknowledged_at": datetime.now(UTC).isoformat(),
        }
        temporary = self.ack_path.with_suffix(".partial")
        with temporary.open("wb") as handle:
            handle.write(_canonical_json_bytes(payload) + b"\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, self.ack_path)
        _fsync_directory(self.ack_path.parent)

    def discard_acknowledged_spool(self) -> None:
        """Remove acknowledged local WAL, then its disposable acknowledgement."""

        if not self.ack_path.exists():
            if (
                self._acknowledged_spool_discarded
                and not self.open_path.exists()
                and not self.sealed_path.exists()
            ):
                # Retry the directory sync if ACK unlink succeeded before an error.
                _fsync_directory(self.ack_path.parent)
                return
            raise RuntimeError(
                "market_spool_cleanup_forbidden: database acknowledgement is missing"
            )
        if self.open_path.exists():
            raise RuntimeError(
                "market_spool_cleanup_forbidden: open segment cannot be discarded"
            )
        if self.sealed_path.exists():
            discarded_bytes = self.sealed_path.stat().st_size
            if self.backlog_tracker is not None:
                self.backlog_tracker._begin_mutation(acknowledged_cleanup=True)
            try:
                self.sealed_path.unlink()
                _fsync_directory(self.sealed_path.parent)
            except BaseException:
                if self.backlog_tracker is not None:
                    self.backlog_tracker._abandon_mutation()
                raise
            self._current_bytes = 0
            if self.backlog_tracker is not None:
                self.backlog_tracker._finish_mutation(-discarded_bytes)
        else:
            # A previous attempt may have unlinked the WAL before its sync failed.
            _fsync_directory(self.sealed_path.parent)
        self._current_bytes = 0
        self._acknowledged_spool_discarded = True
        self.ack_path.unlink()
        _fsync_directory(self.ack_path.parent)

    def discard_empty_open(self) -> None:
        """Remove a header-only segment without weakening acknowledged cleanup."""

        if self._record_count > 0:
            raise RuntimeError(
                "market_spool_cleanup_forbidden: non-empty open segment cannot be discarded"
            )
        self.close()
        discarded_bytes = self.open_path.stat().st_size
        if discarded_bytes != self._current_bytes:
            raise RuntimeError("market_spool_cleanup_forbidden: spool size changed")
        # A complete frame can be on disk before fsync confirms the append.
        # Check the file without repairing it or trusting the in-memory count.
        header, rows, truncated = _read_spool_file(self.open_path, repair_tail=False)
        if rows or truncated or header.get("spool_segment_id") != self.spool_segment_id:
            raise RuntimeError("market_spool_cleanup_forbidden: expected only the original header")
        if self.backlog_tracker is not None:
            self.backlog_tracker._begin_mutation()
        try:
            self.open_path.unlink()
            _fsync_directory(self.open_path.parent)
        except BaseException:
            if self.backlog_tracker is not None:
                self.backlog_tracker._abandon_mutation()
            raise
        self._current_bytes = 0
        if self.backlog_tracker is not None:
            self.backlog_tracker._finish_mutation(-discarded_bytes)


def _infer_spool_root(path: Path, header: Mapping[str, Any]) -> Path:
    expected_tail = Path(
        _safe_component(str(header["definition_id"])),
        _safe_component(str(header["session_id"])),
        f"epoch={int(header['connection_epoch'])}",
        path.name,
    )
    root = path
    for _part in expected_tail.parts:
        root = root.parent
    return root


def _read_spool_file(
    path: Path, *, repair_tail: bool
) -> tuple[Mapping[str, Any], list[Mapping[str, Any]], int]:
    require_configured_working_mount(path, require_writable=repair_tail)
    raw = Path(path).read_bytes()
    truncated = 0
    if raw and not raw.endswith(b"\n"):
        final_newline = raw.rfind(b"\n")
        if final_newline < 0:
            raise RuntimeError("market_spool_corrupt: missing complete header")
        truncated = len(raw) - final_newline - 1
        raw = raw[: final_newline + 1]
    header, rows = _parse_spool_bytes(raw)
    for _ in _validated_spool_records(header, rows):
        pass
    if truncated and repair_tail:
        with Path(path).open("r+b") as handle:
            if os.fstat(handle.fileno()).st_size != len(raw) + truncated:
                raise RuntimeError("market_spool_corrupt: spool changed during repair")
            handle.truncate(len(raw))
            handle.flush()
            os.fsync(handle.fileno())
        _fsync_directory(Path(path).parent)
    return header, rows, truncated


def _parse_spool_bytes(raw: bytes) -> tuple[Mapping[str, Any], list[Mapping[str, Any]]]:
    parsed: list[Mapping[str, Any]] = []
    for ordinal, line in enumerate(raw.splitlines()):
        try:
            value = json.loads(line)
        except json.JSONDecodeError as exc:
            raise RuntimeError(
                f"market_spool_corrupt: invalid JSON line={ordinal + 1}"
            ) from exc
        if not isinstance(value, Mapping):
            raise RuntimeError("market_spool_corrupt: line must be an object")
        parsed.append(value)
    if not parsed or parsed[0].get("record_kind") != "header":
        raise RuntimeError("market_spool_corrupt: header is missing")
    header = parsed[0]
    if header.get("schema_version") != SPOOL_SCHEMA_VERSION:
        raise RuntimeError("market_spool_corrupt: schema version mismatch")
    return header, parsed[1:]


def _validated_spool_records(header, rows) -> Iterator[RawStreamRecord]:
    previous_ordinal = 0
    for row in rows:
        if row.get("record_kind") != "raw_frame":
            raise RuntimeError("market_spool_corrupt: unexpected record kind")
        record = _raw_record_from_spool_row(row)
        if record.spool_segment_id != header.get("spool_segment_id"):
            raise RuntimeError("market_spool_corrupt: segment identity mismatch")
        if record.receive_ordinal <= previous_ordinal:
            raise RuntimeError("market_spool_corrupt: receive ordinal is not increasing")
        previous_ordinal = record.receive_ordinal
        yield record


def read_sealed_spool_bytes(raw: bytes) -> tuple[Mapping[str, Any], list[RawStreamRecord]]:
    """Validate immutable copied bytes without consulting or repairing a live spool path."""
    if not raw.endswith(b"\n"):
        raise RuntimeError("market_spool_corrupt: sealed segment has an incomplete tail")
    header, rows = _parse_spool_bytes(raw)
    if not rows:
        raise RuntimeError("market_spool_corrupt: sealed segment is empty")
    return header, list(_validated_spool_records(header, rows))


def _raw_record_from_spool_row(row: Mapping[str, Any]) -> RawStreamRecord:
    try:
        frame = base64.b64decode(str(row["raw_frame_base64"]), validate=True)
    except Exception as exc:  # noqa: BLE001 - normalized as corrupt evidence
        raise RuntimeError("market_spool_corrupt: invalid frame encoding") from exc
    return RawStreamRecord(
        raw_record_id=str(row["raw_record_id"]),
        spool_segment_id=str(row["spool_segment_id"]),
        definition_id=str(row["definition_id"]),
        session_id=str(row["session_id"]),
        connection_epoch=int(row["connection_epoch"]),
        receive_ordinal=int(row["receive_ordinal"]),
        received_at=str(row["received_at"]),
        provider=str(row["provider"]),
        venue=str(row["venue"]),
        provider_product_id=str(row["provider_product_id"]),
        requested_channel=str(row["requested_channel"]),
        observed_channel=str(row["observed_channel"]),
        raw_frame=frame,
        raw_frame_sha256=str(row["raw_frame_sha256"]),
    )


class FilesystemRawArchiveObjectStore:
    """Local immutable object-store semantics for implementation and tests."""

    def __init__(self, root: Path, *, writable: bool = True) -> None:
        self.shared_group = get_settings().storage.archive_shared_group_id
        self.root = Path(root).resolve()
        self.writable = writable
        require_configured_archive_mount(self.root, require_writable=writable)
        if self.shared_group is not None:
            if Path(root).absolute() != self.root:
                raise PermissionError("market_archive_shared_root_alias")
            # Shared publication is explicit and only accepts an operator-prepared
            # root. Never repair existing directories/files in a runtime path.
            self._shared_directory(self.root)
            if self.shared_group not in {os.getegid(), *os.getgroups()}:
                raise PermissionError("market_archive_shared_group_membership_required")
        elif writable:
            self.root.mkdir(parents=True, exist_ok=True)
        elif not self.root.is_dir():
            raise FileNotFoundError(f"market_archive_root_missing: root={self.root}")

    def _shared_directory(self, path: Path) -> None:
        info = path.lstat()
        if (not stat.S_ISDIR(info.st_mode) or info.st_gid != self.shared_group
                or stat.S_IMODE(info.st_mode) != 0o2770):
            raise PermissionError(f"market_archive_shared_directory_invalid: path={path}")

    def _prepare_parent(self, destination: Path) -> None:
        if self.shared_group is None:
            destination.parent.mkdir(parents=True, exist_ok=True)
            return
        self._shared_directory(self.root)
        parent = self.root
        for component in destination.relative_to(self.root).parts[:-1]:
            parent = parent / component
            try:
                parent.mkdir(mode=0o2770)
            except FileExistsError:
                pass
            else:
                # Only the directory just created by this process is adjusted;
                # an existing private or malformed path is never widened.
                fd = os.open(parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
                try:
                    info = os.fstat(fd)
                    if info.st_uid != os.geteuid() or info.st_gid != self.shared_group:
                        raise PermissionError("market_archive_shared_new_directory_owner")
                    os.fchmod(fd, 0o2770)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                _fsync_directory(parent.parent)
            self._shared_directory(parent)

    def _shared_object(self, path: Path) -> None:
        if self.shared_group is None:
            return
        info = path.lstat()
        if (not stat.S_ISREG(info.st_mode) or info.st_gid != self.shared_group
                or stat.S_IMODE(info.st_mode) != 0o640):
            raise PermissionError(f"market_archive_shared_object_invalid: path={path}")

    def local_path(self, object_key: str) -> Path:
        parts = Path(str(object_key or "")).parts
        if not parts or any(part in {"", ".", ".."} for part in parts):
            raise ValueError("market_archive_invalid: object key is unsafe")
        unresolved = self.root / Path(*parts)
        target = unresolved.resolve()
        if self.shared_group is not None and target != unresolved:
            raise PermissionError("market_archive_shared_object_alias")
        if self.root not in target.parents:
            raise ValueError("market_archive_invalid: object key escapes root")
        require_configured_archive_mount(target, require_writable=False)
        return target

    def put_verified(
        self, *, object_key: str, source_path: Path, expected_sha256: str,
        check_budget: Callable[[], None] | None = None
    ) -> ArchiveObjectAcknowledgement:
        with archive_namespace(self.root):
            return self._put_verified(object_key=object_key, source_path=source_path,
                expected_sha256=expected_sha256, check_budget=check_budget)

    def _put_verified(
        self, *, object_key: str, source_path: Path, expected_sha256: str,
        check_budget: Callable[[], None] | None = None
    ) -> ArchiveObjectAcknowledgement:
        if not self.writable:
            raise PermissionError("market_archive_read_only: publication is disabled")
        if check_budget is not None and not callable(check_budget):
            raise ValueError("market_archive_budget_check_invalid")
        check = check_budget or (lambda: None)
        check()
        source = Path(source_path)
        expected = str(expected_sha256 or "").strip().lower()
        if _sha256_file(source, check_budget=check_budget) != expected:
            raise ValueError("market_archive_upload_invalid: source checksum mismatch")
        destination = self.local_path(object_key)
        require_configured_archive_mount(destination)
        self._prepare_parent(destination)
        if destination.exists():
            self._shared_object(destination)
            existing_hash = _sha256_file(destination, check_budget=check_budget)
            if existing_hash != expected:
                raise RuntimeError(
                    "market_archive_object_conflict: immutable key has different bytes"
                )
            # A competing publisher may have linked the object but not yet
            # synced the directory. Reuse must itself establish a durable ack.
            _fsync_directory(destination.parent)
            check()
            return ArchiveObjectAcknowledgement(
                object_key=str(object_key),
                object_uri=f"market-archive://{object_key}",
                sha256=expected,
                byte_count=destination.stat().st_size,
                acknowledged_at=datetime.now(UTC),
                reused_existing=True,
            )
        check()
        descriptor, temporary_path = tempfile.mkstemp(
            prefix=f".{destination.name}.", suffix=".partial", dir=destination.parent
        )
        temporary = Path(temporary_path)
        reused_existing = False
        try:
            with os.fdopen(descriptor, "wb") as target, source.open("rb") as source_handle:
                if check_budget is None:
                    shutil.copyfileobj(source_handle, target, length=1024 * 1024)
                else:
                    while True:
                        check()
                        data = source_handle.read(1024 * 1024)
                        if not data:
                            break
                        target.write(data)
                target.flush()
                if self.shared_group is not None:
                    if os.fstat(target.fileno()).st_gid != self.shared_group:
                        raise PermissionError("market_archive_shared_new_object_group")
                    # The inode is prepared before atomic publication; no world
                    # access, executable bits, or group write permission.
                    os.fchmod(target.fileno(), 0o640)
                os.fsync(target.fileno())
            if _sha256_file(temporary, check_budget=check_budget) != expected:
                raise RuntimeError("market_archive_upload_invalid: copied checksum mismatch")
            # Linking is atomic create-if-absent on this same filesystem. A
            # check followed by replace could overwrite a concurrent publisher.
            check()
            try:
                os.link(temporary, destination)
            except FileExistsError:
                self._shared_object(destination)
                if _sha256_file(destination, check_budget=check_budget) != expected:
                    raise RuntimeError(
                        "market_archive_object_conflict: immutable key has different bytes"
                    ) from None
                reused_existing = True
            _fsync_directory(destination.parent)
        finally:
            if temporary.exists():
                temporary.unlink()
        self._shared_object(destination)
        if _sha256_file(destination, check_budget=check_budget) != expected:
            raise RuntimeError("market_archive_upload_invalid: acknowledgement checksum mismatch")
        check()
        return ArchiveObjectAcknowledgement(
            object_key=str(object_key),
            object_uri=f"market-archive://{object_key}",
            sha256=expected,
            byte_count=destination.stat().st_size,
            acknowledged_at=datetime.now(UTC),
            reused_existing=reused_existing,
        )

    def delete_verified(
        self, *, object_key: str, expected_sha256: str, allow_missing: bool = False
    ) -> ArchiveObjectDeletionAcknowledgement:
        with archive_namespace(self.root):
            return self._delete_verified(object_key=object_key,
                expected_sha256=expected_sha256, allow_missing=allow_missing)

    def _delete_verified(
        self, *, object_key: str, expected_sha256: str, allow_missing: bool = False
    ) -> ArchiveObjectDeletionAcknowledgement:
        if not self.writable:
            raise PermissionError("market_archive_read_only: deletion is disabled")
        expected = str(expected_sha256 or "").strip().lower()
        target = self.local_path(object_key)
        require_configured_archive_mount(target)
        if not target.exists():
            if not allow_missing:
                raise FileNotFoundError(
                    f"market_archive_object_missing: object_key={object_key}"
                )
            return ArchiveObjectDeletionAcknowledgement(
                object_key=str(object_key),
                sha256=expected,
                byte_count=0,
                deleted_at=datetime.now(UTC),
                already_absent=True,
            )
        observed = _sha256_file(target)
        if observed != expected:
            raise RuntimeError(
                "market_archive_delete_forbidden: checksum mismatch "
                f"object_key={object_key} expected={expected} observed={observed}"
            )
        byte_count = target.stat().st_size
        target.unlink()
        _fsync_directory(target.parent)
        if target.exists():
            raise RuntimeError(
                f"market_archive_delete_failed: object_key={object_key}"
            )
        return ArchiveObjectDeletionAcknowledgement(
            object_key=str(object_key),
            sha256=expected,
            byte_count=byte_count,
            deleted_at=datetime.now(UTC),
        )


def archive_object_key(
    *, record: RawStreamRecord, spool_segment_id: str, captured_date: str | None = None
) -> str:
    date = captured_date or record.received_at.date().isoformat()
    return "/".join(
        (
            "raw",
            f"provider={_safe_component(record.provider.lower())}",
            f"venue={_safe_component(record.venue.lower())}",
            f"channel={_safe_component(record.requested_channel)}",
            f"product={_safe_component(record.provider_product_id)}",
            f"date={_safe_component(date)}",
            f"session={_safe_component(record.session_id)}",
            f"epoch={record.connection_epoch}",
            f"{_safe_component(spool_segment_id)}.parquet",
        )
    )


def encode_spool_segment_to_parquet(
    segment: DurableRawSpoolSegment, *, temporary_directory: Path | None = None
) -> EncodedRawArchive:
    """Encode a sealed segment deterministically as typed Parquet/ZSTD."""

    if not segment.sealed_path.exists():
        raise ValueError("market_archive_invalid: spool segment must be sealed")
    return encode_raw_records_to_parquet(
        tuple(segment.records()),
        archive_segment_id=segment.spool_segment_id,
        temporary_directory=temporary_directory,
    )


def _raw_archive_schema(segment_id: str):
    import pyarrow as pa

    schema = pa.schema(
        [
            pa.field("raw_record_id", pa.string(), nullable=False),
            pa.field("spool_segment_id", pa.string(), nullable=False),
            pa.field("definition_id", pa.string(), nullable=False),
            pa.field("session_id", pa.string(), nullable=False),
            pa.field("connection_epoch", pa.int64(), nullable=False),
            pa.field("receive_ordinal", pa.int64(), nullable=False),
            pa.field("received_at", pa.timestamp("us", tz="UTC"), nullable=False),
            pa.field("provider", pa.string(), nullable=False),
            pa.field("venue", pa.string(), nullable=False),
            pa.field("provider_product_id", pa.string(), nullable=False),
            pa.field("requested_channel", pa.string(), nullable=False),
            pa.field("observed_channel", pa.string(), nullable=False),
            pa.field("raw_frame", pa.binary(), nullable=False),
            pa.field("raw_frame_sha256", pa.string(), nullable=False),
        ],
        metadata={
            b"schema_version": RAW_ARCHIVE_SCHEMA_VERSION.encode("ascii"),
            b"spool_segment_id": segment_id.encode("ascii"),
        },
    )
    return schema


def encode_raw_records_to_parquet(
    records: Iterable[RawStreamRecord],
    *,
    archive_segment_id: str,
    temporary_directory: Path | None = None,
) -> EncodedRawArchive:
    """Encode one ordered logical raw range without changing record identity."""

    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover - project dependency guard
        raise RuntimeError("market_archive_requires_pyarrow") from exc
    rows = tuple(records)
    segment_id = str(archive_segment_id or "").strip()
    if not rows or not segment_id:
        raise ValueError("market_archive_invalid: no records")
    scope = {
        (
            row.definition_id,
            row.session_id,
            row.connection_epoch,
            row.provider,
            row.venue,
            row.provider_product_id,
            row.requested_channel,
        )
        for row in rows
    }
    if len(scope) != 1:
        raise ValueError("market_archive_invalid: records cross archive scope")
    ordinals = [row.receive_ordinal for row in rows]
    if ordinals != sorted(set(ordinals)):
        raise ValueError("market_archive_invalid: records are not strictly ordered")
    schema = _raw_archive_schema(segment_id)
    table = pa.Table.from_pylist(
        [
            {
                "raw_record_id": record.raw_record_id,
                "spool_segment_id": record.spool_segment_id,
                "definition_id": record.definition_id,
                "session_id": record.session_id,
                "connection_epoch": record.connection_epoch,
                "receive_ordinal": record.receive_ordinal,
                "received_at": record.received_at,
                "provider": record.provider,
                "venue": record.venue,
                "provider_product_id": record.provider_product_id,
                "requested_channel": record.requested_channel,
                "observed_channel": record.observed_channel,
                "raw_frame": record.raw_frame,
                "raw_frame_sha256": record.raw_frame_sha256,
            }
            for record in rows
        ],
        schema=schema,
    )
    temporary_root = Path(temporary_directory) if temporary_directory else Path(tempfile.gettempdir())
    require_configured_staging_mount(temporary_root)
    temporary_root.mkdir(parents=True, exist_ok=True)
    descriptor, raw_path = tempfile.mkstemp(
        prefix=f"{segment_id}.", suffix=".parquet", dir=temporary_root
    )
    os.close(descriptor)
    path = Path(raw_path)
    try:
        pq.write_table(
            table,
            path,
            compression=RAW_ARCHIVE_COMPRESSION,
            use_dictionary=True,
            write_statistics=True,
            data_page_version="2.0",
        )
        with path.open("rb") as handle:
            os.fsync(handle.fileno())
        replayed = read_raw_archive_parquet(path)
        if [item.raw_record_id for item in replayed] != [
            item.raw_record_id for item in rows
        ]:
            raise RuntimeError("market_archive_encode_invalid: replay identity mismatch")
    except Exception:
        if path.exists():
            path.unlink()
        raise
    content_fingerprint = raw_archive_content_fingerprint(
        raw_record_ids=(record.raw_record_id for record in rows),
        raw_frame_sha256=(record.raw_frame_sha256 for record in rows),
    )
    return EncodedRawArchive(
        spool_segment_id=segment_id,
        path=path,
        sha256=_sha256_file(path),
        content_fingerprint=content_fingerprint,
        byte_count=path.stat().st_size,
        record_count=len(rows),
        first_receive_ordinal=rows[0].receive_ordinal,
        last_receive_ordinal=rows[-1].receive_ordinal,
        first_received_at=rows[0].received_at,
        last_received_at=rows[-1].received_at,
    )


def publish_compacted_raw_archives(
    source_paths: Iterable[Path],
    *,
    object_store: RawArchiveObjectStore,
    temporary_directory: Path | None = None,
) -> tuple[EncodedRawArchive, ArchiveObjectAcknowledgement, tuple[RawStreamRecord, ...]]:
    """Compact two or more verified immutable objects into one immutable range."""

    sources = tuple(Path(path) for path in source_paths)
    if len(sources) < 2:
        raise ValueError("market_archive_compaction_invalid: at least two sources required")
    decoded = [tuple(read_raw_archive_parquet(path)) for path in sources]
    if any(not rows for rows in decoded):
        raise ValueError("market_archive_compaction_invalid: empty source object")
    decoded.sort(key=lambda rows: rows[0].receive_ordinal)
    for previous, current in zip(decoded, decoded[1:]):
        if previous[-1].receive_ordinal + 1 != current[0].receive_ordinal:
            raise ValueError(
                "market_archive_compaction_invalid: source ranges are not contiguous"
            )
    records = tuple(record for source in decoded for record in source)
    compact_identity = hashlib.sha256(
        _canonical_json_bytes(
            {
                "schema_version": "market.raw_archive_compaction_identity.v1",
                "raw_record_ids": [record.raw_record_id for record in records],
                "raw_frame_sha256": [record.raw_frame_sha256 for record in records],
            }
        )
    ).hexdigest()
    archive_segment_id = f"compact_{compact_identity}"
    encoded = encode_raw_records_to_parquet(
        records,
        archive_segment_id=archive_segment_id,
        temporary_directory=temporary_directory,
    )
    key = archive_object_key(
        record=records[0],
        spool_segment_id=archive_segment_id,
    )
    try:
        acknowledgement = object_store.put_verified(
            object_key=key,
            source_path=encoded.path,
            expected_sha256=encoded.sha256,
        )
    finally:
        if encoded.path.exists():
            encoded.path.unlink()
    replayed = tuple(read_raw_archive_parquet(object_store.local_path(key)))
    if replayed != records:
        raise RuntimeError("market_archive_compaction_invalid: replacement replay differs")
    return encoded, acknowledgement, records


@dataclass(frozen=True)
class RawArchiveReadLimits:
    max_rows: int = 1_000_000
    max_file_bytes: int = 1024**3
    max_logical_bytes: int = 2 * 1024**3
    max_row_group_bytes: int = 256 * 1024**2
    batch_rows: int = 128

    def __post_init__(self):
        for name in self.__dataclass_fields__:
            if type(getattr(self, name)) is not int or getattr(self, name) <= 0:
                raise ValueError(f"market_archive_read_limit_invalid: field={name}")


def iter_raw_archive_parquet(path: Path, *, limits: RawArchiveReadLimits) -> Iterator[RawStreamRecord]:
    """Decode bounded batches; caller must exhaust the iterator to prove an object.

    This validates raw identities and ordering, not the external manifest hash.
    Retention also verifies current object checksums and exact database mappings.
    """
    yield from _iter_raw_archive_parquet(path, limits=limits)


@contextmanager
def _open_raw_archive_parquet(path: Path, *, limits: RawArchiveReadLimits | None, check_budget=None):
    try:
        import pyarrow.parquet as pq
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError("market_archive_requires_pyarrow") from exc
    # Read one physical file. Dataset discovery would reinterpret object-layout
    # components such as ``provider=coinbase`` as Hive partition columns.
    if check_budget is not None:
        check_budget()
    if limits is not None and Path(path).stat().st_size > limits.max_file_bytes:
        raise RuntimeError("market_archive_read_file_budget_exceeded")
    with pq.ParquetFile(Path(path), page_checksum_verification=True,
                        thrift_string_size_limit=8 * 1024**2, thrift_container_size_limit=100_000) as parquet:
        metadata = parquet.schema_arrow.metadata or {}
        if metadata.get(b"schema_version") != RAW_ARCHIVE_SCHEMA_VERSION.encode("ascii"):
            raise RuntimeError("market_archive_replay_invalid: schema version mismatch")
        if limits is not None:
            if not parquet.schema_arrow.remove_metadata().equals(_raw_archive_schema("").remove_metadata()):
                raise RuntimeError("market_archive_replay_invalid: raw schema differs")
            if parquet.metadata.num_rows > limits.max_rows:
                raise RuntimeError("market_archive_read_row_budget_exceeded")
            declared_bytes = 0
            for index in range(parquet.metadata.num_row_groups):
                if check_budget is not None:
                    check_budget()
                group = parquet.metadata.row_group(index)
                group_bytes = sum(group.column(column).total_uncompressed_size for column in range(group.num_columns))
                if any(group.column(column).compression != "ZSTD" for column in range(group.num_columns)):
                    raise RuntimeError("market_archive_replay_invalid: compression differs")
                if group_bytes > limits.max_row_group_bytes:
                    raise RuntimeError("market_archive_read_row_group_budget_exceeded")
                declared_bytes += group_bytes
                if declared_bytes > limits.max_logical_bytes:
                    raise RuntimeError("market_archive_read_logical_budget_exceeded")
        yield parquet


def read_raw_archive_content_fingerprint(path: Path, *, limits: RawArchiveReadLimits,
                                         check_budget=None) -> str:
    """Hash every physical row's identity columns in bounded batches.

    This is an additional manifest check, not a substitute for decoding and
    validating RawStreamRecord or verifying the file checksum. Separate narrow
    column passes preserve v1 JSON ordering without retaining all IDs in memory
    or decoding large frame payloads a second time.
    """
    with _open_raw_archive_parquet(path, limits=limits, check_budget=check_budget) as parquet:
        logical_bytes = 0

        def values(column):
            nonlocal logical_bytes
            count = 0
            for batch in parquet.iter_batches(batch_size=limits.batch_rows, columns=[column], use_threads=False):
                if check_budget is not None:
                    check_budget()
                logical_bytes += batch.nbytes
                if batch.nbytes > limits.max_row_group_bytes or logical_bytes > limits.max_logical_bytes:
                    raise RuntimeError("market_archive_read_logical_budget_exceeded")
                for value in batch.column(0).to_pylist():
                    count += 1
                    if count > limits.max_rows:
                        raise RuntimeError("market_archive_read_row_budget_exceeded")
                    yield value
            if count != parquet.metadata.num_rows:
                raise RuntimeError("market_archive_replay_invalid: record count mismatch")

        return raw_archive_content_fingerprint(raw_record_ids=values("raw_record_id"),
                                               raw_frame_sha256=values("raw_frame_sha256"),
                                               check_budget=check_budget)


@dataclass(frozen=True)
class ValidatedRawArchiveEvidence:
    """Bounded full-object validation plus exact witness rows."""

    record_count: int
    first_receive_ordinal: int
    last_receive_ordinal: int
    decoded_logical_bytes: int
    source_scope: tuple[str, str, int]
    content_fingerprint: str
    witness_records: Mapping[int, RawStreamRecord]
    batch_count: int
    identity_spilled_to_disk: bool
    decode_seconds: float
    archive_open_seconds: float
    parquet_batch_read_seconds: float
    batch_conversion_seconds: float
    record_validation_seconds: float
    fingerprint_finalize_seconds: float


def validate_raw_archive_parquet(
    path: Path,
    *,
    limits: RawArchiveReadLimits,
    witness_indices: Iterable[int] = (),
    identity_spool_directory: Path | None = None,
    identity_memory_spool_bytes: int = 1024 * 1024,
    check_budget=None,
) -> ValidatedRawArchiveEvidence:
    """Validate every physical row while materializing exact witnesses only.

    The unchanged v1 fingerprint orders every frame hash before every record
    ID. Frame hashes stream into the digest while validated IDs are written in
    bounded batches to a spooled file. This preserves the exact commitment
    without retaining a page's identity arrays in memory or issuing two narrow
    Parquet scans.
    """
    requested = set(witness_indices)
    if any(type(index) is not int or index < 0 or index >= limits.max_rows
           for index in requested):
        raise ValueError("market_archive_witness_index_invalid")
    if type(identity_memory_spool_bytes) is not int or identity_memory_spool_bytes <= 0:
        raise ValueError("market_archive_content_identity_budget_invalid")
    spool_root = None if identity_spool_directory is None else Path(identity_spool_directory)
    if spool_root is not None:
        spool_root.mkdir(parents=True, exist_ok=True)
    max_spool_bytes = 71 * limits.max_rows
    digest = hashlib.sha256()
    digest.update(b'{"raw_frame_sha256":[')
    witnesses = {}
    prior_ordinal = count = decoded_bytes = batch_count = 0
    parquet_logical_bytes = spool_bytes = 0
    first_ordinal = last_ordinal = 0
    source_scope = None
    decode_seconds = parquet_read_seconds = conversion_seconds = 0.0
    validation_seconds = finalize_seconds = 0.0
    with tempfile.SpooledTemporaryFile(
        max_size=min(identity_memory_spool_bytes, max_spool_bytes),
        mode="w+b", dir=spool_root,
    ) as record_ids:
        open_started = perf_counter()
        with _open_raw_archive_parquet(
            path, limits=limits, check_budget=check_budget,
        ) as parquet:
            archive_open_seconds = perf_counter() - open_started
            decode_started = perf_counter()
            fields = tuple(RawStreamRecord.__dataclass_fields__)
            batches = iter(parquet.iter_batches(
                batch_size=limits.batch_rows, use_threads=False,
            ))
            while True:
                phase_started = perf_counter()
                try:
                    batch = next(batches)
                except StopIteration:
                    break
                parquet_read_seconds += perf_counter() - phase_started
                if check_budget is not None:
                    check_budget()
                batch_count += 1
                parquet_logical_bytes += batch.nbytes
                if (batch.nbytes > limits.max_row_group_bytes
                        or parquet_logical_bytes > limits.max_logical_bytes):
                    raise RuntimeError("market_archive_read_logical_budget_exceeded")
                phase_started = perf_counter()
                columns = batch.to_pydict()
                conversion_seconds += perf_counter() - phase_started
                phase_started = perf_counter()
                frame_tokens = []
                id_tokens = []
                for offset in range(batch.num_rows):
                    if check_budget is not None:
                        check_budget()
                    normalized = _validated_raw_stream_record_values(
                        *(columns[name][offset] for name in fields)
                    )
                    ordinal = normalized[5]
                    if ordinal <= prior_ordinal:
                        raise RuntimeError(
                            "market_archive_replay_invalid: record order mismatch"
                        )
                    scope = (normalized[2], normalized[3], normalized[4])
                    if source_scope is None:
                        source_scope = scope
                    elif source_scope != scope:
                        raise RuntimeError(
                            "market_archive_replay_invalid: source scope differs"
                        )
                    index = count
                    count += 1
                    if count > limits.max_rows:
                        raise RuntimeError("market_archive_read_row_budget_exceeded")
                    prior_ordinal = last_ordinal = ordinal
                    first_ordinal = first_ordinal or ordinal
                    # Match canonical lineage's existing decoded-byte budget:
                    # int64 epoch/ordinal, timestamp, eleven variable offsets,
                    # raw bytes, and every normalized string value.
                    decoded_bytes += len(normalized[12]) + 68 + sum(
                        len(value.encode("utf-8"))
                        for value in (*normalized[:4], *normalized[7:12], normalized[13])
                    )
                    if decoded_bytes > limits.max_logical_bytes:
                        raise RuntimeError(
                            "canonical_raw_lineage_decode_budget_exceeded: reduce canonical page size"
                        )
                    if index in requested:
                        witnesses[index] = RawStreamRecord(*normalized)
                    # Commit the exact physical identity columns, not their
                    # normalized record values. RawStreamRecord historically
                    # accepts case/whitespace normalization, while the v1
                    # content fingerprint detects those byte-level changes.
                    frame_tokens.append(json.dumps(
                        columns["raw_frame_sha256"][offset], ensure_ascii=True,
                        separators=(",", ":"),
                    ).encode("utf-8"))
                    id_tokens.append(json.dumps(
                        columns["raw_record_id"][offset], ensure_ascii=True,
                        separators=(",", ":"),
                    ).encode("utf-8"))
                if frame_tokens:
                    if count > len(frame_tokens):
                        digest.update(b",")
                    digest.update(b",".join(frame_tokens))
                    encoded_ids = b",".join(id_tokens)
                    prefix = b"," if spool_bytes else b""
                    next_spool_bytes = spool_bytes + len(prefix) + len(encoded_ids)
                    if next_spool_bytes > max_spool_bytes:
                        raise RuntimeError(
                            "market_archive_content_identity_budget_exceeded"
                        )
                    record_ids.write(prefix)
                    record_ids.write(encoded_ids)
                    spool_bytes = next_spool_bytes
                validation_seconds += perf_counter() - phase_started
            decode_seconds = perf_counter() - decode_started
            if count != parquet.metadata.num_rows:
                raise RuntimeError(
                    "market_archive_replay_invalid: record count mismatch"
                )
        if not count:
            raise RuntimeError("market_archive_content_identity_count_mismatch")
        assert source_scope is not None
        missing = requested.difference(witnesses)
        if missing:
            raise RuntimeError("market_archive_replay_invalid: witness index missing")
        started = perf_counter()
        digest.update(b'],"raw_record_ids":[')
        record_ids.seek(0)
        while block := record_ids.read(1024 * 1024):
            if check_budget is not None:
                check_budget()
            digest.update(block)
        digest.update(b'],"schema_version":"market.raw_archive_content.v1"}')
        fingerprint = digest.hexdigest()
        finalize_seconds = perf_counter() - started
        spilled = bool(getattr(record_ids, "_rolled", False))
    return ValidatedRawArchiveEvidence(
        record_count=count,
        first_receive_ordinal=first_ordinal,
        last_receive_ordinal=last_ordinal,
        decoded_logical_bytes=decoded_bytes,
        source_scope=source_scope,
        content_fingerprint=fingerprint,
        witness_records=witnesses,
        batch_count=batch_count,
        identity_spilled_to_disk=spilled,
        decode_seconds=decode_seconds,
        archive_open_seconds=archive_open_seconds,
        parquet_batch_read_seconds=parquet_read_seconds,
        batch_conversion_seconds=conversion_seconds,
        record_validation_seconds=validation_seconds,
        fingerprint_finalize_seconds=finalize_seconds,
    )


def _iter_raw_archive_parquet(path: Path, *, limits: RawArchiveReadLimits | None = None) -> Iterator[RawStreamRecord]:
    with _open_raw_archive_parquet(path, limits=limits) as parquet:
        prior = 0
        count = logical_bytes = 0
        for batch in parquet.iter_batches(batch_size=limits.batch_rows if limits else 128, use_threads=False):
            logical_bytes += batch.nbytes
            if limits is not None and (batch.nbytes > limits.max_row_group_bytes or logical_bytes > limits.max_logical_bytes):
                raise RuntimeError("market_archive_read_logical_budget_exceeded")
            for value in batch.to_pylist():
                record = RawStreamRecord(**{name: value[name] for name in RawStreamRecord.__dataclass_fields__})
                if record.receive_ordinal <= prior:
                    raise RuntimeError("market_archive_replay_invalid: record order mismatch")
                count += 1
                prior = record.receive_ordinal
                yield record
        if count != parquet.metadata.num_rows:
            raise RuntimeError("market_archive_replay_invalid: record count mismatch")


def read_raw_archive_parquet(path: Path) -> list[RawStreamRecord]:
    """Compatibility list reader; bounded retention uses the streaming interface."""
    return list(_iter_raw_archive_parquet(path))


def publish_spool_archive(
    segment: DurableRawSpoolSegment,
    *,
    object_store: RawArchiveObjectStore,
    temporary_directory: Path | None = None,
) -> tuple[EncodedRawArchive, ArchiveObjectAcknowledgement, tuple[RawStreamRecord, ...]]:
    """Encode, upload, verify, and return evidence awaiting DB manifest commit."""

    encoded = encode_spool_segment_to_parquet(
        segment, temporary_directory=temporary_directory
    )
    records = tuple(segment.records())
    key = archive_object_key(
        record=records[0], spool_segment_id=segment.spool_segment_id
    )
    try:
        acknowledgement = object_store.put_verified(
            object_key=key,
            source_path=encoded.path,
            expected_sha256=encoded.sha256,
        )
    finally:
        if encoded.path.exists():
            encoded.path.unlink()
    replayed = read_raw_archive_parquet(object_store.local_path(key))
    if tuple(item.raw_record_id for item in replayed) != tuple(
        item.raw_record_id for item in records
    ):
        raise RuntimeError("market_archive_upload_invalid: object replay mismatch")
    return encoded, acknowledgement, records


def discover_spool_segments(
    root: Path,
    *,
    definition_id: str | None = None,
    require_writable: bool = True,
) -> tuple[Path, ...]:
    directory = checked_spool_directory(
        root, definition_id=definition_id, require_writable=require_writable,
    )
    if directory is None:
        return ()
    paths = []
    for entry in _spool_entries(directory):
        if not stat.S_ISREG(entry.stat(follow_symlinks=False).st_mode):
            raise OSError(f"market_spool_invalid_segment: {entry.path}")
        paths.append(Path(entry.path))
    return tuple(sorted(paths, key=str))


__all__ = [
    "ArchiveObjectAcknowledgement",
    "ArchiveObjectDeletionAcknowledgement",
    "DurableRawSpoolSegment",
    "EncodedRawArchive",
    "FilesystemRawArchiveObjectStore",
    "RAW_ARCHIVE_COMPRESSION",
    "RAW_ARCHIVE_FORMAT",
    "RAW_ARCHIVE_SCHEMA_VERSION",
    "RawArchiveObjectStore",
    "RawArchiveReadLimits",
    "ValidatedRawArchiveEvidence",
    "SPOOL_SCHEMA_VERSION",
    "SpoolBackpressureError",
    "SpoolBacklogReconciliation",
    "SpoolBacklogTracker",
    "SpoolRecoveryEvidence",
    "archive_object_key",
    "discover_spool_segments",
    "encode_raw_records_to_parquet",
    "encode_spool_segment_to_parquet",
    "publish_compacted_raw_archives",
    "publish_spool_archive",
    "read_raw_archive_parquet",
    "raw_archive_content_fingerprint",
    "read_raw_archive_content_fingerprint",
    "iter_raw_archive_parquet",
    "validate_raw_archive_parquet",
    "require_spool_capacity",
    "spool_backlog_bytes",
]
