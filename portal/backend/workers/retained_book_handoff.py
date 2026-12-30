"""One local, reviewed input to the running collector. No startup replay or writer."""

import hashlib
import json
import logging
import os
from pathlib import Path
import re
import secrets
import stat
import time

from market_data.stream_enrollment import BookDeliveryRelease
from portal.backend.service.provenance import _verified_image_source_revision


logger = logging.getLogger(__name__)
_RUN = Path("/run")
_IMAGE = Path(__file__).resolve().parents[3]
_ROOT = 0
_APP_GROUP = 1000
_MAX_BYTES = 4096


def _stamp(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
            info.st_mode, info.st_uid, info.st_gid, info.st_nlink)


def _read_once(path, expected):
    directory = _RUN.lstat()
    if (not stat.S_ISDIR(directory.st_mode) or directory.st_uid != _ROOT
            or directory.st_mode & 0o022 or expected.st_dev != directory.st_dev
            or not stat.S_ISREG(expected.st_mode) or stat.S_IMODE(expected.st_mode) != 0o440
            or expected.st_uid != _ROOT or expected.st_gid != _APP_GROUP or expected.st_nlink != 1
            or not 0 < expected.st_size <= _MAX_BYTES):
        raise ValueError("book_request_protection_invalid")
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW | os.O_NOCTTY)
    try:
        if _stamp(os.fstat(descriptor)) != _stamp(expected):
            raise ValueError("book_request_changed")
        raw = os.read(descriptor, _MAX_BYTES + 1)
        if (len(raw) != expected.st_size or _stamp(os.fstat(descriptor)) != _stamp(expected)
                or _stamp(path.lstat()) != _stamp(expected)):
            raise ValueError("book_request_changed")
        return raw
    finally:
        os.close(descriptor)


def _decode(raw, challenge, worker_id):
    data = json.loads(raw)
    common = {"challenge", "worker_id", "source_revision", "source_tree_hash", "release"}
    if (not isinstance(data, dict) or not common <= data.keys()
            or data["challenge"] != challenge or data["worker_id"] != worker_id
            or not re.fullmatch("[0-9a-f]{40}", data["source_revision"])
            or not re.fullmatch("[0-9a-f]{64}", data["source_tree_hash"])
            # A single canonical byte form also rejects duplicate or trailing fields.
            or raw != json.dumps(data, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"):
        raise ValueError("book_request_binding_invalid")
    _verified_image_source_revision(_IMAGE, data["source_revision"], configured_tree_hash=data["source_tree_hash"])
    # Historic declarations omit delivery. A new request must never infer it.
    if not isinstance(data["release"], dict) or "delivery" not in data["release"]:
        raise ValueError("book_request_delivery_required")
    release = BookDeliveryRelease(**data["release"])
    if not isinstance(release.definition_id, str):
        raise ValueError("book_request_binding_invalid")
    if release.delivery == "source_only":
        if data.keys() != common:
            raise ValueError("book_request_binding_invalid")
        return release, None
    if data.keys() != common | {"trade_series_id", "flow_1s_series_id"}:
        raise ValueError("book_request_binding_invalid")
    inputs = (data["trade_series_id"], data["flow_1s_series_id"])
    if any(type(value) is not int or value <= 0 for value in inputs):
        raise ValueError("book_request_binding_invalid")
    return release, inputs


class RetainedBookRequests:
    """Run from the scheduled worker, outside the acquisition and safety loops."""

    def __init__(self):
        self.challenge = None
        self.pending = None

    def poll(self, supervisor, *, stopping, max_age):
        books = supervisor.active_book_deliveries()
        if self.pending is not None:
            if books.get(self.pending.definition_id) != self.pending.declaration():
                return
            logger.info("book_request_committed | review_id=%s definition_id=%s",
                        self.pending.review_id, self.pending.definition_id)
            self.pending = None
        if stopping() or None not in books.values():
            self.challenge = None
            return
        if self.challenge is None:
            self.challenge = secrets.token_hex(16)
            logger.info("book_request_ready | worker_id=%s challenge=%s", supervisor.owner_id, self.challenge)
            return

        challenge = self.challenge
        path = _RUN / f"qt-retained-{challenge}.json"
        digest = None
        try:
            try:
                expected = path.lstat()
            except FileNotFoundError:
                return
            # The worker cannot unlink a root-owned input. Retire this name
            # even on refusal. A new process never discovers a former name.
            self.challenge = None
            expires = expected.st_mtime + max_age
            if not expected.st_mtime <= time.time() < expires:
                raise ValueError("book_request_stale")
            raw = _read_once(path, expected)
            digest = hashlib.sha256(raw).hexdigest()
            release, inputs = _decode(raw, challenge, supervisor.owner_id)
            if release.definition_id not in books or books[release.definition_id] is not None:
                raise ValueError("book_request_inactive")

            def cancelled():
                return (stopping() or not expected.st_mtime <= time.time() < expires
                        or _stamp(path.lstat()) != _stamp(expected))

            supervisor.request_book_handoff(release, retained_inputs=inputs, cancelled=cancelled)
        except Exception as exc:
            self.challenge = None
            reason = str(exc).partition(":")[0]
            logger.warning("book_request_refused | challenge=%s sha256=%s reason=%s", challenge, digest,
                           reason if re.fullmatch("[a-z_]{1,96}", reason) else type(exc).__name__)
            return
        self.pending = release
        logger.info("book_request_queued | challenge=%s sha256=%s review_id=%s definition_id=%s",
                    challenge, digest, release.review_id, release.definition_id)
