"""Only an explicitly published, current local request can reach the supervisor."""
from dataclasses import asdict, replace
import json
import os
from types import SimpleNamespace
import time

import pytest

from market_data.stream_enrollment import BookDeliveryRelease
from portal.backend.workers import retained_book_handoff as handoff


RELEASE = BookDeliveryRelease(
    review_id="fixture", manifest_hash="a"*64, definition_id="first", definition_generation=2,
    control_generation=0, session_id="mss_"+"b"*32, lease_generation=7, series_id=1,
    bbo_series_id=2, depth_series_id=3, response_feature_series_id=4, delivery="retained")


def _local_input(tmp_path, monkeypatch):
    run = tmp_path / "run"
    run.mkdir(mode=0o755)
    monkeypatch.setattr(handoff, "_RUN", run)
    # Model the privileged publisher with the owner of a private test directory.
    monkeypatch.setattr(handoff, "_ROOT", os.geteuid())
    monkeypatch.setattr(handoff, "_APP_GROUP", os.getegid())
    monkeypatch.setattr(handoff, "_IMAGE", tmp_path)
    monkeypatch.setenv("QT_IMAGE_SOURCE_REVISION", "c"*40)
    monkeypatch.setenv("QT_IMAGE_SOURCE_TREE_HASH", "d"*64)
    (tmp_path / ".qt-source-attestation.json").write_text(json.dumps({
        "schema_version": "qt_source_attestation.v1", "source_revision": "c"*40, "source_tree_hash": "d"*64,
    }))
    return handoff.RetainedBookRequests()


def _packet(requests, supervisor, release=RELEASE, trade=5, flow=6):
    data = dict(challenge=requests.challenge, worker_id=supervisor.owner_id, source_revision="c"*40,
                source_tree_hash="d"*64, release=asdict(release))
    if release.delivery == "retained":
        data.update(trade_series_id=trade, flow_1s_series_id=flow)
    return data


def _publish(requests, packet):
    path = handoff._RUN / f"qt-retained-{requests.challenge}.json"
    path.write_text(json.dumps(packet, sort_keys=True, separators=(",", ":")) + "\n")
    path.chmod(0o440)
    return path


@pytest.fixture
def local(tmp_path, monkeypatch):
    requests = _local_input(tmp_path, monkeypatch)
    books = {"first": None, "second": None}
    queued = []

    def queue(release, *, retained_inputs, cancelled):
        if cancelled():
            raise RuntimeError("cancelled")
        queued.append((release, retained_inputs))

    supervisor = SimpleNamespace(owner_id="worker", active_book_deliveries=lambda: books,
                                 request_book_handoff=queue)

    def poll(current=requests):
        current.poll(supervisor, stopping=lambda: False, max_age=30)

    poll()
    return SimpleNamespace(requests=requests, supervisor=supervisor, books=books, queued=queued, poll=poll,
                           packet=_packet(requests, supervisor))


def test_one_shot_and_no_discovery_on_restart(local):
    f = local
    _publish(f.requests, f.packet)
    restarted = handoff.RetainedBookRequests()
    f.poll(restarted)
    f.poll(restarted)
    assert restarted.challenge != f.requests.challenge and f.queued == []
    f.poll()
    f.poll()
    assert f.queued == [(RELEASE, (5, 6))] and f.requests.challenge is None
    f.books["first"] = dict(asdict(RELEASE), review_id="another")
    f.poll()
    assert f.requests.pending == RELEASE and f.requests.challenge is None
    f.books["first"] = asdict(RELEASE)
    f.poll()
    assert f.requests.pending is None and f.requests.challenge != f.packet["challenge"]
    _publish(f.requests, f.packet)  # Stale bytes under the new name.
    f.poll()
    assert f.requests.challenge is None and len(f.queued) == 1
    del f.books["second"]
    f.poll()
    assert f.requests.challenge is None


def test_source_only_requires_an_explicit_choice_and_exact_committed_declaration(local):
    review = replace(RELEASE, delivery="source_only")
    _publish(local.requests, _packet(local.requests, local.supervisor, review))
    local.poll()
    assert local.queued == [(review, None)]
    local.books["first"] = asdict(RELEASE)
    local.poll()
    assert local.requests.pending == review
    # Match the existing stored form, not a second serialization of the request.
    local.books["first"] = {k: v for k, v in asdict(review).items() if k != "delivery"}
    local.poll()
    assert local.requests.pending is None and local.requests.challenge is not None


@pytest.mark.parametrize("mode", [None, "retained", "automatic"])
def test_missing_or_incomplete_choice_cannot_release_outputs(local, mode):
    packet = _packet(local.requests, local.supervisor, replace(RELEASE, delivery="source_only"))
    if mode is None:
        del packet["release"]["delivery"]
    else:
        packet["release"]["delivery"] = mode
    _publish(local.requests, packet)
    _refused(local)


def _refused(f):
    old = f.requests.challenge
    f.poll()
    assert not f.queued and f.requests.pending is f.requests.challenge is None
    f.poll()
    assert f.requests.challenge and f.requests.challenge != old


@pytest.mark.parametrize("change", [
    {"challenge": "wrong"}, {"worker_id": "wrong"}, {"extra": 1}, {"source_revision": "e"*40},
    {"source_tree_hash": "e"*64}, {"trade_series_id": True},
    {"release": dict(asdict(RELEASE), delivery="source_only")},
    {"release": {k: v for k, v in asdict(RELEASE).items() if k != "delivery"}},
])
def test_review_must_be_exact_and_explicit(local, change):
    _publish(local.requests, local.packet | change)
    _refused(local)


@pytest.mark.parametrize("fault", [
    "owner", "group", "mode", "directory", "symlink", "fifo", "second_link",
    "oversize", "empty", "expired", "future", "duplicate", "image", "attestation",
])
def test_host_file_and_image_must_both_match(local, monkeypatch, fault):
    path = _publish(local.requests, local.packet)
    if fault == "image":
        monkeypatch.setenv("QT_IMAGE_SOURCE_REVISION", "f"*40)
    elif fault == "attestation":
        (handoff._IMAGE / ".qt-source-attestation.json").unlink()
    elif fault == "owner":
        monkeypatch.setattr(handoff, "_ROOT", os.geteuid() + 1)
    elif fault == "group":
        monkeypatch.setattr(handoff, "_APP_GROUP", os.getegid() + 1)
    elif fault == "directory":
        handoff._RUN.chmod(0o770)
    elif fault == "mode":
        path.chmod(0o640)
    elif fault == "second_link":
        os.link(path, path.with_suffix(".other"))
    elif fault in ("symlink", "fifo"):
        moved = path.rename(path.with_suffix(".moved"))
        if fault == "symlink":
            path.symlink_to(moved)
        else:
            os.mkfifo(path)
    elif fault in ("oversize", "empty", "duplicate"):
        raw = path.read_bytes()
        path.chmod(0o640)
        path.write_bytes({"oversize": b"z"*4097, "empty": b"", "duplicate": b'{"trade_series_id":9,'+raw[1:]}[fault])
        path.chmod(0o440)
    else:
        at = time.time() + (-60 if fault == "expired" else 60)
        os.utime(path, (at, at))
    _refused(local)


@pytest.mark.parametrize("fault", ["replace", "chmod"])
def test_replaced_or_changed_during_read(local, monkeypatch, fault):
    path = _publish(local.requests, local.packet)
    original = os.read

    def changed(fd, size):
        content = original(fd, size)
        if fault == "replace":
            path.rename(path.with_suffix(".other"))
            _publish(local.requests, local.packet)
        else:
            path.chmod(0o640)
        return content

    monkeypatch.setattr(os, "read", changed)
    _refused(local)


@pytest.mark.parametrize("fault", ["withdrawn", "timeout", "stopping"])
def test_cancel_before_queue_while_checking_current_lease(local, monkeypatch, fault):
    path = _publish(local.requests, local.packet)
    original = local.supervisor.request_book_handoff
    stopping = False

    def slow_check(*args, **kwargs):
        nonlocal stopping
        if fault == "withdrawn":
            path.unlink()
        elif fault == "timeout":
            monkeypatch.setattr(handoff, "time", SimpleNamespace(time=lambda: path.stat().st_mtime + 31))
        else:
            stopping = True
        original(*args, **kwargs)

    local.supervisor.request_book_handoff = slow_check
    local.requests.poll(local.supervisor, stopping=lambda: stopping, max_age=30)
    assert not local.queued and local.requests.pending is local.requests.challenge is None


def test_actual_worker_submits_only_to_its_running_supervisor(local, monkeypatch):
    from portal.backend.workers import market_data_collector as worker

    noop = lambda *a, **kw: None
    # Exercise the real worker loop, without mounts, peers or production credentials.
    for name in ("require_configured_archive_mount", "retain_source_writer_fence",
                 "require_configured_working_mount"):
        monkeypatch.setattr(worker, name, noop)
    monkeypatch.setattr(worker, "signal", SimpleNamespace(signal=noop, SIGINT=2, SIGTERM=15))
    monkeypatch.setattr(worker, "wait_for_database_ready", lambda **kw: True)
    monkeypatch.setattr(worker, "_STOP", False)
    monkeypatch.setattr(worker, "_SETTINGS", SimpleNamespace(
        storage=SimpleNamespace(maintenance_owner="dedicated"), logging=SimpleNamespace(level="WARNING")))
    monkeypatch.setattr(worker, "_WORKER_SETTINGS", SimpleNamespace(
        db_wait_timeout_seconds=1, idle_sleep_seconds=0, idle_sleep_max_seconds=0, shutdown_drain_timeout_seconds=1))
    monkeypatch.setattr(worker, "_WorkerHeartbeat", lambda *a, **kw: SimpleNamespace(
        start=noop, stop=noop, set_state=noop))
    monkeypatch.setattr(worker, "_worker_id", lambda: local.supervisor.owner_id)
    monkeypatch.setattr(worker, "ContinuousCollectorSupervisor", lambda **kw: local.supervisor)
    local.supervisor.start = local.supervisor.stop = noop
    requests = handoff.RetainedBookRequests()
    monkeypatch.setattr(worker, "RetainedBookRequests", lambda: requests)
    turns = []

    def scheduled(**kw):
        if not turns:
            assert requests.challenge and not local.queued
            _publish(requests, _packet(requests, local.supervisor))
        else:
            worker._STOP = True
        turns.append(kw)

    monkeypatch.setattr(worker, "market_data_collector", SimpleNamespace(claim_due=scheduled))
    assert worker.main() == 0
    assert len(turns) == 2 and local.queued == [(RELEASE, (5, 6))]
