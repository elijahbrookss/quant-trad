from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from market_data.archive import SpoolBacklogTracker, SpoolBackpressureError
from market_data.structure import ProductContract
from portal.backend.service.market.collector_safety import evaluate_collector_safety


class _Repository:
    def __init__(self, *, bytes_per_hour: float = 0.0, halts=()) -> None:
        self.bytes_per_hour = bytes_per_hour
        self.halts = list(halts)

    def active_safety_halts(self, **_kwargs):
        return list(self.halts)

    def get_product_contract(self, _definition_version_id):
        return ProductContract(
            provider_product_id="TEST-USD",
            provider_size_unit="base",
            base_currency="TEST",
            quote_currency="USD",
            product_definition_version_id="test.product.v1",
        )

    def stream_storage_growth(self, **_kwargs):
        return {
            "bytes_per_hour": self.bytes_per_hour,
            "window_seconds": 3600.0,
        }


def _definition(*, warning_free: int, critical_free: int) -> dict:
    return {
        "id": "definition-a",
        "max_spool_bytes": 1024,
        "config": {
            "fleet_id": "fleet-a",
            "product_definition_version_id": "test.product.v1",
            "safety_policy": {
                "schema_version": "market.collector_safety_policy.v1",
                "policy_id": "test.v1",
                "warning_free_bytes": warning_free,
                "critical_free_bytes": critical_free,
                "warning_spool_ratio": 0.7,
                "critical_spool_ratio": 0.9,
                "warning_projected_exhaustion_hours": 168,
                "critical_projected_exhaustion_hours": 24,
                "evaluation_interval_seconds": 5,
            },
        },
    }


def test_warning_is_visible_but_does_not_disqualify(tmp_path: Path) -> None:
    free = shutil.disk_usage(tmp_path).free
    qualification, evaluation = evaluate_collector_safety(
        definition=_definition(warning_free=free + 1, critical_free=1),
        repository=_Repository(),
        adapter_supported=True,
        storage_root=tmp_path,
    )

    assert qualification.qualified is True
    assert evaluation.severity == "warning"
    assert evaluation.reasons == ("filesystem_free_bytes_warning",)


def test_critical_storage_condition_fails_closed(tmp_path: Path) -> None:
    free = shutil.disk_usage(tmp_path).free
    qualification, evaluation = evaluate_collector_safety(
        definition=_definition(
            warning_free=free + 2,
            critical_free=free + 1,
        ),
        repository=_Repository(),
        adapter_supported=True,
        storage_root=tmp_path,
    )

    assert qualification.qualified is False
    assert evaluation.severity == "critical"
    assert "filesystem_free_bytes_critical" in qualification.reasons


def test_projected_exhaustion_and_persistent_halt_are_qualification_inputs(
    tmp_path: Path,
) -> None:
    free = shutil.disk_usage(tmp_path).free
    qualification, _ = evaluate_collector_safety(
        definition=_definition(warning_free=2, critical_free=1),
        repository=_Repository(
            bytes_per_hour=float(free),
            halts=({"scope_type": "fleet", "scope_id": "fleet-a"},),
        ),
        adapter_supported=True,
        storage_root=tmp_path,
    )

    assert "projected_storage_exhaustion_critical" in qualification.reasons
    assert "safety_halt_active" in qualification.reasons


def test_split_working_spool_preserves_archive_pressure_and_exact_thresholds(tmp_path, monkeypatch):
    archive = tmp_path / "archive"
    working = tmp_path / "work"
    monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(working))
    definition = _definition(warning_free=2, critical_free=1)
    definition["max_spool_bytes"] = 1000
    for path in (archive / "spool/definition-a", working / "spool/definition-b"):
        path.mkdir(parents=True)
        (path / "ignored.sealed").write_bytes(b"x" * 1000)
    spool = working / "spool/definition-a"
    spool.mkdir(parents=True)
    (spool / "one.sealed").write_bytes(b"x" * 600)
    (spool / "one.ack").write_bytes(b"x" * 1000)

    def usage(root):
        assert root == archive
        return SimpleNamespace(total=1000, free=600)

    monkeypatch.setattr(shutil, "disk_usage", usage)
    for tail, severity in ((99, "healthy"), (100, "warning"), (299, "warning"), (300, "critical")):
        (spool / "live.open").write_bytes(b"x" * tail)
        q, result = evaluate_collector_safety(
            definition=definition, repository=_Repository(bytes_per_hour=3), adapter_supported=True,
            storage_root=archive,
        )
        assert q.spool_bytes == 600 + tail
        assert q.filesystem_free_bytes == 600
        assert result.evidence["projected_exhaustion_hours"] == 200
        assert result.severity == severity
        assert q.qualified == (tail < 300)
        assert (spool / "one.sealed").read_bytes() == b"x" * 600


@pytest.mark.parametrize("writer_bound", [False, True])
def test_missing_working_mount_is_not_an_empty_spool(tmp_path, monkeypatch, writer_bound):
    working = tmp_path / "absent"
    monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(working))
    monkeypatch.setenv("QT_MARKET_DATA_WORKING_EXPECTED_UUID", "aaaa-bbbb")
    tracker = SpoolBacklogTracker(
        root=working / "spool", definition_id="definition-a", initial_bytes=0,
    )
    q, result = evaluate_collector_safety(
        definition=_definition(warning_free=2, critical_free=1), repository=_Repository(),
        adapter_supported=True, storage_root=tmp_path, tracker=tracker if writer_bound else None,
    )
    assert not q.qualified and result.severity == "unavailable"
    assert "spool_measurement_unavailable" in q.reasons
    assert result.evidence["spool_bytes"] is result.evidence["spool_ratio"] is None
    assert not working.exists()


def test_live_owner_uses_confirmed_bytes_and_keeps_hard_admission(tmp_path, monkeypatch):
    root = tmp_path / "spool"
    tail = root / "definition-a" / "segment.open"
    tail.parent.mkdir(parents=True)
    tail.write_bytes(b"x" * 950)
    definition = _definition(warning_free=2, critical_free=1)
    checks = dict(
        definition=definition, repository=_Repository(), adapter_supported=True,
        storage_root=tmp_path,
    )
    from_disk, _ = evaluate_collector_safety(**checks)
    tracker = SpoolBacklogTracker.from_disk(root=root, definition_id=definition["id"])
    assert from_disk.spool_bytes == 950

    def unexpected_scan(*_args, **_kwargs):
        pytest.fail("a live safety poll walked the spool")

    with monkeypatch.context() as m:
        m.setattr("market_data.archive.os.scandir", unexpected_scan)
        for _ in range(3):
            q, result = evaluate_collector_safety(**checks, tracker=tracker)
            assert result.reasons == ("spool_utilization_critical",)
            assert q.spool_bytes == from_disk.spool_bytes
            assert not q.qualified
        tracker.require_capacity(max_backlog_bytes=1024, next_frame_bytes=74)
        with pytest.raises(SpoolBackpressureError):
            tracker.require_capacity(max_backlog_bytes=1024, next_frame_bytes=75)
        other = SpoolBacklogTracker(root=root, definition_id="other", initial_bytes=0)
        old_root = SpoolBacklogTracker(
            root=tmp_path / "old", definition_id=definition["id"], initial_bytes=0,
        )
        tracker._begin_mutation()
        tracker._abandon_mutation()
        for unsafe in (tracker, other, old_root):
            q, result = evaluate_collector_safety(**checks, tracker=unsafe)
            assert not q.qualified and q.spool_bytes is None
            assert result.reasons == ("spool_measurement_unavailable",)
            with pytest.raises(ValueError, match="unavailable spool"):
                replace(q, reasons=(), evidence_hash="")
        with pytest.raises(RuntimeError, match="accounting_uncertain"):
            tracker.require_capacity(max_backlog_bytes=1024, next_frame_bytes=1)

    assert tracker.reconcile().applied and tracker.confirmed_bytes == 950
    assert tail.read_bytes() == b"x" * 950


@pytest.mark.parametrize("failure", [PermissionError, OSError])
def test_incomplete_tree_walk_cannot_replace_confirmed_backlog(tmp_path, monkeypatch, failure):
    import os

    root = tmp_path / "spool"
    session = root / "definition-a/session"
    session.mkdir(parents=True)
    (session / "saved.sealed").write_bytes(b"x" * 950)
    tracker = SpoolBacklogTracker.from_disk(root=root, definition_id="definition-a")
    scandir = os.scandir

    def unreadable(path):
        if Path(path) == session:
            raise failure("injected scan failure")
        return scandir(path)

    with monkeypatch.context() as m:
        m.setattr(os, "scandir", unreadable)
        with pytest.raises(failure, match="scan failure"):
            tracker.reconcile()
        assert tracker.current_bytes == 950 and tracker.confirmed_bytes is None
        with pytest.raises(SpoolBackpressureError):
            tracker.require_capacity(max_backlog_bytes=1024, next_frame_bytes=75)
        q, result = evaluate_collector_safety(
            definition=_definition(warning_free=2, critical_free=1),
            repository=_Repository(), adapter_supported=True, storage_root=tmp_path,
        )
        assert not q.qualified and result.severity == "unavailable"
    assert tracker.reconcile().applied and tracker.confirmed_bytes == 950


@pytest.mark.parametrize("path", ["spool", "spool/definition-a"])
def test_non_directory_spool_never_qualifies_or_masks_archive_pressure(tmp_path, path):
    bad = tmp_path / path
    bad.parent.mkdir(exist_ok=True)
    bad.write_bytes(b"preserve")
    free = shutil.disk_usage(tmp_path).free
    q, result = evaluate_collector_safety(
        definition=_definition(warning_free=free + 2, critical_free=free + 1),
        repository=_Repository(), adapter_supported=True, storage_root=tmp_path,
    )
    assert not q.qualified and q.spool_bytes is None
    assert result.severity == "critical"
    assert result.reasons == ("filesystem_free_bytes_critical",)
    assert bad.read_bytes() == b"preserve"
