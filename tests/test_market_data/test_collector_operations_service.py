from datetime import UTC, datetime, timedelta

import pytest

from market_data.collector_operations import (
    CollectorAction,
    CollectorActualState,
    CollectorConfiguredState,
    CollectorDesiredState,
    CollectorKind,
)
from portal.backend.service.market.collector_operations_service import (
    CollectorOperationsService,
)
from portal.backend.service.market.collector_supervisor import (
    CoinbaseLevel2CollectorAdapter,
    CollectorAdapterRegistry,
)


NOW = datetime(2026, 8, 10, 12, 0, tzinfo=UTC)


class _CollectionRepository:
    def list_definitions(self):
        return [
            {
                "id": "coinbase-oi",
                "source_id": 1,
                "series_id": 11,
                "enabled": True,
                "desired_state": "running",
                "control_generation": 2,
                "provider": "COINBASE",
                "venue": "COINBASE_DIRECT",
                "source_kind": "poll",
                "adapter_version": (
                    "coinbase_advanced_trade.open_interest.public_poll.v1"
                ),
                "instrument_id": "instrument-oi",
                "instrument_symbol": "BIP-20DEC30-CDE",
                "instrument_type": "future",
                "fact_type": "derivatives.open_interest",
                "contract_version": "derivatives.open_interest.v1",
                "poll_interval_seconds": 60,
                "max_attempts": 3,
                "next_scheduled_at": NOW + timedelta(seconds=30),
                "available_at": NOW,
                "consecutive_failures": 0,
                "lease_current": False,
                "lease_generation": 2,
                "last_attempt_at": NOW - timedelta(seconds=10),
                "last_success_at": NOW - timedelta(seconds=10),
                "last_error": None,
                "config": {"schema_version": "market_collection_definition.v1"},
            }
        ]

    def list_worker_states(self):
        return [
            {
                "worker_id": "worker-1",
                "worker_role": "scheduled_market_fact_collector",
                "worker_version": "market_data_collector.v3",
                "state": "idle",
                "alive": True,
                "started_at": NOW - timedelta(hours=1),
                "heartbeat_at": NOW - timedelta(seconds=2),
                "active_definition_id": None,
                "context": {
                    "continuous_collectors": {
                        "state": "running",
                        "tasks": {
                            "coinbase-trades": {
                                "adapter_id": "fixture.trades.v1",
                                "control_generation": 4,
                                "started_at": (NOW - timedelta(minutes=5)).isoformat(),
                                "restart_count": 1,
                                "last_error": None,
                            }
                        },
                        "errors": {},
                    }
                },
            }
        ]

    def list_recent_attempts(self, *, limit_per_definition):
        assert 1 <= limit_per_definition <= 5
        return [
            {
                "id": "attempt-1",
                "definition_id": "coinbase-oi",
                "status": "succeeded",
                "scheduled_for": NOW - timedelta(seconds=10),
                "error": None,
            }
        ]


class _StreamRepository:
    def list_stream_definitions(self):
        return [
            {
                "id": "coinbase-trades",
                "source_id": 2,
                "series_id": 21,
                "enabled": True,
                "desired_state": "running",
                "control_generation": 4,
                "provider": "COINBASE",
                "venue": "COINBASE_DIRECT",
                "source_kind": "stream",
                "adapter_version": "coinbase_advanced_trade.market_trades.v1",
                "instrument_id": "instrument-trades",
                "instrument_symbol": "BIP-20DEC30-CDE",
                "instrument_type": "future",
                "provider_product_id": "BIP-20DEC30-CDE",
                "channels": ("market_trades", "heartbeats"),
                "series_fact_type": "market.trade",
                "contract_version": "market.trade.v1",
                "lease_current": True,
                "owner_id": "worker-1:coinbase-trades",
                "lease_generation": 8,
                "expires_at": NOW + timedelta(seconds=30),
                "config": {
                    "schema_version": "market.stream_runtime_config.v1",
                    "product_definition_version_id": "product.v1",
                    "aggregate_series_ids": {"1": 22, "60": 23},
                    "flow_feature_series_ids": {"1": 24, "60": 25},
                    "runtime_policy": {},
                },
            }
        ]


class _OperationsRepository:
    def __init__(self):
        self.last_action = None
        self.idempotent_replay = False

    def fact_series_telemetry(self, *, series_ids):
        assert set(series_ids) == {11, 21, 22, 23, 24, 25}
        return {
            11: {
                "last_observation_time": NOW - timedelta(seconds=12),
                "last_accepted_at": NOW - timedelta(seconds=10),
                "accepted_last_minute": 1,
                "accepted_last_five_minutes": 5,
            },
            21: {
                "last_observation_time": NOW - timedelta(seconds=1),
                "last_accepted_at": NOW - timedelta(seconds=1),
                "accepted_last_minute": 120,
                "accepted_last_five_minutes": 600,
            },
        }

    def continuous_stream_telemetry(self, *, definition_ids):
        assert definition_ids == ["coinbase-trades"]
        return {
            "coinbase-trades": {
                "last_provider_activity_at": NOW - timedelta(seconds=1),
            }
        }

    def apply_lifecycle_action(self, **kwargs):
        self.last_action = dict(kwargs)
        error = kwargs.get("precondition_error")
        return {
            "status": "failed" if error else "succeeded",
            "error": error,
            "idempotent_replay": self.idempotent_replay,
        }


class _QuietScheduledOperationsRepository(_OperationsRepository):
    def fact_series_telemetry(self, *, series_ids):
        telemetry = super().fact_series_telemetry(series_ids=series_ids)
        telemetry[11] = {
            "last_observation_time": NOW - timedelta(hours=4),
            "last_accepted_at": NOW - timedelta(hours=4),
            "accepted_last_minute": 0,
            "accepted_last_five_minutes": 0,
        }
        return telemetry


class _StreamAdapter:
    adapter_id = "fixture.trades.v1"

    def supports(self, definition):
        return definition.get("provider") == "COINBASE"

    def registration_errors(self, _definition):
        return []


def _service() -> CollectorOperationsService:
    return CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=_OperationsRepository(),
        stream_registry=CollectorAdapterRegistry((_StreamAdapter(),)),
        clock=lambda: NOW,
    )


def test_fleet_snapshot_projects_both_collector_families_without_provider_ui_logic():
    snapshot = _service().fleet_snapshot()

    assert snapshot["fleet"]["collector_count"] == 2
    assert snapshot["fleet"]["unregistered_definition_count"] == 0
    assert snapshot["fleet"]["accepted_last_minute"] == 121
    assert {item["collector_kind"] for item in snapshot["collectors"]} == {
        "scheduled_fact",
        "continuous_stream",
    }
    assert {item["actual_state"] for item in snapshot["collectors"]} == {
        "HEALTHY"
    }
    stream = next(
        item
        for item in snapshot["collectors"]
        if item["collector_kind"] == "continuous_stream"
    )
    assert {item["fact_type"] for item in stream["fact_schemas"]} == {
        "market.trade",
        "market.trade_flow",
        "market.trade_flow_feature",
    }
    assert stream["runtime"]["restart_count"] == 1
    assert stream["acquisition"]["freshness_basis"] == "provider_activity"
    assert stream["acquisition"]["last_provider_success_at"] == (
        NOW - timedelta(seconds=1)
    ).isoformat()
    assert "health_probe" in stream["capabilities"]["actions"]
    assert all(
        "health_probe" in item["capabilities"]["actions"]
        for item in snapshot["collectors"]
    )


def test_scheduled_noop_success_keeps_liveness_separate_from_fact_flow() -> None:
    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=_QuietScheduledOperationsRepository(),
        stream_registry=CollectorAdapterRegistry((_StreamAdapter(),)),
        clock=lambda: NOW,
    )

    scheduled = next(
        item
        for item in service.fleet_snapshot()["collectors"]
        if item["collector_kind"] == "scheduled_fact"
    )

    assert scheduled["actual_state"] == "HEALTHY"
    assert scheduled["acquisition"]["freshness_basis"] == "provider_activity"
    assert scheduled["acquisition"]["freshness_seconds"] == 10.0
    assert scheduled["acquisition"]["last_provider_success_at"] == (
        NOW - timedelta(seconds=10)
    ).isoformat()
    assert scheduled["acquisition"]["last_accepted_fact_at"] == (
        NOW - timedelta(hours=4)
    ).isoformat()
    assert scheduled["throughput"]["accepted_last_minute"] == 0


def test_level2_registration_and_outputs_are_projection_declared() -> None:
    definition = {
        "id": "coinbase-book",
        "series_id": 31,
        "enabled": True,
        "provider": "COINBASE",
        "venue": "COINBASE_DIRECT",
        "channels": ("level2", "heartbeats"),
        "contract_version": "market.l2_book.v1",
        "config": {
            "product_definition_version_id": "product.v1",
            "bbo_series_id": 32,
            "depth_series_id": 33,
            "response_feature_series_id": 34,
            "trade_series_id": 35,
            "flow_feature_series_ids": {"1": 36, "60": 37},
            "output_series": [
                {
                    "fact_type": "market.l2_book",
                    "schema_version": "market.l2_book.v1",
                    "series_id": 31,
                },
                {
                    "fact_type": "market.bbo",
                    "schema_version": "market.bbo.v1",
                    "series_id": 32,
                    "timeframe_seconds": 1,
                },
                {
                    "fact_type": "market.depth_observation",
                    "schema_version": "market.depth_band.v1",
                    "series_id": 33,
                    "timeframe_seconds": 1,
                },
                {
                    "fact_type": "market.market_response",
                    "schema_version": "market.market_response.v1",
                    "series_id": 34,
                    "timeframe_seconds": 1,
                },
            ],
        },
    }
    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=_OperationsRepository(),
        stream_registry=CollectorAdapterRegistry(
            (CoinbaseLevel2CollectorAdapter(),)
        ),
        clock=lambda: NOW,
    )

    configured, errors = service._continuous_registration(definition)
    schemas = service._fact_schemas(
        definition,
        CollectorKind.CONTINUOUS_STREAM,
    )

    assert configured == CollectorConfiguredState.ENABLED
    assert errors == []
    assert {row["series_id"] for row in schemas} == {31, 32, 33, 34}
    assert not any(
        error.startswith("config_missing:aggregate_series_ids")
        for error in errors
    )


def test_continuous_health_uses_provider_activity_when_fact_flow_is_quiet():
    class _QuietStreamOperationsRepository(_OperationsRepository):
        def fact_series_telemetry(self, *, series_ids):
            telemetry = super().fact_series_telemetry(series_ids=series_ids)
            telemetry[21] = {
                "last_observation_time": NOW - timedelta(minutes=10),
                "last_accepted_at": NOW - timedelta(minutes=10),
                "accepted_last_minute": 0,
                "accepted_last_five_minutes": 0,
            }
            return telemetry

    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=_QuietStreamOperationsRepository(),
        stream_registry=CollectorAdapterRegistry((_StreamAdapter(),)),
        clock=lambda: NOW,
    )

    stream = next(
        item
        for item in service.fleet_snapshot()["collectors"]
        if item["collector_kind"] == "continuous_stream"
    )

    assert stream["actual_state"] == "HEALTHY"
    assert stream["health_status"] == "HEALTHY"
    assert stream["throughput"]["accepted_last_minute"] == 0
    assert stream["acquisition"]["last_accepted_fact_at"] == (
        NOW - timedelta(minutes=10)
    ).isoformat()
    assert stream["acquisition"]["freshness_seconds"] == 1.0


@pytest.mark.parametrize(
    ("lifecycle", "expected_state", "expected_health", "expected_ready"),
    [
        (None, "DEGRADED", "DELAYED", False),
        ("invalid", "DEGRADED", "DELAYED", False),
        ("valid", "HEALTHY", "HEALTHY", True),
    ],
)
def test_level2_health_exposes_projection_lifecycle_per_feed(
    lifecycle, expected_state, expected_health, expected_ready,
) -> None:
    class _Level2StreamRepository:
        def list_stream_definitions(self):
            return [
                {
                    "id": "coinbase-book-bip",
                    "source_id": 3,
                    "series_id": 31,
                    "enabled": True,
                    "desired_state": "running",
                    "control_generation": 1,
                    "provider": "COINBASE",
                    "venue": "COINBASE_DIRECT",
                    "source_kind": "stream",
                    "instrument_id": "instrument-book-bip",
                    "instrument_symbol": "BIP-20DEC30-CDE",
                    "instrument_type": "future",
                    "provider_product_id": "BIP-20DEC30-CDE",
                    "channels": ("level2", "heartbeats"),
                    "series_fact_type": "market.l2_book",
                    "contract_version": "market.l2_book.v1",
                    "lease_current": True,
                    "owner_id": "worker-1:coinbase-book-bip",
                    "lease_generation": 1,
                    "expires_at": NOW + timedelta(seconds=30),
                    "config": {
                        "schema_version": "market.stream_runtime_config.v1",
                        "product_definition_version_id": "product.v1",
                        "bbo_series_id": 32,
                        "depth_series_id": 33,
                        "response_feature_series_id": 34,
                        "trade_series_id": 35,
                        "flow_feature_series_ids": {"1": 36, "60": 37},
                        "output_series": [
                            {
                                "fact_type": "market.l2_book",
                                "schema_version": "market.l2_book.v1",
                                "series_id": 31,
                            }
                        ],
                        "runtime_policy": {},
                    },
                }
            ]

    class _BookOperationsRepository(_OperationsRepository):
        def fact_series_telemetry(self, *, series_ids):
            assert set(series_ids) == {11, 31}
            return {
                11: {
                    "last_observation_time": NOW - timedelta(seconds=12),
                    "last_accepted_at": NOW - timedelta(seconds=10),
                    "accepted_last_minute": 1,
                    "accepted_last_five_minutes": 5,
                },
                31: {
                    "last_observation_time": NOW - timedelta(minutes=20),
                    "last_accepted_at": NOW - timedelta(minutes=20),
                    "accepted_last_minute": 0,
                    "accepted_last_five_minutes": 0,
                },
            }

        def continuous_stream_telemetry(self, *, definition_ids):
            assert definition_ids == ["coinbase-book-bip"]
            return {
                "coinbase-book-bip": {
                    "last_provider_activity_at": NOW - timedelta(seconds=1),
                    "projection_lifecycle": lifecycle,
                    "projection_updated_at": NOW - timedelta(seconds=1),
                }
            }

    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_Level2StreamRepository(),
        operations_repository=_BookOperationsRepository(),
        stream_registry=CollectorAdapterRegistry(
            (CoinbaseLevel2CollectorAdapter(),)
        ),
        clock=lambda: NOW,
    )

    book = next(
        item
        for item in service.fleet_snapshot()["collectors"]
        if item["collector_id"] == "coinbase-book-bip"
    )

    assert book["actual_state"] == expected_state
    assert book["health_status"] == expected_health
    assert book["needs_attention"] is (not expected_ready)
    assert book["acquisition"]["freshness_seconds"] == 1.0
    assert book["acquisition"]["freshness_ok"] is expected_ready
    assert book["acquisition"]["projection_lifecycle"] == lifecycle
    assert book["acquisition"]["projection_ready"] is expected_ready


def test_actual_state_keeps_configured_desired_and_runtime_state_distinct():
    derive = CollectorOperationsService._actual_state

    assert derive(
        configured_state=CollectorConfiguredState.DISABLED,
        desired_state=CollectorDesiredState.RUNNING,
        worker_alive=True,
        active=False,
        retrying=False,
        recovering=False,
        has_error=False,
        has_acquisition_evidence=True,
        freshness_ok=True,
    ) == CollectorActualState.DISABLED
    assert derive(
        configured_state=CollectorConfiguredState.INVALID,
        desired_state=CollectorDesiredState.STOPPED,
        worker_alive=True,
        active=False,
        retrying=False,
        recovering=False,
        has_error=False,
        has_acquisition_evidence=False,
        freshness_ok=None,
    ) == CollectorActualState.STOPPED
    assert derive(
        configured_state=CollectorConfiguredState.ENABLED,
        desired_state=CollectorDesiredState.STOPPED,
        worker_alive=True,
        active=True,
        retrying=False,
        recovering=False,
        has_error=False,
        has_acquisition_evidence=True,
        freshness_ok=True,
    ) == CollectorActualState.STOPPING
    assert derive(
        configured_state=CollectorConfiguredState.ENABLED,
        desired_state=CollectorDesiredState.RUNNING,
        worker_alive=True,
        active=False,
        retrying=True,
        recovering=False,
        has_error=True,
        has_acquisition_evidence=True,
        freshness_ok=False,
    ) == CollectorActualState.RETRYING


def test_disabled_registration_preserves_diagnostics_without_failing_the_fleet():
    configured_state, errors = CollectorOperationsService._scheduled_registration(
        {
            "enabled": False,
            "adapter_version": "retired.adapter.v1",
            "fact_type": "unknown",
            "contract_version": "unknown.v1",
            "config": {},
        }
    )

    assert configured_state == CollectorConfiguredState.DISABLED
    assert errors == ["adapter_not_registered", "definition_schema_unsupported"]
    assert CollectorOperationsService._lifecycle_capabilities(
        configured_state=configured_state,
        registration_errors=errors,
        desired_state=CollectorDesiredState.STOPPED,
        active=False,
    ) == ["health_probe"]


def test_mutation_precondition_failures_enter_the_audit_command_path():
    operations = _OperationsRepository()
    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=operations,
        stream_registry=CollectorAdapterRegistry((_StreamAdapter(),)),
        clock=lambda: NOW,
    )

    result = service.execute_action(
        request_id="request-1",
        collector_kind=CollectorKind.CONTINUOUS_STREAM,
        collector_id="coinbase-trades",
        action=CollectorAction.RESTART,
        requested_at=NOW,
        actor_id="test-operator",
        confirmation="incorrect",
        context={"surface": "test"},
    )

    assert result["mutated"] is False
    assert result["operation"]["status"] == "failed"
    assert operations.last_action["precondition_error"].startswith(
        "collector_operation_confirmation_required"
    )


def test_idempotent_operation_replay_does_not_claim_a_second_mutation():
    operations = _OperationsRepository()
    operations.idempotent_replay = True
    service = CollectorOperationsService(
        collection_repository=_CollectionRepository(),
        stream_repository=_StreamRepository(),
        operations_repository=operations,
        stream_registry=CollectorAdapterRegistry((_StreamAdapter(),)),
        clock=lambda: NOW,
    )

    result = service.execute_action(
        request_id="request-1",
        collector_kind=CollectorKind.CONTINUOUS_STREAM,
        collector_id="coinbase-trades",
        action=CollectorAction.RESTART,
        requested_at=NOW,
        actor_id="test-operator",
        confirmation="continuous_stream:coinbase-trades:restart",
        context={"surface": "test"},
    )

    assert result["operation"]["idempotent_replay"] is True
    assert result["mutated"] is False


def test_data_plane_snapshot_reuses_canonical_fleet_metrics():
    snapshot = _service().data_plane_snapshot()

    assert snapshot["ingestion_rate_per_minute"] == 121
    assert snapshot["active_schema_count"] == 4
    assert snapshot["collector_health"] == {"HEALTHY": 2}


def test_provider_summary_is_lightweight_and_health_is_separate_from_state():
    summary = _service().provider_summary_snapshot()

    assert summary["schema_version"] == "market.collector_provider_summary.v1"
    assert len(summary["providers"]) == 1
    provider = summary["providers"][0]
    assert provider["provider"] == "COINBASE"
    assert provider["operational_state_counts"] == {"RUNNING": 2}
    assert provider["health_status"] == "HEALTHY"
    assert provider["attention_count"] == 0
    assert provider["accepted_last_minute"] == 121
    assert "collectors" not in summary
    assert "workers" not in summary["worker_fleet"]


def test_collector_page_is_bounded_searchable_and_contextual():
    page = _service().collector_page(
        provider="coinbase", query="open_interest", limit=1
    )

    assert page["schema_version"] == "market.collector_page.v1"
    assert page["provider"] == "COINBASE"
    assert page["total"] == 1
    assert len(page["collectors"]) == 1
    collector = page["collectors"][0]
    assert collector["operational_state"] == "RUNNING"
    assert collector["health_status"] == "HEALTHY"
    assert collector["needs_attention"] is False
    assert collector["capabilities"]["actions"] == [
        "health_probe",
        "stop",
        "pause",
        "restart",
    ]


def test_stopped_collectors_have_no_health_claim_or_irrelevant_actions():
    collector = {
        "configured_state": "enabled",
        "desired_state": "stopped",
        "actual_state": "STOPPED",
        "registration_errors": [],
        "error": {"active": False},
    }

    CollectorOperationsService._attach_operator_projection(collector)

    assert collector["operational_state"] == "STOPPED"
    assert collector["health_status"] == "NOT_APPLICABLE"
    assert collector["needs_attention"] is False
    assert CollectorOperationsService._lifecycle_capabilities(
        configured_state=CollectorConfiguredState.ENABLED,
        registration_errors=[],
        desired_state=CollectorDesiredState.STOPPED,
        active=False,
    ) == ["health_probe", "start"]


def test_disabled_registration_errors_remain_visible_without_false_attention():
    collector = {
        "configured_state": "disabled",
        "desired_state": "stopped",
        "actual_state": "DISABLED",
        "registration_errors": ["adapter_not_registered"],
        "error": {"active": False},
    }

    CollectorOperationsService._attach_operator_projection(collector)

    assert collector["operational_state"] == "DISABLED"
    assert collector["health_status"] == "NOT_APPLICABLE"
    assert collector["needs_attention"] is False
    assert collector["attention_reason"] is None
    assert collector["registration_errors"] == ["adapter_not_registered"]


@pytest.mark.parametrize("kind,collector_id", [
    (CollectorKind.SCHEDULED_FACT, "coinbase-oi"),
    (CollectorKind.CONTINUOUS_STREAM, "coinbase-trades"),
])
def test_history_catalogs_do_not_depend_on_fact_or_fleet_availability(
    monkeypatch, kind, collector_id,
):
    service = _service()
    scheduled = service.collection_repository.list_definitions()
    continuous = service.stream_repository.list_stream_definitions()
    monkeypatch.setattr(
        service.collection_repository, "list_definitions",
        lambda *, definition_id: [row for row in scheduled if row["id"] == definition_id],
    )
    monkeypatch.setattr(
        service.stream_repository, "list_stream_definitions",
        lambda *, definition_id: [row for row in continuous if row["id"] == definition_id],
    )

    def unavailable(*args, **kwargs):
        raise AssertionError("History must not load fleet, recent facts, or full detail")

    monkeypatch.setattr(service, "fleet_snapshot", unavailable)
    monkeypatch.setattr(service, "detail", unavailable)
    monkeypatch.setattr(service.operations_repository, "recent_facts", unavailable, raising=False)
    runtime = {"occurred_at": NOW.isoformat(), "event_type": "connected"}
    quality = {"detected_at": (NOW - timedelta(seconds=1)).isoformat(),
               "classification": "disconnect"}
    operation = {"requested_at": (NOW - timedelta(seconds=2)).isoformat(),
                 "action": "restart", "status": "succeeded"}
    gap = {"classification": "collection_schedule_missed"}

    def scoped(rows):
        def read(*, definition_id, limit):
            assert definition_id == collector_id
            assert limit == 2
            return rows
        return read

    def operations(*, collector_id: str, collector_kind, limit):
        assert collector_kind == kind
        assert collector_id == ("coinbase-oi" if kind == CollectorKind.SCHEDULED_FACT else "coinbase-trades")
        assert limit == 2
        return [operation]

    monkeypatch.setattr(service.operations_repository, "list_operations", operations, raising=False)
    monkeypatch.setattr(
        service.collection_repository, "list_attempts", scoped([runtime]), raising=False,
    )
    monkeypatch.setattr(
        service.operations_repository, "list_stream_events", scoped([runtime]), raising=False,
    )
    monkeypatch.setattr(
        service.operations_repository, "list_stream_quality_events", scoped([quality]), raising=False,
    )

    def gaps(*, series_ids, limit):
        assert series_ids == ([11] if kind == CollectorKind.SCHEDULED_FACT else [21, 22, 23, 24, 25])
        assert limit == 2
        return [gap]

    monkeypatch.setattr(service.operations_repository, "list_gap_evidence", gaps, raising=False)
    events = service.event_catalog(collector_kind=kind, collector_id=collector_id, limit=2)
    assert events["collector_kind"] == kind.value
    assert [row["event_type"] for row in events["events"]] == (
        ["connected", "operation.restart"] if kind == CollectorKind.SCHEDULED_FACT
        else ["connected", "quality.disconnect"]
    )
    result = service.gap_catalog(collector_kind=kind, collector_id=collector_id, limit=2)
    assert result["gaps"] == [gap]
    assert result["quality_events"] == ([] if kind == CollectorKind.SCHEDULED_FACT else [quality])
    for method in (service.event_catalog, service.gap_catalog):
        with pytest.raises(ValueError, match="collector_unknown"):
            method(collector_kind=kind, collector_id="missing", limit=2)


def test_history_catalog_rejects_unregistered_definition(monkeypatch):
    service = _service()
    row = {**service.stream_repository.list_stream_definitions()[0], "provider": "UNREGISTERED"}
    monkeypatch.setattr(
        service.stream_repository, "list_stream_definitions",
        lambda **kwargs: [row],
    )
    for method in (service.event_catalog, service.gap_catalog):
        with pytest.raises(ValueError, match="collector_unknown"):
            method(collector_kind=CollectorKind.CONTINUOUS_STREAM,
                   collector_id=row["id"])


@pytest.mark.parametrize("collector_present", [False, True])
def test_maintenance_liveness_cannot_impersonate_collection(monkeypatch, collector_present):
    service = _service()
    collectors = service.collection_repository.list_worker_states()
    maintenance = {**collectors[0], "worker_id": "maintenance-only",
                   "worker_role": "market_storage_maintenance", "context": {}}
    monkeypatch.setattr(service.collection_repository, "list_worker_states",
                        lambda: [maintenance] + (collectors if collector_present else []))
    snapshot = service.fleet_snapshot()
    if collector_present:
        assert all(item["actual_state"] == "HEALTHY" for item in snapshot["collectors"])
    else:
        assert all(item["actual_state"] != "HEALTHY" for item in snapshot["collectors"])


@pytest.mark.parametrize("lifecycle", ["invalid", "open_valid", "closed_valid", None])
def test_trade_flow_coverage_is_distinct_from_provider_freshness(monkeypatch, lifecycle):
    service = _service()
    monkeypatch.setattr(service.operations_repository, "continuous_stream_telemetry",
        lambda **_: {"coinbase-trades": {
            "last_provider_activity_at": NOW - timedelta(seconds=1),
            "projection_lifecycle": lifecycle,
            "projection_updated_at": NOW if lifecycle else None,
        }},
    )
    stream = next(item for item in service.fleet_snapshot()["collectors"]
                  if item["collector_id"] == "coinbase-trades")
    invalid = lifecycle == "invalid"
    assert stream["operational_state"] == "RUNNING"
    assert stream["actual_state"] == ("DEGRADED" if invalid else "HEALTHY")
    assert stream["health_status"] == ("DELAYED" if invalid else "HEALTHY")
    assert stream["attention_reason"] == ("trade_coverage_invalid" if invalid else None)
    assert stream["acquisition"]["projection_lifecycle"] == lifecycle
    assert stream["acquisition"]["projection_ready"] is (False if invalid else None)
    assert stream["acquisition"]["freshness_ok"] is True
    provider = service.provider_summary_snapshot()["providers"][0]
    assert provider["attention_count"] == int(invalid)
    assert provider["health_status"] == stream["health_status"]
    if invalid:
        # The original rejection can age out of the last 50 events.
        monkeypatch.setattr(service, "detail", lambda **_: {
            "collector": stream, "observed_at": NOW.isoformat(), "quality_events": [],
            "recent_facts": [], "gaps": [],
        })
        diagnostic = service.diagnose(collector_kind="continuous_stream", collector_id="coinbase-trades")
        assert diagnostic["recommended_action"] == "inspect_gap_evidence"
        assert diagnostic["likely_failing_boundary"] == "gaps_recovery"


@pytest.mark.parametrize(
    ("condition", "health", "reason"),
    [
        ("stale", "DELAYED", "acquisition_delayed"),
        ("dead", "DELAYED", "acquisition_delayed"),
        ("error", "FAILED", "acquisition_failed"),
        ("paused", "NOT_APPLICABLE", None),
    ],
)
def test_trade_coverage_preserves_transport_error_and_stop_precedence(condition, health, reason):
    service = _service()
    definition = service.stream_repository.list_stream_definitions()[0]
    if condition == "paused":
        definition["desired_state"] = "paused"
    stream = service._project_continuous(
        definition=definition,
        worker={"worker_id": "worker", "state": "idle", "alive": condition != "dead",
                "heartbeat_at": NOW if condition != "dead" else NOW - timedelta(days=1)},
        supervisor={"errors": {"coinbase-trades": "bad"} if condition == "error" else {}},
        telemetry={},
        stream_telemetry={
            "last_provider_activity_at": NOW - timedelta(days=int(condition == "stale")),
            "projection_lifecycle": "invalid",
        },
        now=NOW,
    )
    service._attach_operator_projection(stream)
    assert stream["attention_reason"] == reason
    assert stream["health_status"] == health
    assert stream["acquisition"]["projection_ready"] is False
