from market_data.collector_operations import (
    CollectorAction,
    CollectorActualState,
    CollectorDesiredState,
    CollectorDiagnosticBoundary,
    CollectorKind,
)
from portal.backend.service.storage.repos.collector_operations import (
    PostgresCollectorOperationsRepository,
)


def test_collector_lifecycle_vocabulary_is_closed_and_provider_neutral():
    assert {item.value for item in CollectorKind} == {
        "scheduled_fact",
        "continuous_stream",
    }
    assert {item.value for item in CollectorDesiredState} == {
        "running",
        "stopped",
        "paused",
    }
    assert {item.value for item in CollectorActualState} == {
        "DISABLED",
        "STOPPED",
        "PAUSED",
        "STARTING",
        "HEALTHY",
        "DEGRADED",
        "RETRYING",
        "RECOVERING",
        "FAILED",
        "STOPPING",
    }


def test_collector_actions_encode_mutation_and_confirmation_boundaries():
    assert CollectorAction.HEALTH_PROBE.mutates is False
    assert CollectorAction.DIAGNOSE.mutates is False
    assert CollectorAction.START.mutates is True
    assert CollectorAction.STOP.requires_confirmation is True
    assert CollectorAction.RESTART.requires_confirmation is True
    assert CollectorAction.RECOVER.requires_confirmation is True
    assert CollectorAction.PAUSE.requires_confirmation is False


def test_collector_diagnostic_boundaries_stop_provider_logic_at_backend():
    assert {item.value for item in CollectorDiagnosticBoundary} == {
        "registration",
        "worker",
        "scheduler",
        "ownership",
        "provider",
        "canonicalization",
        "schema",
        "persistence",
        "freshness",
        "gaps_recovery",
    }


def test_collector_lifecycle_transitions_keep_configuration_code_owned():
    transition = PostgresCollectorOperationsRepository._transition

    target, force_generation, error = transition(
        action=CollectorAction.START,
        configured_enabled=True,
        desired_state=CollectorDesiredState.STOPPED,
    )
    assert (target, force_generation, error) == (
        CollectorDesiredState.RUNNING,
        False,
        None,
    )

    target, force_generation, error = transition(
        action=CollectorAction.RESTART,
        configured_enabled=True,
        desired_state=CollectorDesiredState.RUNNING,
    )
    assert (target, force_generation, error) == (
        CollectorDesiredState.RUNNING,
        True,
        None,
    )

    target, force_generation, error = transition(
        action=CollectorAction.RESUME,
        configured_enabled=False,
        desired_state=CollectorDesiredState.PAUSED,
    )
    assert target == CollectorDesiredState.PAUSED
    assert force_generation is False
    assert error == "collector_configured_disabled"


def test_collector_recovery_cannot_bypass_a_registered_capability_handler():
    target, force_generation, error = (
        PostgresCollectorOperationsRepository._transition(
            action=CollectorAction.RECOVER,
            configured_enabled=True,
            desired_state=CollectorDesiredState.RUNNING,
        )
    )
    assert target == CollectorDesiredState.RUNNING
    assert force_generation is False
    assert error == "collector_recovery_requires_capability_handler"


def test_stream_coverage_uses_one_snapshot_and_latest_matching_interval(monkeypatch):
    from contextlib import nullcontext
    from unittest.mock import Mock

    from portal.backend.service.storage.repos import collector_operations as repo

    # Frozen interval ids from the two existing writers' v1 preimage, including epoch zero.
    first = "057e9ffb395f616fe11da4959c0ff03441b25a4b13674b50c894165391b6f28a"
    second = "a121381140ecf1b22ae8976595b42c80a0b2cd5b0caa4461e9505700fe67a952"
    trade = dict(definition_id="coinbase-trades", contract_version="market.trade.v1",
                 session_id="session-1", connection_epoch=0, provider_product_id="BIP-20DEC30-CDE",
                 projection_lifecycle=None, projection_updated_at=None, last_provider_activity_at="now")
    other = dict(trade, definition_id="other", connection_epoch=1)
    book = dict(trade, definition_id="book", contract_version="market.l2_book.v1",
                projection_lifecycle="valid", projection_updated_at="now")
    missing = dict(trade, definition_id="new", session_id=None, connection_epoch=None,
                   last_provider_activity_at=None)
    valid_scope = dict(trade, interval_id=first, channel="market_trades", status="invalid", known_at="then")
    stale = dict(other, interval_id=second, channel="market_trades", status="invalid",
                 known_at="then", connection_epoch=0)
    session = Mock()
    monkeypatch.setattr(repo.db, "session", lambda: nullcontext(session))
    calls = []

    def execute(sql, params=None):
        result = Mock()
        if not params:
            assert "REPEATABLE READ, READ ONLY" in str(sql)
        elif "definition_ids" in params:
            result.mappings().all.return_value = [book] if len(params["definition_ids"]) == 1 else [
                trade, other, book, missing
            ]
        else:
            assert set(params["interval_ids"]) == {first, second}
            assert "ORDER BY revision DESC" in str(sql) and "LIMIT 1" in str(sql)
            result.mappings().all.return_value = [valid_scope, stale]
        calls.append(params)
        return result

    session.execute.side_effect = execute
    telemetry = PostgresCollectorOperationsRepository().continuous_stream_telemetry
    rows = telemetry(definition_ids=["coinbase-trades", "other", "book", "new"])
    assert len(calls) == 3 and calls[0] is None
    assert rows["coinbase-trades"] == dict(definition_id="coinbase-trades",
        last_provider_activity_at="now", projection_lifecycle="invalid", projection_updated_at="then")
    assert rows["other"]["projection_lifecycle"] is None
    assert rows["new"]["projection_lifecycle"] is None
    assert rows["book"]["projection_lifecycle"] == "valid"
    assert telemetry(definition_ids=["book"]) == {"book": rows["book"]}
    assert len(calls) == 5
