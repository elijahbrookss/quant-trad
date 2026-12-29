import asyncio
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import os
from pathlib import Path

import pytest
from sqlalchemy import text

from data_providers.streams.contracts import ProviderRawMessage
from market_data.archive import FilesystemRawArchiveObjectStore, RawArchiveReadLimits
from market_data.archive_verification import ArchiveVerificationLimits
from market_data.contracts import SourceIdentity
from market_data.fact_archive import archive_evidence_hash
from market_data.market_state import BBO_FACT_TYPE, BBO_FACT_VERSION, DEPTH_FACT_TYPE, DEPTH_FACT_VERSION
from portal.backend.db.market_data_models import MarketBookValidityIntervalVersionRecord, MarketStreamSessionEventRecord
from portal.backend.service.market.collector_operations_service import CollectorOperationsService
from portal.backend.service.market.continuous_stream_collector import (
    CoinbaseContinuousTransportAdapter, CoinbaseLevel2BookProjectionAdapter,
    CoinbaseMarketTradeProjectionAdapter, ContinuousStreamRuntime,
)
from portal.backend.service.storage.repos import collector_operations, market_structure
from scripts.db import canonical_cold_provider_boundary as boundary
from scripts.db import canonical_cold_collector_drain as drain
from scripts.db import canonical_cold_collector_restart as restart
from tests.test_market_data.test_fact_storage_tiers_db import storage  # noqa: F401


pytestmark = pytest.mark.db


def _definition(storage, structures, channel, product):
    name = f"fixture-boundary-{channel}"
    fact_type = "market.trade" if channel == "market_trades" else "market.l2_book"
    source = SourceIdentity(provider="COINBASE", venue="COINBASE_DIRECT", source_kind="stream", adapter_version=name)
    source_id = storage.repo.register_source(source)
    series_id = storage.repo.register_series(instrument_id="storage-fixture", fact_type=fact_type,
                                            contract_version=f"{fact_type}.v1", timeframe_seconds=None)
    now = datetime.now(UTC)
    product_version = f"{name}.product.v1"
    structures.register_product_definition(definition_version_id=product_version, source_id=source_id,
        instrument_id="storage-fixture", provider_product_id=product, product_type="spot", venue=source.venue,
        status="fixture", base_currency="BTC", quote_currency="USD", provider_size_unit="base", contract_size=None,
        price_increment=None, base_increment=None, effective_at=now, received_at=now, provenance={"fixture": name})
    config = {"product_definition_version_id": product_version, "provider_size_unit": "base",
              "base_currency": "BTC", "quote_currency": "USD", "runtime_policy": {"segment_max_seconds": 1}}
    if channel == "level2":
        for api_key, fact, schema in (("bbo_series_id", BBO_FACT_TYPE, BBO_FACT_VERSION),
                                      ("depth_series_id", DEPTH_FACT_TYPE, DEPTH_FACT_VERSION)):
            config[api_key] = storage.repo.register_series(instrument_id="storage-fixture", fact_type=fact,
                                                           contract_version=schema, timeframe_seconds=1)
    else:
        for key, fact in (("aggregate_series_ids", "market.trade_flow"), ("flow_feature_series_ids", "market.trade_flow_feature")):
            config[key] = {str(interval): storage.repo.register_series(instrument_id="storage-fixture", fact_type=fact,
                contract_version=f"{fact}.v1", timeframe_seconds=interval) for interval in (1, 60)}
    structures.upsert_stream_definition(definition_id=name, source_id=source_id, series_id=series_id,
        provider=source.provider, venue=source.venue, provider_product_id=product, channels=(channel, "heartbeats"),
        auth_mode="public", contract_version=f"{fact_type}.v1", max_spool_bytes=1024**2,
        max_segment_bytes=256 * 1024, config=config)
    return name


def _messages(claim, channel, *, resumed, inject_gap, trailing_heartbeat=False):
    now = datetime.now(UTC)
    for index in range(5 if trailing_heartbeat else 4):
        when = (now + timedelta(microseconds=index)).isoformat()
        sequence = index if not (inject_gap and index == 3) else index + 1
        if index == 0:
            data = {"channel": "subscriptions", "events": [{"subscriptions": {channel: [claim.provider_product_id]}}]}
        elif index in (1, 4):
            data = {"channel": "heartbeats", "events": [{"current_time": when, "heartbeat_counter": "1" if index == 1 else "2"}]}
        elif channel == "market_trades":
            data = {"channel": channel, "events": [{"type": "snapshot" if index == 2 else "update", "trades": [{
                "trade_id": str(1000 * int(resumed) + index), "product_id": claim.provider_product_id,
                "price": "100", "size": "2", "side": "BUY", "time": when}]}]}
        else:
            levels = [("bid", "99", "10"), ("offer", "101", "11")] if index == 2 else [("bid", "99", "12")]
            data = {"channel": "l2_data", "events": [{"type": "snapshot" if index == 2 else "update",
                "product_id": claim.provider_product_id, "updates": [
                    {"side": side, "price_level": price, "new_quantity": quantity, "event_time": when}
                    for side, price, quantity in levels]}]}
        yield ProviderRawMessage.build(provider=claim.provider, venue=claim.venue, stream_session_id=claim.session_id,
            connection_epoch=0, receive_ordinal=index + 1, received_at=when,
            raw_frame=json.dumps(data | {"timestamp": when, "sequence_num": sequence}))


class ScriptedCoinbaseTransport(CoinbaseContinuousTransportAdapter):
    def __init__(self, channel, *, inject_gap, resumed, received, stopped, roll_live_segment=False, trailing_heartbeat=False):
        self.trailing_heartbeat = trailing_heartbeat
        self.channel = channel
        self.inject_gap = inject_gap
        self.resumed = resumed
        self.received = received
        self.stopped = stopped
        self.roll_live_segment = roll_live_segment
        self.claim = None

    def create_stream(self, claim):
        self.claim = claim
        return self

    async def connect(self):
        return 0

    async def subscribe(self, subscriptions):
        assert len(subscriptions) == 1

    async def raw_messages(self):
        for row in _messages(self.claim, self.channel, resumed=self.resumed, inject_gap=self.inject_gap,
                             trailing_heartbeat=self.trailing_heartbeat):
            if self.roll_live_segment and row.receive_ordinal == 4:
                await asyncio.sleep(1.15)
            # Stop while the runtime consumes the invalidating frame. Its
            # finalizer still persists typed quality and the terminal receipt.
            if self.inject_gap and row.receive_ordinal == 4:
                self.stopped.set()
            yield row
        self.received.set()
        await self.stopped.wait()

    async def close(self):
        pass


def test_previously_published_open_book_does_not_prove_a_clean_stop(storage, tmp_path, monkeypatch):
    from tests.test_market_data.test_fact_raw_lineage_db import _publish_book_result, _raw_book_fixture

    fixture = _raw_book_fixture(storage, tmp_path / "source", monkeypatch, continuous_sequence=True)
    structures, claim = fixture.structures, fixture.claim
    with storage.database._engine.begin() as conn:
        conn.execute(text("""UPDATE market.stream_definitions SET enabled=true,desired_state='running'
            WHERE id=:id"""), {"id": claim.definition_id})
    for index in range(len(fixture.results)):
        _publish_book_result(fixture, index)
    raw = fixture.raws[-1]
    structures.append_session_event(
        claim, event_ordinal=0, connection_epoch=0, event_type="book_segment_canonicalized",
        occurred_at=datetime.now(UTC), evidence={
            "manifest_id": fixture.manifests[-1], "spool_segment_id": raw.spool_segment_id,
            "record_count": 1, "lifecycle": "valid", "terminal": False,
        },
    )
    with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        before = drain.capture_collector_tail(conn, stream_ids=(claim.definition_id,), poll_ids=(), check=lambda: None)
    assert before["streams"][0]["last_receive_ordinal"] == raw.receive_ordinal
    structures.append_session_event(
        claim, event_ordinal=1, connection_epoch=0, event_type="continuous_capture_stopped",
        occurred_at=datetime.now(UTC), reason="supervisor_stop_requested",
        evidence={"raw_record_count": raw.receive_ordinal, "invalid_stream_state": False},
    )
    structures.release(claim)
    empty = tmp_path / "empty"
    empty.mkdir()
    limits = drain.CollectorDrainLimits(ArchiveVerificationLimits(max_objects=16, max_bytes=16 * 1024**2),
                                       RawArchiveReadLimits(max_rows=64), max_events=64, max_raw_rows=64,
                                       max_spool_entries=64)
    with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
        conn.exec_driver_sql("SET TRANSACTION READ ONLY")
        with pytest.raises(RuntimeError, match="collector_drain_book_terminal_missing"):
            drain.verify_collector_drain(
                conn, before=before, source_commit_seq=before["source_commit_seq"], spool_root=empty,
                store=fixture.store, limits=limits, check=lambda: None,
            )


@pytest.mark.parametrize(("channel", "heartbeat", "paused"), [
    pytest.param("market_trades", False, False, id="market_trades"),
    pytest.param("level2", False, False, id="level2"),
    pytest.param("level2", True, False, id="level2-heartbeat"),
    pytest.param("level2", True, True, id="level2-paused"),
    pytest.param("market_trades", False, True, id="trades-paused"),
])
def test_native_provider_boundary_drain_and_restart(storage, tmp_path, monkeypatch, channel, heartbeat, paused):
    tail_count = 5 if heartbeat else 4
    monkeypatch.setattr(market_structure, "db", storage.database)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    monkeypatch.setenv("MARKET_STRUCTURE_WORKING_ROOT", str(tmp_path))
    structures = market_structure.market_structure_repository
    product = "BIP-FIXTURE" if channel == "level2" else "BTC-FIXTURE"
    definition_id = _definition(storage, structures, channel, product)
    with storage.database._engine.begin() as conn:
        conn.execute(text("""UPDATE market.stream_definitions SET enabled=true,desired_state='running'
            WHERE id=:id"""), {"id": definition_id})
        conn.execute(text("""
            INSERT INTO market.collection_definitions
                (id,source_id,series_id,enabled,desired_state,poll_interval_seconds,next_scheduled_at,available_at)
            SELECT 'fixture-scheduled-poll',source_id,series_id,true,'running',60,now(),now()
            FROM market.stream_definitions WHERE id=:id
        """), {"id": definition_id})
    if channel == "level2":
        prior = structures.claim_stream(definition_id=definition_id, owner_id="fixture-prior", lease_seconds=30, bounded=True)
        structures.record_quality_event(prior, connection_epoch=1, receive_ordinal=2, channel=channel,
            classification="book_invalid", reason="canonical_raw_reference_prefix_budget_exceeded (fixture)", detected_at=datetime.now(UTC))
        structures.release(prior)
    runtime = ContinuousStreamRuntime(repository=structures)
    projection = CoinbaseMarketTradeProjectionAdapter() if channel == "market_trades" else CoinbaseLevel2BookProjectionAdapter()
    store = FilesystemRawArchiveObjectStore(tmp_path / "objects")
    limits = drain.CollectorDrainLimits(ArchiveVerificationLimits(max_objects=16, max_bytes=16 * 1024**2),
                                       RawArchiveReadLimits(max_rows=64), max_events=64, max_raw_rows=64,
                                       max_spool_entries=64)

    def snapshot(phase):
        with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            return boundary.capture(conn, phase=phase, definition_id=definition_id,
                                    spool_root=tmp_path / "spool", object_store=store)

    async def run():
        received, stopped = asyncio.Event(), asyncio.Event()
        transport = ScriptedCoinbaseTransport(channel, inject_gap=False, resumed=False, received=received, stopped=stopped,
                                              trailing_heartbeat=heartbeat)
        task = asyncio.create_task(runtime.run(definition_id=definition_id, owner_id="fixture-old", stop_requested=stopped.is_set,
            bounded_validation=not paused, storage_root=tmp_path, projection=projection, transport=transport))
        await asyncio.wait_for(received.wait(), timeout=10)
        pre_stop = snapshot("pre_stop")
        with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            with pytest.raises(RuntimeError, match="approved_roster_changed"):
                drain.capture_collector_tail(conn, stream_ids=(definition_id,), poll_ids=(), check=lambda: None)
            collector_tail = drain.capture_collector_tail(
                conn, stream_ids=(definition_id,), poll_ids=("fixture-scheduled-poll",), check=lambda: None,
            )

        actor = "fixture:drain"

        def control(action):
            result = service.execute_action(
                request_id=drain.drain_control_request_id(collector_tail, definition_id, action),
                collector_kind="continuous_stream", collector_id=definition_id, action=action,
                actor_id=actor, requested_at=datetime.now(UTC), context={"reason": "fixture drain"},
                confirmation=f"continuous_stream:{definition_id}:{action}",
            )
            assert result["operation"]["status"] == "succeeded"
            return result

        if paused:
            from unittest.mock import Mock

            monkeypatch.setattr(collector_operations, "db", storage.database)
            service = CollectorOperationsService()
            # Fail only the response refresh after a real ledger commit. The
            # identical request recovers the original receipt without reapplying.
            view = {"registration_errors": []}
            monkeypatch.setattr(service, "_find_collector", Mock(side_effect=[
                view, TimeoutError("refresh lost"), view, view, view,
            ]))
            with pytest.raises(TimeoutError, match="refresh lost"):
                control("pause")
            replay = control("pause")
            pause = replay["operation"]
            assert not replay["mutated"] and pause["idempotent_replay"]
        stopped.set()
        first = await asyncio.wait_for(task, timeout=15)
        if paused:
            with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                with pytest.raises(RuntimeError, match="approved_roster_changed"):
                    drain.verify_collector_drain(
                        conn, before=collector_tail, source_commit_seq=snapshot("drained")["watermark"],
                        spool_root=tmp_path / "spool", store=store, limits=limits, check=lambda: None, pause_actor=actor,
                    )
            resume = control("resume")["operation"]
        drained = snapshot("drained")
        with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
            conn.exec_driver_sql("SET TRANSACTION READ ONLY")
            parameters = dict(before=collector_tail, source_commit_seq=drained["watermark"], spool_root=tmp_path / "spool",
                              store=store, limits=limits, check=lambda: None)
            if paused:
                with pytest.raises(RuntimeError, match="stream_definition_changed"):
                    drain.verify_collector_drain(conn, **parameters)
                with pytest.raises(RuntimeError, match="control_mismatch"):
                    drain.verify_collector_drain(conn, **parameters, pause_actor="another")
                parameters["pause_actor"] = actor
            assert collector_tail["source_commit_seq"] == pre_stop["watermark"]
            with pytest.raises(RuntimeError, match="commit_boundary_changed"):
                drain.verify_collector_drain(conn, **{**parameters, "source_commit_seq": drained["watermark"] + 1})
            pending = tmp_path / "spool" / "pending.open"
            pending.write_bytes(b"fixture")
            with pytest.raises(RuntimeError, match="pending_spool"):
                drain.verify_collector_drain(conn, **parameters)
            pending.unlink()
            with pytest.raises(RuntimeError, match="raw_row_budget_exceeded"):
                drain.verify_collector_drain(conn, **{**parameters, "limits": replace(limits, max_raw_rows=3)})
            manifest_path = store.local_path(drained["manifests"][-1]["object_key"])
            original = manifest_path.read_bytes()
            manifest_path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
            try:
                with pytest.raises(RuntimeError, match="archive_verification_checksum_mismatch"):
                    drain.verify_collector_drain(conn, **parameters)
            finally:
                manifest_path.write_bytes(original)
            verified_drain = drain.verify_collector_drain(conn, **parameters)
            assert verified_drain["pre_stop_sha256"] == collector_tail["sha256"]
            assert verified_drain["streams"][0]["last_receive_ordinal"] == tail_count
            assert verified_drain["streams"][0]["segments"][0]["mappings"]["count"] == tail_count
            assert verified_drain["streams"][0]["interruption"]["missing_events"] is None
            assert verified_drain["polls"][0]["first_due_at_risk"]
            if paused:
                pair = verified_drain["streams"][0]["pause_pair"]
                assert (pair["pause_id"], pair["resume_id"]) == (pause["id"], resume["id"])
                assert verified_drain["streams"][0]["definition"]["control_generation"] == (
                    collector_tail["streams"][0]["definition"]["control_generation"] + 2
                )
        tail = verified_drain["streams"][0]["segments"][-1]
        if channel == "level2":
            close, = (row for row in drained["coverage"] if row["status"] == "closed_valid")
            assert tail["book_close"]["id"] == close["id"]
            assert tail["book_close"]["closing_receive_ordinal"] == tail_count
            assert tail["book_close"]["last_receive_ordinal"] == close["last_receive_ordinal"] == 4
            if heartbeat:
                assert tail["book_close"]["closing_event_ordinal"] == 0
        else:
            assert "book_close" not in tail
        if channel == "level2" and not paused:
            # The valid receipt alone cannot certify a stale projection. Roll
            # back this disposable mutation before testing normal intake.
            with storage.database._engine.connect() as conn:
                assert conn.execute(text("""
                    UPDATE market.book_reconstruction_state SET lease_generation=lease_generation+1
                    WHERE definition_id=:id
                """), {"id": definition_id}).rowcount == 1
                with pytest.raises(RuntimeError, match="collector_drain_book_closure_unconfirmed"):
                    drain.verify_collector_drain(conn, **parameters)
            # Validity history is append-only. In one rollback-only transaction
            # supersede the real close, then supply a different candidate without
            # an opener and finally with an opener but the wrong closing ID.
            validity = MarketBookValidityIntervalVersionRecord.__table__
            with storage.database._engine.connect() as conn:
                opening, closing = conn.execute(
                    validity.select().where(validity.c.interval_id == close["interval_id"]).order_by(validity.c.revision)
                ).mappings()
                conn.execute(validity.insert().values(**{**closing, "id": "newer", "revision": 3}))
                conn.execute(validity.insert().values(**{**closing, "id": "other-close", "interval_id": "other"}))
                with pytest.raises(RuntimeError, match="collector_drain_book_closure_unconfirmed"):
                    drain.verify_collector_drain(conn, **parameters)
                conn.execute(validity.insert().values(**{**opening, "id": "other-open", "interval_id": "other"}))
                with pytest.raises(RuntimeError, match="collector_drain_book_closure_identity_changed"):
                    drain.verify_collector_drain(conn, **parameters)
        if not paused:
            received, stopped = asyncio.Event(), asyncio.Event()
            transport = ScriptedCoinbaseTransport(channel, inject_gap=channel == "level2", resumed=True, received=received, stopped=stopped)
            task = asyncio.create_task(runtime.run(definition_id=definition_id, owner_id="fixture-new", stop_requested=stopped.is_set,
                bounded_validation=not paused, storage_root=tmp_path, projection=projection, transport=transport))
            if channel == "market_trades":
                await asyncio.wait_for(received.wait(), timeout=10)
                stopped.set()
            second = await asyncio.wait_for(task, timeout=15)
            resumed = snapshot("resumed")

        started_at = datetime.now(UTC)
        received, stopped = asyncio.Event(), asyncio.Event()
        transport = ScriptedCoinbaseTransport(channel, inject_gap=False, resumed=2, received=received, stopped=stopped,
                                              roll_live_segment=True)
        task = asyncio.create_task(runtime.run(definition_id=definition_id, owner_id="fixture-live", stop_requested=stopped.is_set,
            bounded_validation=not paused, storage_root=tmp_path, projection=projection, transport=transport))
        await asyncio.wait_for(received.wait(), timeout=10)

        def verify_live():
            with storage.database._engine.connect().execution_options(isolation_level="REPEATABLE READ") as conn, conn.begin():
                conn.exec_driver_sql("SET TRANSACTION READ ONLY")
                return restart.verify_collector_restart(
                    conn, drained=verified_drain, started_at=started_at, store=store, limits=limits, check=lambda: None,
                )

        try:
            deadline = asyncio.get_running_loop().time() + 10
            while True:
                if task.done():
                    await task
                    pytest.fail("live fixture collector exited")
                try:
                    verify_live()
                except restart.CollectorRestartPending as error:
                    if "poll_reconciliation_pending" in str(error):
                        break
                    if asyncio.get_running_loop().time() > deadline:
                        raise
                else:
                    pytest.fail("scheduled gap evidence was missing")
                await asyncio.sleep(.05)
            poll = verified_drain["polls"][0]
            due = datetime.fromisoformat(poll["first_due_at_risk"])
            storage.repo.record_gap_evidence(
                series_id=poll["series_id"], source_id=poll["source_id"], start=due, end=due + timedelta(seconds=60),
                classification="collection_schedule_missed", expected_count=1, observed_count=0,
                evidence={"definition_id": poll["id"], "schema_version": "market_collection_gap.v1"},
            )
            operational = verify_live()
            assert operational["drained_sha256"] == verified_drain["sha256"]
            restored = operational["streams"][0]
            assert restored["connection"]["session_id"] == transport.claim.session_id
            assert set(restored["markers"]) == {"subscription", "heartbeat", "coverage_opened"}
            assert restored["interruption"]["after"] < restored["interruption"]["before"]
            assert restored["interruption"]["missing_events"] is None
            assert bool(restored["checkpoint"]) == (channel == "level2")
            assert operational["polls"][0]["occurrences"][0]["status"] == "missed"
            if paused:
                # The latest lease is still live. An earlier different session
                # in the same restart window must nevertheless block acceptance.
                events = MarketStreamSessionEventRecord.__table__
                with storage.database._engine.connect() as conn:
                    streams, _ = drain._roster(conn, stream_ids=(definition_id,),
                                               poll_ids=("fixture-scheduled-poll",), check=lambda: None)
                    current = conn.execute(
                        events.select().where(events.c.id == restored["connection"]["id"])
                    ).mappings().one()
                    conn.execute(events.insert().values(**{
                        **current, "id": "other-connect", "session_id": "other-session",
                        "occurred_at": started_at, "owner_id": "another",
                    }))
                    with pytest.raises(RuntimeError, match="restart_intervening_owner_or_control"):
                        restart._new_session(conn, streams[0], verified_drain["streams"][0],
                                             started_at=started_at, now=datetime.now(UTC))
                # A second, same-state resume rewrites the control request but
                # does not increment the generation. Refuse the later scope.
                other = collector_operations.PostgresCollectorOperationsRepository().apply_lifecycle_action(
                    request_id="fixture-extra", collector_kind="continuous_stream", collector_id=definition_id,
                    action="resume", requested_at=datetime.now(UTC), actor_id=actor,
                )
                assert other["status"] == "succeeded" and not other["evidence"]["generation_changed"]
                with pytest.raises(RuntimeError, match="restart_intervening_owner_or_control"):
                    verify_live()
        finally:
            stopped.set()
            final = await asyncio.wait_for(task, timeout=15)
        if paused:
            second, resumed = final, snapshot("resumed")
        return pre_stop, drained, resumed, first, second

    pre_stop, drained, resumed, first, second = asyncio.run(run())
    output = boundary.validate(pre_stop, drained, resumed)
    assert first["spool_backlog_bytes"] == second["spool_backlog_bytes"] == 0
    assert output["pre_stop_tail_records"] == first["raw_records"] == tail_count
    assert second["raw_records"] == 4
    assert output["interruption"]["missing_events"] is None
    if channel == "level2":
        assert len(output["pre_existing_bip_prefix_evidence"]) == 1
        if paused:
            assert output["new_interval"]["status"] == "closed_valid"
        else:
            assert any(row["classification"] == "sequence_gap" for row in output["post_start_events"])
    else:
        assert output["new_interval"]["status"] == "closed_valid"
        assert not output["pre_existing_events"] and not output["post_start_events"]
    bad = deepcopy(drained)
    bad["raw"].pop()
    bad["sha256"] = archive_evidence_hash({key: value for key, value in bad.items() if key != "sha256"})
    with pytest.raises(RuntimeError, match="lost or changed a durable pre-stop raw receipt"):
        boundary.validate(pre_stop, bad, resumed)
    if not paused and not heartbeat and (directory := os.getenv("QT_PROVIDER_BOUNDARY_FIXTURE_OUTPUT")):
        destination = Path(directory)
        for evidence in (pre_stop, drained, resumed):
            (destination / f"{channel}-{evidence['phase']}.json").write_text(json.dumps(evidence, indent=2) + "\n")
        (destination / f"{channel}-result.json").write_text(json.dumps(output, indent=2) + "\n")
