"""Cross-stream calculations must never reconfigure their source streams."""
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.stream_enrollment import load_stream_enrollment_manifest
from market_data.structure import ProductContract
from portal.backend.db import InstrumentRecord
from portal.backend.service.market import continuous_stream_collector as collector
from portal.backend.service.market import market_structure_service as service
from portal.backend.service.storage.repos import market_data, market_structure
from portal.backend.service.storage.repos.fact_storage import PostgresCanonicalFactStorageRepository
from tests.test_market_data.test_book_handoff_db import _cold, _review
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage
from tests.test_market_data.test_source_only_book_db import _capture, SNAPSHOT, UPDATE

pytestmark = pytest.mark.db


def test_pair_uses_registered_bbo_across_release_without_reconfiguring_sources(storage, tmp_path, monkeypatch):
    pair = service.MARKET_STRUCTURE_PAIRS["bip_btc"]
    spot_id = "pair-spot"
    repo = market_structure.market_structure_repository
    pair_service = service.MarketStructureService(repository=repo)
    monkeypatch.setattr(market_structure, "db", storage.database)
    monkeypatch.setattr(service, "market_data_repo", storage.repo)
    monkeypatch.setenv("MARKET_STRUCTURE_STORAGE_ROOT", str(tmp_path))
    store = FilesystemRawArchiveObjectStore(tmp_path/"objects")
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: store, read_cache_factory=lambda: None)
    for module in (market_structure, market_data):
        monkeypatch.setattr(module, "canonical_fact_storage_repository", reader)
    products = {pair.futures_instrument_id: pair.futures_product_id, spot_id: pair.spot_product_id}
    with storage.database.session() as session:
        for instrument_id, symbol in products.items():
            session.add(InstrumentRecord(
                id=instrument_id, datasource="TEST", exchange="ISOLATED", symbol=symbol,
                instrument_type="spot" if instrument_id == spot_id else "future", can_short=False,
                short_requires_borrow=False, has_funding=False, extra_metadata={}))
    monkeypatch.setattr(service, "get_instrument_record", lambda key: dict(
        id=key, symbol=products[key], metadata={"instrument_fields": {"tick_size": "0.01", "qty_step": "1"}}))
    monkeypatch.setattr(service, "resolve_or_create_instrument", lambda *a, **kw: pytest.fail("provider/config write"))
    for family in ("trade", "l2"):
        template = load_stream_enrollment_manifest(f"config/market_data/coinbase_perpetual_{family}_fleet.v1.json")
        future = template.enrollments[0]
        spot = replace(future, enrollment_id=f"coinbase.BTC-USD.{family}.fixture", instrument_id=spot_id,
                       product_type="spot", product_contract=ProductContract(
                           provider_product_id="BTC-USD", provider_size_unit="base", base_currency="BTC",
                           quote_currency="USD", product_definition_version_id="fixture.coinbase.BTC-USD.v1"))
        registered = pair_service.apply_stream_enrollment_manifest(manifest=replace(
            template, manifest_hash="", enrollments=(future, spot)))["definitions"]
        if family == "trade":
            repo.claim_stream(definition_id=registered[0]["id"], owner_id="trade-owner", lease_seconds=300, bounded=False)
            with pytest.raises(RuntimeError, match="pair_definition_owned"):
                pair_service.configure_pair(pair_id=pair.pair_id)
            with pytest.raises(RuntimeError, match="pair_book_missing"):
                pair_service.materialize_pair_features(pair_id=pair.pair_id, start=BASE,
                                                       end=BASE + timedelta(seconds=5), known_at=datetime.now(UTC))

    _cold(storage, store)
    for definition, source in zip(registered, (future, spot), strict=True):
        claim = repo.claim_stream(definition_id=definition["id"], owner_id="book-owner", lease_seconds=300, bounded=False)
        f = SimpleNamespace(source=source, claim=claim, projection=collector.CoinbaseLevel2BookProjectionAdapter(),
                            runtime=collector.ContinuousStreamRuntime(repository=repo), states={},
                            writer=collector._SessionEventWriter(repo, claim), store=store)
        _capture(f, tmp_path, [SNAPSHOT, UPDATE], terminal=True)
        if source is future:
            prior = f

    options = dict(pair_id=pair.pair_id, start=BASE, end=BASE + timedelta(seconds=5), known_at=datetime.now(UTC))
    def source_state():
        with storage.database.session() as session:
            return [session.execute(text(f"SELECT xmin::text, * FROM market.{table} ORDER BY 2")).all()
                    for table in ("stream_definitions", "stream_lease_state", "instrument_role_mapping_versions")]

    before = source_state()
    with pytest.raises(ValueError, match="instrument_mapping_missing"):
        pair_service.materialize_pair_features(**options)
    assert source_state() == before
    repo.register_instrument_mapping(**service._pair_mapping(pair, spot_id))
    with pytest.raises(ValueError, match="instrument_mapping_missing"):
        pair_service.materialize_pair_features(**options)
    options["known_at"] = datetime.now(UTC)
    for family, schema, timeframe in ((service.BASIS_FACT_TYPE, service.BASIS_FACT_VERSION, 1),
                                     (service.DERIVATIVE_STATE_FACT_TYPE, service.DERIVATIVE_STATE_FACT_VERSION, None)):
        with pytest.raises(ValueError, match="series_missing"):
            pair_service.materialize_pair_features(**options)
        storage.repo.register_series(instrument_id=pair.futures_instrument_id, fact_type=family,
                                     contract_version=schema, timeframe_seconds=timeframe)
    before = source_state()
    real_definitions = repo.list_stream_definitions()
    future_book = next(x for x in real_definitions if x["id"] == prior.claim.definition_id)
    for change, error in (
        ({"id": "other-owner"}, "definition_alias"),
        ({"instrument_id": spot_id}, "definition_mismatch"),
        ({"config": dict(future_book["config"], bbo_series_id=f.claim.config["bbo_series_id"])}, "bbo_mismatch"),
        ({"config": dict(future_book["config"], output_series=[])}, "outputs_mismatch"),
    ):
        changed = [dict(row, **change) if row is future_book else row for row in real_definitions]
        with monkeypatch.context() as patch:
            patch.setattr(repo, "list_stream_definitions", lambda: changed)
            with pytest.raises(RuntimeError, match=error):
                pair_service.materialize_pair_features(**options)
            with pytest.raises(RuntimeError, match="pair_definition"):
                pair_service.configure_pair(pair_id=pair.pair_id)
    assert source_state() == before
    first = pair_service.materialize_pair_features(**options)
    assert first["basis_count"] == first["inserted"] > 0
    assert source_state() == before
    successor = repo.handoff_closed_book(prior.claim, completion_id=prior.writer.terminal_book_completion,
                                        release=_review(prior.claim, registered[0]["control_generation"]),
                                        spool_root=tmp_path/"spool", lease_seconds=300)
    assert successor.segmented_book
    before = source_state()
    with pytest.raises(RuntimeError, match="pair_definition_owned"):
        pair_service.configure_pair(pair_id=pair.pair_id)
    again = pair_service.materialize_pair_features(**options)
    assert again["inserted"] == 0 and again["noop"] == first["inserted"]
    assert again["materialization_fingerprint"] == first["materialization_fingerprint"]
    assert again["source_commit_seq"] == first["source_commit_seq"]
    assert source_state() == before


def test_explicit_pair_setup_remains_available_for_stopped_ordinary_streams(storage, monkeypatch):
    pair = service.MARKET_STRUCTURE_PAIRS["bip_btc"]
    repo = market_structure.market_structure_repository
    instance = service.MarketStructureService(repository=repo)
    monkeypatch.setattr(market_structure, "db", storage.database)
    monkeypatch.setattr(service, "market_data_repo", storage.repo)
    future = {"id": pair.futures_instrument_id, "symbol": pair.futures_product_id}
    spot = {"id": "pair-spot", "symbol": pair.spot_product_id}
    with storage.database.session() as session:
        for item in (future, spot):
            session.add(InstrumentRecord(
                **item, datasource="TEST", exchange="ISOLATED",
                instrument_type="spot" if item is spot else "future", can_short=False,
                short_requires_borrow=False, has_funding=False, extra_metadata={}))
    monkeypatch.setattr(service, "get_instrument_record", lambda _: future)
    monkeypatch.setattr(service, "resolve_or_create_instrument", lambda *a, **kw: (spot, None))
    configured = instance.configure_pair(pair_id=pair.pair_id)
    assert len(configured["definitions"]) == 4
    ordinary = repo.list_stream_definitions()
    with monkeypatch.context() as patch:
        patch.setattr(repo, "list_stream_definitions", lambda: ordinary[:-1])
        with pytest.raises(RuntimeError, match="pair_incomplete"):
            instance.configure_pair(pair_id=pair.pair_id, auth_mode="public")
    assert repo.list_stream_definitions() == ordinary
    # Explicit setup still applies a requested auth change to stopped definitions.
    again = instance.configure_pair(pair_id=pair.pair_id, auth_mode="public")
    assert again["mapping_id"] == configured["mapping_id"]
    assert all(row["auth_mode"] == "public" for row in again["definitions"])
    claim = repo.claim_stream(definition_id=again["definitions"][-1]["id"], owner_id="live",
                              lease_seconds=300, bounded=True)
    before = repo.list_stream_definitions()
    with pytest.raises(RuntimeError, match="pair_definition_owned"):
        instance.configure_pair(pair_id=pair.pair_id)
    result = instance.materialize_pair_features(pair_id=pair.pair_id, start=BASE,
                                               end=BASE + timedelta(seconds=5), known_at=datetime.now(UTC))
    assert result["inserted"] == result["basis_count"] == 0
    assert repo.list_stream_definitions() == before
    repo.release(claim)
