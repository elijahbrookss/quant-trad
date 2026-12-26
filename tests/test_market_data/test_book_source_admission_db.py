"""Admission of existing source evidence must fail closed without creating it."""
from datetime import timedelta

import pytest
from sqlalchemy import text

from portal.backend.db import InstrumentRecord
from portal.backend.service.storage.repos import market_structure
from tests.test_market_data.test_fact_storage_tiers_db import BASE, storage

pytestmark = pytest.mark.db


def test_require_instrument_mapping_resolves_only_exact_preexisting_version(storage, monkeypatch):
    monkeypatch.setattr(market_structure, "db", storage.database)
    repo = market_structure.market_structure_repository
    with storage.database.session() as session:
        session.add(InstrumentRecord(
            id="related", datasource="TEST", exchange="ISOLATED", symbol="ETH-TEST",
            instrument_type="spot", can_short=False, short_requires_borrow=False,
            has_funding=False, extra_metadata={},
        ))
    params = dict(
        primary_instrument_id="storage-fixture", related_instrument_id="related",
        role="benchmark", effective_from=BASE.replace(year=2020), mapping_reason="test", mapping_source="fixture",
    )
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=BASE)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.instrument_role_mapping_versions")) == 0
    mapping_id = repo.register_instrument_mapping(**params)
    with storage.database.session() as session:
        decision = session.scalar(text("SELECT known_at FROM market.instrument_role_mapping_versions"))
    assert repo.require_instrument_mapping(**params, known_at=decision) == mapping_id
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=decision - timedelta(microseconds=1))
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**{**params, "mapping_reason": "other"}, known_at=decision)
    with storage.database.session() as session:
        assert session.scalar(text("SELECT count(*) FROM market.instrument_role_mapping_versions")) == 1
    future = {**params, "effective_from": decision + timedelta(days=1)}
    repo.register_instrument_mapping(**future)
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**future, known_at=decision + timedelta(hours=12))
    assert repo.require_instrument_mapping(**params, known_at=decision) == mapping_id
    # Two simultaneous mappings for the same primary and role are ambiguous.
    with pytest.raises(ValueError, match="market_instrument_mapping_missing_or_changed"):
        repo.require_instrument_mapping(**params, known_at=future["effective_from"])
