"""Dedicated retained scope needs both the declaration and the original handoff."""
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from market_data.book_certification import book_contract
from market_data.order_book import L2_BOOK_FACT_VERSION
from market_data.stream_enrollment import BookDeliveryRelease, book_output_series
from portal.backend.service.storage.repos import market_structure as repo


def _root():
    review = BookDeliveryRelease(
        review_id="fixture", manifest_hash="a"*64, definition_id="book-a", definition_generation=2,
        control_generation=3, session_id="mss_"+"b"*32, lease_generation=7,
        series_id=11, bbo_series_id=12, depth_series_id=13, response_feature_series_id=14,
        delivery="retained")
    config = review.successor_config(dict(
        schema_version="market_structure_l2_stream_config.v1", manifest_hash=review.manifest_hash,
        output_series=book_output_series(11, 12, 13, 14), bbo_series_id=12, depth_series_id=13,
        response_feature_series_id=14, trade_series_id=15, flow_feature_series_ids={"1": 16},
        product_definition_version_id="btc.v1", provider_size_unit="base", base_currency="BTC", quote_currency="USD",
    ))
    row = SimpleNamespace(definition_id="book-a", definition_generation=3, control_generation=5, series_id=11,
        config=config, provider_product_id="BTC-USD", contract_version=L2_BOOK_FACT_VERSION, fenced=True,
        prior_session=review.session_id, prior_lease=review.lease_generation)
    row.contract = book_contract(row)
    return row


def _scope(monkeypatch, rows, *, installed=True, declared=False):
    def query(statement):
        assert installed
        return SimpleNamespace(all=lambda: rows)

    probes = iter([installed, declared])
    session = SimpleNamespace(scalar=lambda _: next(probes), execute=query)
    monkeypatch.setattr(repo, "db", SimpleNamespace(session=lambda: nullcontext(session)))
    return repo.market_structure_repository.retained_book_definitions()


def test_ordinary_and_uninstalled_databases_do_not_request_delivery(monkeypatch):
    assert _scope(monkeypatch, [], installed=False) == ()
    assert _scope(monkeypatch, []) == ()
    with pytest.raises(ValueError, match="retained_receipts_missing"):
        _scope(monkeypatch, [], installed=False, declared=True)


def test_startup_cannot_override_live_producer_refusal(monkeypatch):
    with pytest.raises(ValueError, match="book_retained_delivery_unavailable"):
        _scope(monkeypatch, [_root()])


@pytest.mark.parametrize("change", [
    "valid", "fence", "generation", "control", "predecessor", "lease", "source_only",
    "definition", "contract", "outputs", "input", "missing", "numeric_alias",
])
def test_reviewed_root_matches_exact_end_of_legacy_scope(monkeypatch, change):
    # Only this test admits the prospective producer. Keep every declaration,
    # input contract, legacy completion and successor check in force.
    monkeypatch.setattr(BookDeliveryRelease, "require_producer", lambda self: None)
    row = _root()
    if change == "valid":
        assert _scope(monkeypatch, [row]) == ("book-a",)
        return
    if change == "fence":
        row.fenced = False
    elif change == "generation":
        row.definition_generation += 1
    elif change == "control":
        row.control_generation = 2
    elif change == "predecessor":
        row.prior_session = "mss_"+"c"*32
    elif change == "lease":
        row.prior_lease += 1
    elif change == "source_only":
        row.contract["delivery"] = "source_only"
    elif change == "definition":
        row.definition_id = "book-z"
    elif change == "contract":
        row.contract_version = "unknown"
    elif change == "outputs":
        row.config["output_series"].pop()
    elif change == "input":
        row.config["flow_feature_series_ids"]["1"] = 17
    elif change == "missing":
        row.contract = None
    elif change == "numeric_alias":
        row.contract["series_id"] = float(row.series_id)
    with pytest.raises(ValueError):
        _scope(monkeypatch, [row])
