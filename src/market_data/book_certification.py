"""Immutable replay outputs and the exact historical book delivery contract."""
import re
from dataclasses import dataclass
from datetime import datetime

from .market_state import MarketStateValuationContract, ResponsePoint
from .stream_enrollment import BookDeliveryRelease
from .order_book import (
    BOOK_RECONSTRUCTION_VERSION,
    BookStateView,
    BookValidityIntervalVersion,
    L2ProductContract,
)


@dataclass(frozen=True)
class CertifiedBookSpan:
    series_id: int
    session_id: str
    connection_epoch: int
    first_receive_ordinal: int
    last_receive_ordinal: int
    first_received_at: datetime
    last_received_at: datetime
    known_at: datetime
    states: tuple[BookStateView | ResponsePoint, ...]
    closures: tuple[BookValidityIntervalVersion, ...]
    max_commit_seq: int
    source_hash: str
    contract_hash: str
    valuation_hash: str
    prefix_hash: str
    verifier_version: str
    trade_series_id: int | None = None
    interruption: BookValidityIntervalVersion | None = None
    interrupted_at: datetime | None = None
    interruption_hash: str | None = None
    manifest_id: str | None = None


@dataclass(frozen=True)
class BookDeliveryRange:
    """Recorded decision input (exclusive predecessor, inclusive end), independent of delivery time."""
    previous_manifest_id: str | None
    previous_prefix_hash: str | None
    through_manifest_id: str
    through_prefix_hash: str
    as_of_commit_seq: int
    source_cutoff: datetime
    computed_at: datetime
    interruption_hash: str | None

    def __post_init__(self):
        hashes = (self.previous_prefix_hash, self.through_prefix_hash, self.interruption_hash)
        clocks = (self.source_cutoff, self.computed_at)
        if (not self.through_manifest_id or self.through_manifest_id == self.previous_manifest_id
                or (self.previous_manifest_id is None) != (self.previous_prefix_hash is None)
                or self.previous_manifest_id == "" or not self.through_prefix_hash
                or type(self.as_of_commit_seq) is not int or self.as_of_commit_seq < 0
                or any(not isinstance(t, datetime) or t.tzinfo is None for t in clocks)
                or self.source_cutoff > self.computed_at
                or any(not re.fullmatch("[0-9a-f]{64}", h) for h in hashes if h is not None)):
            raise ValueError("market_book_delivery_bounds_invalid")

    @classmethod
    def from_bounds(cls, bounds):
        return cls(**{**bounds, **{key: datetime.fromisoformat(bounds[key])
                                  for key in ("source_cutoff", "computed_at")}})


def book_contract(claim) -> dict:
    """Freeze only the inputs to this policy. Never store credentials or current lease state."""
    selected = (
        "product_definition_version_id", "provider_size_unit", "price_increment",
        "quantity_increment", "base_currency", "quote_currency", "contract_size",
        "trade_series_id", "book_delivery_release",
    )
    config = {key: claim.config[key] for key in selected if key in claim.config}
    delivery = "source_only"
    if "book_delivery_release" in config:
        review = BookDeliveryRelease(**config["book_delivery_release"])
        review.successor_config(claim.config, installed=True)
        config["book_delivery_release"] = dict(config["book_delivery_release"])
        delivery = review.delivery
        if delivery == "retained":
            # The one-second trade flow is the response input. Keep exactly
            # that dependency alongside the existing trade series and output IDs.
            flow = claim.config.get("flow_feature_series_ids")
            if not isinstance(flow, dict):
                raise ValueError("market_book_response_inputs_missing")
            config["flow_feature_series_ids"] = {"1": flow.get("1")}
    contract = {
        "parser": "coinbase.level2.v1",
        "reconstruction": BOOK_RECONSTRUCTION_VERSION,
        "delivery": delivery,
        "provider_product_id": claim.provider_product_id,
        "series_id": claim.series_id,
        "definition_id": claim.definition_id,
        "definition_generation": claim.definition_generation,
        "contract_version": claim.contract_version,
        "config": config,
    }
    unpack_book_contract(contract)
    return contract


def unpack_book_contract(contract: dict) -> tuple[L2ProductContract, MarketStateValuationContract]:
    if (contract["parser"] != "coinbase.level2.v1"
            or contract["reconstruction"] != BOOK_RECONSTRUCTION_VERSION
            or contract["delivery"] not in ("source_only", "retained")):
        raise ValueError("market_book_contract_unsupported")
    config = contract["config"]
    if "book_delivery_release" in config:
        review = BookDeliveryRelease(**config["book_delivery_release"])
        if (review.delivery != contract["delivery"] or review.series_id != contract["series_id"]
                or review.definition_id != contract["definition_id"]
                or review.definition_generation >= contract["definition_generation"]):
            raise ValueError("market_book_contract_delivery_mismatch")
    elif contract["delivery"] != "source_only":
        raise ValueError("market_book_contract_delivery_mismatch")
    if contract["delivery"] == "retained":
        flow = config.get("flow_feature_series_ids")
        if (not isinstance(flow, dict) or set(flow) != {"1"}
                or any(type(v) is not int or v <= 0 for v in (config.get("trade_series_id"), flow["1"]))):
            raise ValueError("market_book_response_inputs_missing")
    product = L2ProductContract(
        provider_product_id=contract["provider_product_id"],
        product_definition_version_id=config["product_definition_version_id"],
        provider_size_unit=config["provider_size_unit"],
        price_increment=config.get("price_increment"),
        quantity_increment=config.get("quantity_increment"),
    )
    return product, MarketStateValuationContract(
        product_definition_version_id=product.product_definition_version_id,
        provider_size_unit=product.provider_size_unit,
        base_currency=config["base_currency"], quote_currency=config["quote_currency"],
        contract_size=config.get("contract_size"),
    )
