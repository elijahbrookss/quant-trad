"""Bounded Coinbase market-trade acquisition and replay orchestration."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import socket
import time
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Optional

from core.storage_mounts import (
    configured_archive_root, configured_working_root,
    require_configured_archive_mount, require_configured_working_mount,
)
from data_providers.providers.factory import get_provider
from data_providers.streams.coinbase import (
    CoinbaseAdvancedTradeStream,
    CoinbaseMessageParser,
)
from data_providers.streams.contracts import (
    CanonicalMarketEvent,
    MarketSubscription,
    ProviderRawMessage,
)
from data_providers.streams.runtime import ContinuousStreamPolicy
from market_data.archive import (
    DurableRawSpoolSegment,
    FilesystemRawArchiveObjectStore,
    SpoolBackpressureError,
    SpoolBacklogTracker,
    publish_compacted_raw_archives,
    publish_spool_archive,
    raw_archive_content_fingerprint,
    read_raw_archive_parquet,
)
from market_data.book_certification import BookDeliveryRange, CertifiedBookSpan, unpack_book_contract
from market_data.book_archive import (
    publish_book_checkpoint,
    read_book_checkpoint_parquet,
)
from market_data.contracts import (
    FUNDING_RATE_FACT_TYPE,
    FUNDING_RATE_FACT_VERSION,
    OPEN_INTEREST_FACT_TYPE,
    OPEN_INTEREST_FACT_VERSION,
    SourceIdentity,
)
from market_data.market_state import (
    BASIS_FACT_TYPE,
    BASIS_FACT_VERSION,
    BBO_FACT_TYPE,
    BBO_FACT_VERSION,
    DEPTH_FACT_TYPE,
    DEPTH_FACT_VERSION,
    DERIVATIVE_STATE_FACT_TYPE,
    DERIVATIVE_STATE_FACT_VERSION,
    DERIVATIVE_OI_INTERVAL_SECONDS,
    RESPONSE_FACT_TYPE,
    RESPONSE_FACT_VERSION,
    TRADE_FLOW_FEATURE_FACT_TYPE,
    TRADE_FLOW_FEATURE_FACT_VERSION,
    BboFeatureFact,
    DepthFeatureFact,
    MarketStateValuationContract,
    derive_basis_features,
    ResponsePoint,
    RetainedBookSelection,
    derive_book_features,
    derive_derivative_state_features,
    derive_response_features,
    derive_trade_flow_feature,
)
from market_data.order_book import (
    L2_BOOK_FACT_TYPE,
    L2_BOOK_FACT_VERSION,
    BookLifecycle,
    BookQualityEvidence,
    BookSourcePosition,
    BookStateView,
    L2ProductContract,
    Level2BookReconstructor,
    checkpoint_canonical_rows,
    translate_coinbase_l2_event,
)
from market_data.structure import (
    ArchiveStatus,
    CoverageStatus,
    MARKET_TRADE_FACT_TYPE,
    MARKET_TRADE_FACT_VERSION,
    OrderingAssurance,
    ProductContract,
    RawStreamRecord,
    TRADE_FLOW_FACT_TYPE,
    TRADE_FLOW_FACT_VERSION,
    TradeCoverageIntervalVersion,
    UnsupportedMarketTradeSideError,
    aggregate_trade_bucket,
    bucket_start_for,
    translate_coinbase_market_trade,
)
from market_data.stream_enrollment import (
    BookDeliveryRelease,
    book_output_series,
    QualificationEvidence,
    StreamEnrollment,
    StreamEnrollmentManifest,
    load_stream_enrollment_manifest,
)
from engines.bot_runtime.core.book_execution import (
    EXECUTION_BOOK_TAPE_BUNDLE_SCHEMA_VERSION,
    ExecutionBookSourceReference,
    ExecutionBookTape,
    ExecutionBookTapeBundle,
    ExecutionBookValidityClosure,
)

from ..storage.repos.market_data import market_data_repo
from ..storage.repos.market_structure import (
    MarketTradeConflictError,
    PostgresMarketStructureRepository,
    StreamClaim,
    market_structure_repository,
    stream_quality_event_hash,
)
from .instrument_service import get_instrument_record, resolve_or_create_instrument
from .market_trade_quality import (
    QuarantinedTradeSide,
    build_trade_side_quarantine_quality,
)


logger = logging.getLogger(__name__)

AUTHENTICATED_STREAM_PROOF_EFFECTIVE_AT = datetime(2026, 8, 2, tzinfo=UTC)
ENROLLMENT_PRODUCT_CONTRACT_EFFECTIVE_AT = datetime(2026, 8, 6, tzinfo=UTC)
AUTHENTICATED_STREAM_PROOF_SHA256 = (
    "81fe668956a794aada0821ee83d202938c5b8ed3c0d1ffb3e83219e83cead032"
)
DEFAULT_SPOOL_BYTES = 8 * 1024**3
DEFAULT_SEGMENT_BYTES = 128 * 1024**2
DEFAULT_STORAGE_ROOT = configured_archive_root()
MAX_ANALYZER_SEQUENCE_HASHES = 8192
DEFAULT_TRADE_FLEET_MANIFEST = Path(
    "config/market_data/coinbase_perpetual_trade_fleet.v1.json"
)
STREAM_ENROLLMENT_PROJECTION_CONTRACTS: Mapping[
    tuple[str, str, tuple[str, ...]], str
] = {
    (
        "COINBASE",
        "COINBASE_DIRECT",
        ("market_trades", "heartbeats"),
    ): MARKET_TRADE_FACT_VERSION,
    (
        "COINBASE",
        "COINBASE_DIRECT",
        ("level2", "heartbeats"),
    ): L2_BOOK_FACT_VERSION,
}


@dataclass(frozen=True)
class MarketStructurePairContract:
    pair_id: str
    futures_instrument_id: str
    futures_product_id: str
    spot_product_id: str


MARKET_STRUCTURE_PAIRS: Mapping[str, MarketStructurePairContract] = {
    "bip_btc": MarketStructurePairContract(
        pair_id="bip_btc",
        futures_instrument_id="b2deb0a0-f292-408a-876d-3dadd8e3819b",
        futures_product_id="BIP-20DEC30-CDE",
        spot_product_id="BTC-USD",
    ),
    "etp_eth": MarketStructurePairContract(
        pair_id="etp_eth",
        futures_instrument_id="44226144-fb38-4566-92c4-580734d76d3c",
        futures_product_id="ETP-20DEC30-CDE",
        spot_product_id="ETH-USD",
    ),
    "slp_sol": MarketStructurePairContract(
        pair_id="slp_sol",
        futures_instrument_id="bead556e-22e2-4ac0-8ee0-0d8c5310e9a0",
        futures_product_id="SLP-20DEC30-CDE",
        spot_product_id="SOL-USD",
    ),
}


def _pair_contract(pair_id: str) -> MarketStructurePairContract:
    pair = MARKET_STRUCTURE_PAIRS.get(str(pair_id or "").strip().lower())
    if pair is None:
        raise ValueError(f"market_structure_pair_invalid: allowed={','.join(MARKET_STRUCTURE_PAIRS)}")
    return pair


def _pair_definition_ids(product_id: str) -> tuple[str, str]:
    slug = product_id.lower().replace("-", "_")
    return f"ms_coinbase_{slug}", f"ms_coinbase_l2_{slug}"


def _pair_mapping(pair: MarketStructurePairContract, spot_id: str) -> dict[str, Any]:
    return dict(
        primary_instrument_id=pair.futures_instrument_id,
        related_instrument_id=spot_id,
        role="spot_reference",
        effective_from=AUTHENTICATED_STREAM_PROOF_EFFECTIVE_AT,
        mapping_reason="operator-approved futures/spot market-structure relationship",
        mapping_source="market_structure_authenticated_stream_proof.v1",
    )


def _trade_fleet_manifest() -> StreamEnrollmentManifest:
    return load_stream_enrollment_manifest(DEFAULT_TRADE_FLEET_MANIFEST)


def _product_contracts() -> dict[str, ProductContract]:
    return {
        row.product_contract.provider_product_id: row.product_contract
        for row in _trade_fleet_manifest().enrollments
    }


@dataclass(frozen=True)
class CapturedEvent:
    event: CanonicalMarketEvent
    raw_record: RawStreamRecord


@dataclass(frozen=True)
class CaptureAnalysis:
    raw_record_count: int
    raw_bytes: int
    trade_event_count: int
    snapshot_trade_count: int
    update_trade_count: int
    first_sequence_num: Optional[int]
    last_sequence_num: Optional[int]
    subscription_acknowledged: bool
    heartbeat_healthy: bool
    snapshot_accepted: bool
    coverage_opening_ordinal: Optional[int]
    coverage_opening_effective_at: Optional[datetime]
    coverage_first_sequence_num: Optional[int]
    coverage_last_ordinal: Optional[int]
    coverage_last_effective_at: Optional[datetime]
    coverage_last_sequence_num: Optional[int]
    quality_events: tuple[Mapping[str, Any], ...]


def _stable_hash(payload: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(
            dict(payload),
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        ).encode("utf-8")
    ).hexdigest()


def _quote_bounds(decision):
    return {**asdict(decision), **{key: getattr(decision, key).astimezone(UTC).isoformat()
                                 for key in ("source_cutoff", "computed_at")}}


def retained_book_features(
    spans: Iterable[CertifiedBookSpan], *, contract: dict, session_id: str,
    decision: BookDeliveryRange, carry: BookDeliveryRange | None = None,
    _recorded_carry: bool = False,
) -> tuple[tuple[BboFeatureFact, ...], tuple[DepthFeatureFact, ...]]:
    """Project one bounded delivery decision from the certified reader.

    The caller supplies its exact source boundaries and clock. Consume the
    entire decision before selecting outputs. A storage chunk is never a new
    decision. The returned candidates do not attest to publication.
    """
    from .book_projection import VERIFIER_VERSION, prefix_hash

    product, valuation = unpack_book_contract(contract)
    if contract["delivery"] != "retained" or contract["contract_version"] != L2_BOOK_FACT_VERSION:
        raise ValueError("market_book_retained_contract_required")
    review = BookDeliveryRelease(**contract["config"]["book_delivery_release"])
    if not session_id or session_id == review.session_id:
        raise ValueError("market_book_successor_session_required")
    binding = _stable_hash(contract)
    cutoff = decision.computed_at
    valuation_hash = valuation.material_hash
    if carry is not None and (
        carry.previous_manifest_id != decision.previous_manifest_id
        or carry.previous_prefix_hash != decision.previous_prefix_hash
        or carry.as_of_commit_seq > decision.as_of_commit_seq
        or carry.source_cutoff > decision.source_cutoff or carry.computed_at > cutoff
        or (carry.through_manifest_id == decision.through_manifest_id and carry.computed_at == cutoff)
    ):
        raise ValueError("market_book_delivery_carry_invalid")

    def accepted_states() -> Iterator[BookStateView | ResponsePoint]:
        chain = decision.previous_prefix_hash
        previous = None
        pending = carry
        for span in spans:
            if chain == decision.through_prefix_hash or (chain is None and span.first_receive_ordinal != 1):
                raise ValueError("market_book_delivery_scope_mismatch")
            chain = prefix_hash(chain, span.source_hash)
            if (span.prefix_hash != chain or span.contract_hash != binding
                    or span.verifier_version != VERIFIER_VERSION or span.series_id != review.series_id
                    or span.valuation_hash != valuation_hash or span.session_id != session_id
                    or span.trade_series_id != contract["config"]["trade_series_id"]
                    or not 1 <= span.first_receive_ordinal <= span.last_receive_ordinal
                    or not span.first_received_at <= span.last_received_at <= span.known_at <= decision.source_cutoff
                    or not 0 <= span.max_commit_seq <= decision.as_of_commit_seq):
                raise ValueError("market_book_delivery_scope_mismatch")
            if pending and (span.known_at > pending.source_cutoff or span.max_commit_seq > pending.as_of_commit_seq):
                raise ValueError("market_book_delivery_carry_invalid")
            if (span.interrupted_at is None) != (span.interruption_hash is None) or (
                span.interrupted_at is not None and (
                    not span.known_at <= span.interrupted_at <= decision.source_cutoff
                    or chain != decision.through_prefix_hash
                )
            ):
                raise ValueError("market_book_delivery_interruption_changed")
            if previous is not None and (
                span.known_at < previous.known_at or span.max_commit_seq < previous.max_commit_seq
                or span.connection_epoch < previous.connection_epoch
                or span.first_receive_ordinal != (
                    previous.last_receive_ordinal + 1 if span.connection_epoch == previous.connection_epoch else 1
                )
            ):
                raise ValueError("market_book_delivery_discontinuity")
            last = None
            for state in span.states:
                pos = state.source_position
                position = (pos.receive_ordinal, pos.event_ordinal)
                if (state.series_id != review.series_id or pos.definition_id != review.definition_id
                        or pos.session_id != session_id or pos.connection_epoch != span.connection_epoch
                        or pos.provider_product_id != product.provider_product_id
                        or not span.first_receive_ordinal <= pos.receive_ordinal <= span.last_receive_ordinal
                        or (last is not None and position <= last)
                        or not state.validity_interval_id or state.known_at > span.known_at):
                    raise ValueError("market_book_delivery_state_mismatch")
                last = position
                # Replay the prior prefix in source order. Only its unfinished
                # seconds can still win. Later inputs may correct any second.
                if pending and state.effective_at < pending.computed_at.replace(microsecond=0):
                    continue
                yield state
            if pending and span.manifest_id == pending.through_manifest_id:
                # An interruption detected before the prior cutoff may have
                # committed later. The prior pin records actual visibility.
                visible = span.interrupted_at and span.interrupted_at <= pending.source_cutoff
                if _recorded_carry and pending.interruption_hash is None:
                    visible = False
                if (chain != pending.through_prefix_hash
                        or (span.interruption_hash if visible else None) != pending.interruption_hash):
                    raise ValueError("market_book_delivery_carry_invalid")
                pending = None
            previous = span
        if (previous is None or pending or chain != decision.through_prefix_hash
                or previous.manifest_id != decision.through_manifest_id):
            raise ValueError("market_book_delivery_incomplete")
        if previous.interruption_hash != decision.interruption_hash:
            raise ValueError("market_book_delivery_interruption_changed")

    return derive_book_features(
        accepted_states(), contract=valuation, bbo_series_id=review.bbo_series_id,
        depth_series_id=review.depth_series_id, computed_at=cutoff,
    )


def _build_execution_book_tape_from_replay(
    *,
    states: Sequence[Any],
    closing_validity: Sequence[Any],
    instrument_id: str,
    replay_fingerprint: str,
    trade_records: Sequence[Any] = (),
) -> ExecutionBookTape:
    """Project certified provider-neutral replay facts into an execution tape."""

    normalized_instrument_id = str(instrument_id or "").strip()
    if not normalized_instrument_id:
        raise ValueError("market_book_replay_invalid: execution instrument id is empty")
    if not states:
        raise RuntimeError(
            "market_book_replay_invalid: no causal book states are available for execution"
        )
    closures = tuple(
        ExecutionBookValidityClosure(
            validity_interval_id=row.interval_id,
            status=str(getattr(row.status, "value", row.status)),
            known_at=row.known_at,
            reason=str(row.reason or getattr(row.status, "value", row.status)),
            source_reference=ExecutionBookSourceReference(
                definition_id=row.closing_position.definition_id,
                session_id=row.closing_position.session_id,
                connection_epoch=row.closing_position.connection_epoch,
                source_product_id=row.closing_position.provider_product_id,
                source_sequence=row.closing_position.provider_sequence_num,
                receive_ordinal=row.closing_position.receive_ordinal,
                event_ordinal=row.closing_position.event_ordinal,
            ),
            evidence_hash=str(row.closing_quality_hash or row.version_id),
        )
        for row in closing_validity
    )
    limitations = {
        "aggregated_depth_only",
        "exact_queue_position_unavailable",
    }
    if trade_records:
        limitations.add("passive_queue_requires_explicit_bounded_policy")
    else:
        limitations.add("resting_order_execution_not_modeled")
    return ExecutionBookTape.from_book_states(
        states,
        instrument_id=normalized_instrument_id,
        replay_fingerprint=replay_fingerprint,
        source_capability="l2",
        replay_certified=True,
        limitations=tuple(sorted(limitations)),
        validity_closures=closures,
        trade_records=trade_records,
    )


def _observed_channel(raw_frame: bytes) -> str:
    try:
        payload = json.loads(raw_frame)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return "decode_error"
    if not isinstance(payload, Mapping):
        return "decode_error"
    return str(payload.get("channel") or payload.get("type") or "unknown").strip().lower()


def _instrument_decimal(record: Mapping[str, Any], key: str) -> Optional[Decimal]:
    metadata = record.get("metadata") if isinstance(record.get("metadata"), Mapping) else {}
    fields = metadata.get("instrument_fields") if isinstance(metadata.get("instrument_fields"), Mapping) else {}
    raw = fields.get(key)
    if raw in (None, ""):
        return None
    return Decimal(str(raw))


def _utc_time(value: datetime, *, field_name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"market_feature_materialization_invalid: {field_name} must be datetime")
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


class MarketStructureService:
    """Coordinates canonical market-structure collection and replay."""

    def __init__(
        self,
        *,
        repository: PostgresMarketStructureRepository = market_structure_repository,
        stream_factory: Callable[..., CoinbaseAdvancedTradeStream] = CoinbaseAdvancedTradeStream,
    ) -> None:
        self.repository = repository
        self.stream_factory = stream_factory

    def apply_stream_enrollment_manifest(
        self,
        *,
        manifest_path: Path | str | None = None,
        manifest: StreamEnrollmentManifest | None = None,
    ) -> dict[str, Any]:
        """Register a validated fleet through the built-in projection packs."""

        if manifest is not None and manifest_path is not None:
            raise ValueError(
                "stream_enrollment_invalid: provide manifest or manifest_path, not both"
            )
        manifest = manifest or load_stream_enrollment_manifest(
            manifest_path or DEFAULT_TRADE_FLEET_MANIFEST
        )
        source_ids: dict[tuple[str, str, str], int] = {}
        definitions: list[dict[str, Any]] = []
        now = datetime.now(UTC)
        for enrollment in manifest.enrollments:
            runtime_policy = ContinuousStreamPolicy.from_mapping(
                {"max_inflight_segments": enrollment.max_inflight_segments}
                if enrollment.max_inflight_segments is not None else None
            ).to_dict()
            instrument = get_instrument_record(enrollment.instrument_id)
            if str(instrument.get("symbol") or "") != (
                enrollment.product_contract.provider_product_id
            ):
                raise RuntimeError(
                    "stream_enrollment_catalog_conflict: "
                    f"enrollment_id={enrollment.enrollment_id}"
                )
            source_key = (
                enrollment.provider,
                enrollment.venue,
                enrollment.adapter_version,
            )
            source_id = source_ids.get(source_key)
            if source_id is None:
                source_id = market_data_repo.register_source(
                    SourceIdentity(
                        provider=enrollment.provider,
                        venue=enrollment.venue,
                        source_kind="stream",
                        adapter_version=enrollment.adapter_version,
                    ),
                    lineage={
                        "schema_version": "market.stream_source_lineage.v1",
                        "channels": list(enrollment.channels),
                        "manifest_hash": manifest.manifest_hash,
                        "authenticated_stream_proof_sha256": (
                            AUTHENTICATED_STREAM_PROOF_SHA256
                        ),
                    },
                )
                source_ids[source_key] = source_id
            channels = tuple(enrollment.channels)
            projection_key = (
                enrollment.provider.upper(),
                enrollment.venue.upper(),
                channels,
            )
            expected_contract = STREAM_ENROLLMENT_PROJECTION_CONTRACTS.get(
                projection_key
            )
            if expected_contract is None:
                raise ValueError(
                    "stream_enrollment_adapter_unsupported: "
                    f"enrollment_id={enrollment.enrollment_id} "
                    f"provider={enrollment.provider} venue={enrollment.venue} "
                    f"channels={channels}"
                )
            if channels == ("market_trades", "heartbeats"):
                primary_channel = "market_trades"
                series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=MARKET_TRADE_FACT_TYPE,
                    timeframe_seconds=None,
                    contract_version=enrollment.contract_version,
                )
                aggregate_series_ids = {
                    interval: market_data_repo.register_series(
                        instrument_id=enrollment.instrument_id,
                        fact_type=TRADE_FLOW_FACT_TYPE,
                        timeframe_seconds=interval,
                        contract_version=TRADE_FLOW_FACT_VERSION,
                    )
                    for interval in (1, 60)
                }
                flow_feature_series_ids = {
                    interval: market_data_repo.register_series(
                        instrument_id=enrollment.instrument_id,
                        fact_type=TRADE_FLOW_FEATURE_FACT_TYPE,
                        timeframe_seconds=interval,
                        contract_version=TRADE_FLOW_FEATURE_FACT_VERSION,
                    )
                    for interval in (1, 60)
                }
            elif channels == ("level2", "heartbeats"):
                primary_channel = "level2"
                series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=L2_BOOK_FACT_TYPE,
                    timeframe_seconds=None,
                    contract_version=enrollment.contract_version,
                )
                trade_series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=MARKET_TRADE_FACT_TYPE,
                    timeframe_seconds=None,
                    contract_version=MARKET_TRADE_FACT_VERSION,
                )
                flow_feature_series_ids = {
                    interval: market_data_repo.register_series(
                        instrument_id=enrollment.instrument_id,
                        fact_type=TRADE_FLOW_FEATURE_FACT_TYPE,
                        timeframe_seconds=interval,
                        contract_version=TRADE_FLOW_FEATURE_FACT_VERSION,
                    )
                    for interval in (1, 60)
                }
                bbo_series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=BBO_FACT_TYPE,
                    timeframe_seconds=1,
                    contract_version=BBO_FACT_VERSION,
                )
                depth_series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=DEPTH_FACT_TYPE,
                    timeframe_seconds=1,
                    contract_version=DEPTH_FACT_VERSION,
                )
                response_series_id = market_data_repo.register_series(
                    instrument_id=enrollment.instrument_id,
                    fact_type=RESPONSE_FACT_TYPE,
                    timeframe_seconds=1,
                    contract_version=RESPONSE_FACT_VERSION,
                )
                aggregate_series_ids = {}
            else:  # guarded by the projection pack registry above
                raise AssertionError("stream enrollment projection pack is incomplete")
            if enrollment.contract_version != expected_contract:
                raise ValueError(
                    "stream_enrollment_contract_mismatch: "
                    f"enrollment_id={enrollment.enrollment_id} "
                    f"expected={expected_contract} "
                    f"actual={enrollment.contract_version}"
                )
            contract = enrollment.product_contract
            self.repository.register_product_definition(
                definition_version_id=contract.product_definition_version_id,
                source_id=source_id,
                instrument_id=enrollment.instrument_id,
                provider_product_id=contract.provider_product_id,
                product_type=enrollment.product_type,
                venue=enrollment.venue,
                status="online_proven",
                base_currency=contract.base_currency,
                quote_currency=contract.quote_currency,
                provider_size_unit=contract.provider_size_unit.value,
                contract_size=contract.contract_size,
                price_increment=_instrument_decimal(instrument, "tick_size"),
                base_increment=_instrument_decimal(instrument, "qty_step"),
                effective_at=ENROLLMENT_PRODUCT_CONTRACT_EFFECTIVE_AT,
                received_at=now,
                provenance={
                    "schema_version": "market.product_contract_provenance.v1",
                    "manifest_hash": manifest.manifest_hash,
                    "authenticated_stream_proof_sha256": (
                        AUTHENTICATED_STREAM_PROOF_SHA256
                    ),
                },
            )
            provider_slug = "".join(
                character
                if character.isalnum()
                else "_"
                for character in enrollment.provider.lower()
            ).strip("_")
            definition_id = f"ms_{provider_slug}_" + (
                ("l2_" if primary_channel == "level2" else "")
                + contract.provider_product_id.lower().replace("-", "_")
            )
            if primary_channel == "market_trades":
                output_series = [
                    {
                        "fact_type": MARKET_TRADE_FACT_TYPE,
                        "schema_version": enrollment.contract_version,
                        "series_id": series_id,
                    },
                    *[
                        {
                            "fact_type": TRADE_FLOW_FACT_TYPE,
                            "schema_version": TRADE_FLOW_FACT_VERSION,
                            "series_id": aggregate_series_ids[interval],
                            "timeframe_seconds": interval,
                        }
                        for interval in (1, 60)
                    ],
                    *[
                        {
                            "fact_type": TRADE_FLOW_FEATURE_FACT_TYPE,
                            "schema_version": TRADE_FLOW_FEATURE_FACT_VERSION,
                            "series_id": flow_feature_series_ids[interval],
                            "timeframe_seconds": interval,
                        }
                        for interval in (1, 60)
                    ],
                ]
                runtime_config = {
                    "schema_version": "market.stream_runtime_config.v1",
                    "enrollment_id": enrollment.enrollment_id,
                    "fleet_id": enrollment.fleet_id,
                    "manifest_hash": manifest.manifest_hash,
                    "safety_policy": manifest.safety_policy.to_dict(),
                    "product_definition_version_id": (
                        contract.product_definition_version_id
                    ),
                    "output_series": output_series,
                    "aggregate_series_ids": {
                        str(key): value
                        for key, value in aggregate_series_ids.items()
                    },
                    "flow_feature_series_ids": {
                        str(key): value
                        for key, value in flow_feature_series_ids.items()
                    },
                    "runtime_policy": runtime_policy,
                }
            else:
                tick_size = _instrument_decimal(instrument, "tick_size")
                quantity_step = _instrument_decimal(instrument, "qty_step")
                output_series = book_output_series(
                    series_id, bbo_series_id, depth_series_id, response_series_id,
                )
                runtime_config = {
                    "schema_version": "market_structure_l2_stream_config.v1",
                    "enrollment_id": enrollment.enrollment_id,
                    "fleet_id": enrollment.fleet_id,
                    "manifest_hash": manifest.manifest_hash,
                    "safety_policy": manifest.safety_policy.to_dict(),
                    "product_definition_version_id": (
                        contract.product_definition_version_id
                    ),
                    "output_series": output_series,
                    "provider_size_unit": contract.provider_size_unit.value,
                    "price_increment": (
                        str(tick_size) if tick_size is not None else None
                    ),
                    "quantity_increment": (
                        "1"
                        if contract.provider_size_unit.value == "contracts"
                        else (
                            str(quantity_step)
                            if quantity_step is not None
                            else None
                        )
                    ),
                    "bbo_series_id": bbo_series_id,
                    "depth_series_id": depth_series_id,
                    "response_feature_series_id": response_series_id,
                    "trade_series_id": trade_series_id,
                    "flow_feature_series_ids": {
                        str(key): value
                        for key, value in flow_feature_series_ids.items()
                    },
                    "base_currency": contract.base_currency,
                    "quote_currency": contract.quote_currency,
                    "contract_size": (
                        str(contract.contract_size)
                        if contract.contract_size is not None
                        else None
                    ),
                    "checkpoint_max_seconds": 300,
                    "checkpoint_max_mutations": 100000,
                    "runtime_policy": runtime_policy,
                }
            definitions.append(
                self.repository.upsert_stream_definition(
                    definition_id=definition_id,
                    source_id=source_id,
                    series_id=series_id,
                    provider=enrollment.provider,
                    venue=enrollment.venue,
                    provider_product_id=contract.provider_product_id,
                    channels=enrollment.channels,
                    auth_mode=enrollment.auth_mode,
                    contract_version=enrollment.contract_version,
                    max_spool_bytes=enrollment.max_spool_bytes,
                    max_segment_bytes=enrollment.max_segment_bytes,
                    enabled=enrollment.continuous,
                    config=runtime_config,
                )
            )
        return {
            "schema_version": "market.stream_enrollment_result.v1",
            "fleet_id": manifest.fleet_id,
            "manifest_hash": manifest.manifest_hash,
            "safety_policy_hash": manifest.safety_policy.policy_hash,
            "definitions": definitions,
        }

    def _pair_definitions(self, pair: MarketStructurePairContract):
        """Read both sides together. Never substitute another product or venue."""
        expected = {}
        products = (pair.futures_product_id, pair.spot_product_id)
        for product in products:
            trades, book = _pair_definition_ids(product)
            expected[trades] = product, ("market_trades", "heartbeats"), MARKET_TRADE_FACT_VERSION
            expected[book] = product, ("level2", "heartbeats"), L2_BOOK_FACT_VERSION
        instruments = {pair.futures_product_id: pair.futures_instrument_id}
        found = {}
        for row in self.repository.list_stream_definitions():
            key = row["id"]
            coinbase = row["provider"] == "COINBASE" and row["venue"] == "COINBASE_DIRECT"
            if key not in expected:
                # Definition upsert resolves by identity, even under an alias.
                if (coinbase and row["provider_product_id"] in products
                        and tuple(row["channels"]) in (("market_trades", "heartbeats"), ("level2", "heartbeats"))):
                    raise RuntimeError(f"market_structure_pair_definition_alias: definition_id={key}")
                continue
            product, channels, contract = expected[key]
            instrument = instruments.setdefault(product, row["instrument_id"])
            if (key in found or not coinbase or row["source_kind"] != "stream"
                    or row["provider_product_id"] != product or row["instrument_symbol"] != product
                    or tuple(row["channels"]) != channels or row["contract_version"] != contract
                    or row["instrument_id"] != instrument):
                raise RuntimeError(f"market_structure_pair_definition_mismatch: definition_id={key}")
            found[key] = row
        return found

    def _pair_feature_inputs(self, pair: MarketStructurePairContract, known_at: datetime):
        """Use only registered identities. Current delivery is separate from historical BBO."""
        definitions = self._pair_definitions(pair)
        bbo_ids = []
        for product in (pair.futures_product_id, pair.spot_product_id):
            _, key = _pair_definition_ids(product)
            if key not in definitions:
                raise RuntimeError(f"market_structure_pair_book_missing: definition_id={key}")
            row = definitions[key]
            cfg = row["config"]
            bbo = market_data_repo.resolve_series_id(
                instrument_id=row["instrument_id"], fact_type=BBO_FACT_TYPE,
                contract_version=BBO_FACT_VERSION, timeframe_seconds=1)
            if (row["series_fact_type"] != L2_BOOK_FACT_TYPE or row["timeframe_seconds"] is not None
                    or cfg.get("schema_version") != "market_structure_l2_stream_config.v1"
                    or type(cfg.get("bbo_series_id")) is not int or cfg["bbo_series_id"] != bbo):
                raise RuntimeError(f"market_structure_pair_bbo_mismatch: definition_id={key}")
            if "book_delivery_release" in cfg:
                release = BookDeliveryRelease(**cfg["book_delivery_release"])
                release.successor_config(cfg, installed=True)
                if (release.definition_id, release.series_id) != (key, row["series_id"]):
                    raise RuntimeError(f"market_structure_pair_release_mismatch: definition_id={key}")
            elif {"enrollment_id", "manifest_hash", "output_series"} & cfg.keys():
                expected = book_output_series(row["series_id"], bbo, cfg.get("depth_series_id"),
                                              cfg.get("response_feature_series_id"))
                if not cfg.get("enrollment_id") or not cfg.get("manifest_hash") or cfg.get("output_series") != expected:
                    raise RuntimeError(f"market_structure_pair_outputs_mismatch: definition_id={key}")
            elif cfg.get("pair_id") != pair.pair_id:
                raise RuntimeError(f"market_structure_pair_owner_mismatch: definition_id={key}")
            bbo_ids.append(bbo)
        spot_id = definitions[_pair_definition_ids(pair.spot_product_id)[1]]["instrument_id"]
        mapping_id = self.repository.require_instrument_mapping(**_pair_mapping(pair, spot_id), known_at=known_at)
        basis = market_data_repo.resolve_series_id(
            instrument_id=pair.futures_instrument_id, fact_type=BASIS_FACT_TYPE,
            contract_version=BASIS_FACT_VERSION, timeframe_seconds=1)
        derivative = market_data_repo.resolve_series_id(
            instrument_id=pair.futures_instrument_id, fact_type=DERIVATIVE_STATE_FACT_TYPE,
            contract_version=DERIVATIVE_STATE_FACT_VERSION, timeframe_seconds=None)
        return bbo_ids[0], bbo_ids[1], mapping_id, basis, derivative

    def configure_pair(
        self,
        *,
        pair_id: str,
        auth_mode: str = "authenticated",
        max_spool_bytes: int = DEFAULT_SPOOL_BYTES,
        max_segment_bytes: int = DEFAULT_SEGMENT_BYTES,
    ) -> dict[str, Any]:
        pair = _pair_contract(pair_id)
        normalized_pair = pair.pair_id
        # Pair setup writes trade and book definitions separately. Reject the
        # entire request before the first write if any sibling has another owner.
        installed = self._pair_definitions(pair)
        for row in installed.values():
            cfg = row["config"]
            if (row["enabled"] or row["lease_current"] or row["desired_state"] != "stopped"
                    or cfg.get("pair_id") != pair.pair_id
                    or {"manifest_hash", "enrollment_id", "book_delivery_release", "output_series"} & cfg.keys()):
                raise RuntimeError(f"market_structure_pair_definition_owned: definition_id={row['id']}")
        if installed and len(installed) != 4:
            raise RuntimeError("market_structure_pair_incomplete: reconcile partial configuration")
        futures = get_instrument_record(pair.futures_instrument_id)
        if (str(futures.get("id")) != pair.futures_instrument_id
                or str(futures.get("symbol")) != pair.futures_product_id):
            raise RuntimeError(
                "market_structure_catalog_conflict: futures instrument/product mismatch"
            )
        spot, error = resolve_or_create_instrument(
            "COINBASE",
            "COINBASE_DIRECT",
            pair.spot_product_id,
            provider_id="COINBASE",
            venue_id="COINBASE_DIRECT",
        )
        if error or not spot:
            raise RuntimeError(
                f"market_structure_spot_registration_failed: product_id={pair.spot_product_id} error={error}"
            )
        if (spot.get("symbol") != pair.spot_product_id or not spot.get("id")
                or any(row["instrument_id"] != spot["id"] for row in installed.values()
                       if row["provider_product_id"] == pair.spot_product_id)):
            raise RuntimeError("market_structure_catalog_conflict: spot instrument/product mismatch")
        trade_source = SourceIdentity(
            provider="COINBASE",
            venue="COINBASE_DIRECT",
            source_kind="stream",
            adapter_version="coinbase_advanced_trade.market_trades.v1",
        )
        source_id = market_data_repo.register_source(
            trade_source,
            lineage={
                "schema_version": "market_structure_source_lineage.v1",
                "provider_surface": "Coinbase Advanced Trade WebSocket",
                "channels": ["market_trades", "heartbeats"],
                "authenticated_stream_proof_sha256": AUTHENTICATED_STREAM_PROOF_SHA256,
            },
        )
        l2_source_id = market_data_repo.register_source(
            SourceIdentity(
                provider="COINBASE",
                venue="COINBASE_DIRECT",
                source_kind="stream",
                adapter_version="coinbase_advanced_trade.level2.v1",
            ),
            lineage={
                "schema_version": "market_structure_source_lineage.v1",
                "provider_surface": "Coinbase Advanced Trade WebSocket",
                "channels": ["level2", "heartbeats"],
                "authenticated_stream_proof_sha256": AUTHENTICATED_STREAM_PROOF_SHA256,
                "ordering_scope": "one product per connection epoch",
            },
        )
        instruments = (
            (futures, pair.futures_product_id, "future"),
            (spot, pair.spot_product_id, "spot"),
        )
        definitions: list[dict[str, Any]] = []
        series_catalog: list[dict[str, Any]] = []
        for instrument, product_id, product_type in instruments:
            instrument_id = str(instrument["id"])
            trade_series_id = market_data_repo.register_series(
                instrument_id=instrument_id,
                fact_type=MARKET_TRADE_FACT_TYPE,
                timeframe_seconds=None,
                contract_version=MARKET_TRADE_FACT_VERSION,
            )
            aggregate_series_ids = {
                interval: market_data_repo.register_series(
                    instrument_id=instrument_id,
                    fact_type=TRADE_FLOW_FACT_TYPE,
                    timeframe_seconds=interval,
                    contract_version=TRADE_FLOW_FACT_VERSION,
                )
                for interval in (1, 60)
            }
            l2_series_id = market_data_repo.register_series(
                instrument_id=instrument_id,
                fact_type=L2_BOOK_FACT_TYPE,
                timeframe_seconds=None,
                contract_version=L2_BOOK_FACT_VERSION,
            )
            bbo_series_id = market_data_repo.register_series(
                instrument_id=instrument_id,
                fact_type=BBO_FACT_TYPE,
                timeframe_seconds=1,
                contract_version=BBO_FACT_VERSION,
            )
            depth_series_id = market_data_repo.register_series(
                instrument_id=instrument_id,
                fact_type=DEPTH_FACT_TYPE,
                timeframe_seconds=1,
                contract_version=DEPTH_FACT_VERSION,
            )
            flow_feature_series_ids = {
                interval: market_data_repo.register_series(
                    instrument_id=instrument_id,
                    fact_type=TRADE_FLOW_FEATURE_FACT_TYPE,
                    timeframe_seconds=interval,
                    contract_version=TRADE_FLOW_FEATURE_FACT_VERSION,
                )
                for interval in (1, 60)
            }
            response_series_id = market_data_repo.register_series(
                instrument_id=instrument_id,
                fact_type=RESPONSE_FACT_TYPE,
                timeframe_seconds=1,
                contract_version=RESPONSE_FACT_VERSION,
            )
            basis_series_id = (
                market_data_repo.register_series(
                    instrument_id=instrument_id,
                    fact_type=BASIS_FACT_TYPE,
                    timeframe_seconds=1,
                    contract_version=BASIS_FACT_VERSION,
                )
                if product_type == "future"
                else None
            )
            derivative_state_series_id = (
                market_data_repo.register_series(
                    instrument_id=instrument_id,
                    fact_type=DERIVATIVE_STATE_FACT_TYPE,
                    timeframe_seconds=None,
                    contract_version=DERIVATIVE_STATE_FACT_VERSION,
                )
                if product_type == "future"
                else None
            )
            contract = _product_contracts().get(product_id)
            if contract is None and product_type == "spot":
                base_currency, quote_currency = product_id.split("-", maxsplit=1)
                contract = ProductContract(
                    provider_product_id=product_id,
                    provider_size_unit="base",
                    base_currency=base_currency,
                    quote_currency=quote_currency,
                    product_definition_version_id=(
                        f"coinbase.{product_id}.product_contract.v1"
                    ),
                )
            if contract is None:
                raise RuntimeError(
                    "market_product_contract_missing: "
                    f"provider_product_id={product_id}"
                )
            self.repository.register_product_definition(
                definition_version_id=contract.product_definition_version_id,
                source_id=source_id,
                instrument_id=instrument_id,
                provider_product_id=product_id,
                product_type=product_type,
                venue="COINBASE_DIRECT",
                status="online_proven",
                base_currency=contract.base_currency,
                quote_currency=contract.quote_currency,
                provider_size_unit=contract.provider_size_unit.value,
                contract_size=contract.contract_size,
                price_increment=_instrument_decimal(instrument, "tick_size"),
                base_increment=_instrument_decimal(instrument, "qty_step"),
                effective_at=AUTHENTICATED_STREAM_PROOF_EFFECTIVE_AT,
                received_at=datetime.now(UTC),
                provenance={
                    "authenticated_stream_proof_sha256": AUTHENTICATED_STREAM_PROOF_SHA256,
                    "proof_contract": "market_structure_authenticated_stream_proof.v1",
                    "quantity_semantics": "provider_proven",
                },
            )
            definition_id, l2_definition_id = _pair_definition_ids(product_id)
            definition = self.repository.upsert_stream_definition(
                definition_id=definition_id,
                source_id=source_id,
                series_id=trade_series_id,
                provider="COINBASE",
                venue="COINBASE_DIRECT",
                provider_product_id=product_id,
                channels=("market_trades", "heartbeats"),
                auth_mode=auth_mode,
                contract_version=MARKET_TRADE_FACT_VERSION,
                max_spool_bytes=max_spool_bytes,
                max_segment_bytes=max_segment_bytes,
                enabled=None,
                config={
                    "schema_version": "market_structure_stream_config.v1",
                    "pair_id": normalized_pair,
                    "aggregate_series_ids": {
                        str(key): value for key, value in aggregate_series_ids.items()
                    },
                    "flow_feature_series_ids": {
                        str(key): value for key, value in flow_feature_series_ids.items()
                    },
                    "response_feature_series_id": response_series_id,
                    "product_definition_version_id": contract.product_definition_version_id,
                    "fleet_id": "coinbase_perpetual_trades",
                },
            )
            definitions.append(definition)
            l2_definition = self.repository.upsert_stream_definition(
                definition_id=l2_definition_id,
                source_id=l2_source_id,
                series_id=l2_series_id,
                provider="COINBASE",
                venue="COINBASE_DIRECT",
                provider_product_id=product_id,
                channels=("level2", "heartbeats"),
                auth_mode=auth_mode,
                contract_version=L2_BOOK_FACT_VERSION,
                max_spool_bytes=max_spool_bytes,
                max_segment_bytes=max_segment_bytes,
                enabled=None,
                config={
                    "schema_version": "market_structure_l2_stream_config.v1",
                    "pair_id": normalized_pair,
                    "product_definition_version_id": contract.product_definition_version_id,
                    "provider_size_unit": contract.provider_size_unit.value,
                    "price_increment": (
                        str(_instrument_decimal(instrument, "tick_size"))
                        if _instrument_decimal(instrument, "tick_size") is not None
                        else None
                    ),
                    "bbo_series_id": bbo_series_id,
                    "depth_series_id": depth_series_id,
                    "response_feature_series_id": response_series_id,
                    "trade_series_id": trade_series_id,
                    "flow_feature_series_ids": {
                        str(key): value for key, value in flow_feature_series_ids.items()
                    },
                    "base_currency": contract.base_currency,
                    "quote_currency": contract.quote_currency,
                    "contract_size": (
                        str(contract.contract_size)
                        if contract.contract_size is not None
                        else None
                    ),
                    "quantity_increment": (
                        "1"
                        if contract.provider_size_unit.value == "contracts"
                        else (
                            str(_instrument_decimal(instrument, "qty_step"))
                            if _instrument_decimal(instrument, "qty_step") is not None
                            else None
                        )
                    ),
                    "checkpoint_max_seconds": 300,
                    "checkpoint_max_mutations": 100000,
                    "fleet_id": "coinbase_perpetual_trades",
                },
            )
            definitions.append(l2_definition)
            series_catalog.append(
                {
                    "instrument_id": instrument_id,
                    "product_id": product_id,
                    "trade_series_id": trade_series_id,
                    "aggregate_series_ids": aggregate_series_ids,
                    "l2_series_id": l2_series_id,
                    "bbo_series_id": bbo_series_id,
                    "depth_series_id": depth_series_id,
                    "flow_feature_series_ids": flow_feature_series_ids,
                    "response_feature_series_id": response_series_id,
                    "basis_series_id": basis_series_id,
                    "derivative_state_series_id": derivative_state_series_id,
                    "valuation_contract_hash": MarketStateValuationContract(
                        product_definition_version_id=contract.product_definition_version_id,
                        provider_size_unit=contract.provider_size_unit,
                        base_currency=contract.base_currency,
                        quote_currency=contract.quote_currency,
                        contract_size=contract.contract_size,
                    ).material_hash,
                }
            )
        mapping_id = self.repository.register_instrument_mapping(**_pair_mapping(pair, str(spot["id"])))
        return {
            "schema_version": "market_structure_pair_configuration.v1",
            "pair_id": normalized_pair,
            "mapping_id": mapping_id,
            "definitions": definitions,
            "series": series_catalog,
            "continuous_collection": "requires_system_qualification",
        }

    def materialize_pair_features(
        self,
        *,
        pair_id: str,
        start: datetime,
        end: datetime,
        known_at: datetime,
    ) -> dict[str, Any]:
        """Materialize declared cross-stream facts at one causal commit watermark."""

        start_at = _utc_time(start, field_name="start")
        end_at = _utc_time(end, field_name="end")
        decision_time = _utc_time(known_at, field_name="known_at")
        if end_at <= start_at:
            raise ValueError(
                "market_feature_materialization_invalid: end must follow start"
            )
        pair = _pair_contract(pair_id)
        futures_bbo_id, spot_bbo_id, mapping_id, basis_id, derivative_id = self._pair_feature_inputs(pair, decision_time)

        source_series = market_data_repo.list_series_metadata(
            instrument_id=pair.futures_instrument_id
        )
        oi_series = [
            row
            for row in source_series
            if row["fact_type"] == OPEN_INTEREST_FACT_TYPE
            and row["contract_version"] == OPEN_INTEREST_FACT_VERSION
        ]
        funding_series = [
            row
            for row in source_series
            if row["fact_type"] == FUNDING_RATE_FACT_TYPE
            and row["contract_version"] == FUNDING_RATE_FACT_VERSION
        ]
        if len(oi_series) > 1 or len(funding_series) > 1:
            raise RuntimeError(
                "market_feature_materialization_ambiguous: multiple canonical OI/funding series"
            )
        lookback_start = start_at - timedelta(seconds=60)
        source_commit_seq = self.repository.cross_stream_input_commit_seq(
            futures_bbo_series_id=futures_bbo_id,
            spot_bbo_series_id=spot_bbo_id,
            oi_series_id=int(oi_series[0]["id"]) if oi_series else None,
            funding_series_id=(
                int(funding_series[0]["id"]) if funding_series else None
            ),
            start=lookback_start,
            end=end_at,
            known_at=decision_time,
        )

        futures_bbo = self.repository.read_bbo_features(
            series_id=futures_bbo_id,
            start=start_at,
            end=end_at,
            known_at=decision_time,
            as_of_commit_seq=source_commit_seq,
        )
        spot_bbo = self.repository.read_bbo_features(
            series_id=spot_bbo_id,
            start=start_at - timedelta(seconds=2),
            end=end_at,
            known_at=decision_time,
            as_of_commit_seq=source_commit_seq,
        )
        basis_facts = derive_basis_features(
            futures_bbo,
            spot_bbo,
            mapping_id=mapping_id,
            computed_at=decision_time,
            series_id=basis_id,
        )

        if any(row.effective_at < AUTHENTICATED_STREAM_PROOF_EFFECTIVE_AT for row in basis_facts):
            raise ValueError("market_structure_pair_mapping_not_effective")

        oi_records = (
            market_data_repo.read_open_interest(
                series_id=int(oi_series[0]["id"]),
                start=lookback_start,
                end=end_at,
                as_of_commit_seq=source_commit_seq,
                known_at_lte=decision_time,
            )
            if oi_series
            else []
        )
        funding_records = (
            market_data_repo.read_funding_rates(
                series_id=int(funding_series[0]["id"]),
                start=lookback_start,
                end=end_at,
                as_of_commit_seq=source_commit_seq,
                known_at_lte=decision_time,
            )
            if funding_series
            else []
        )
        oi_gaps = (
            market_data_repo.list_gap_evidence(
                series_id=int(oi_series[0]["id"]),
                start=lookback_start,
                end=end_at,
                as_of_commit_seq=source_commit_seq,
            )
            if oi_series
            else []
        )
        derivative_facts = tuple(
            fact
            for fact in derive_derivative_state_features(
                instrument_id=pair.futures_instrument_id,
                oi_records=oi_records,
                funding_records=funding_records,
                oi_gaps=oi_gaps,
                series_id=derivative_id,
                expected_oi_interval_seconds=DERIVATIVE_OI_INTERVAL_SECONDS,
                computed_at=decision_time,
            )
            if start_at <= fact.effective_at < end_at
        )
        outcome = self.repository.ingest_market_state_features(
            basis_facts=basis_facts,
            derivative_facts=derivative_facts,
        )
        fingerprint = _stable_hash(
            {
                "schema_version": "market.cross_stream_materialization.v1",
                "pair_id": pair.pair_id,
                "start": start_at.isoformat(),
                "end": end_at.isoformat(),
                "known_at": decision_time.isoformat(),
                "source_commit_seq": source_commit_seq,
                "basis_material_hashes": [
                    row.material_hash for row in basis_facts
                ],
                "derivative_material_hashes": [
                    row.material_hash for row in derivative_facts
                ],
            }
        )
        return {
            "schema_version": "market.cross_stream_materialization.v1",
            "pair_id": pair.pair_id,
            "start": start_at.isoformat(),
            "end": end_at.isoformat(),
            "known_at": decision_time.isoformat(),
            "source_commit_seq": source_commit_seq,
            "basis_count": len(basis_facts),
            "derivative_state_count": len(derivative_facts),
            "oi_series_id": int(oi_series[0]["id"]) if oi_series else None,
            "funding_series_id": (
                int(funding_series[0]["id"]) if funding_series else None
            ),
            "inserted": outcome.inserted_count,
            "noop": outcome.noop_count,
            "max_commit_seq": outcome.max_commit_seq,
            "materialization_fingerprint": fingerprint,
        }

    def set_safety_halt(
        self,
        *,
        request_id: str,
        scope_type: str,
        scope_id: str,
        requested_by: str,
        reason: str,
        policy_hash: str,
        evidence: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        return self.repository.record_safety_event(
            request_id=request_id,
            scope_type=scope_type,
            scope_id=scope_id,
            event_type="halted",
            severity="operator",
            actor_id=requested_by,
            reason=reason,
            policy_hash=policy_hash,
            evidence=dict(evidence or {}),
        )

    def acknowledge_safety_halt(
        self,
        *,
        request_id: str,
        scope_type: str,
        scope_id: str,
        requested_by: str,
        reason: str,
        policy_hash: str,
        evidence: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        return self.repository.record_safety_event(
            request_id=request_id,
            scope_type=scope_type,
            scope_id=scope_id,
            event_type="acknowledged",
            severity="operator",
            actor_id=requested_by,
            reason=reason,
            policy_hash=policy_hash,
            evidence=dict(evidence or {}),
        )

    def safety_status(self, *, limit: int = 100) -> dict[str, Any]:
        events = self.repository.list_safety_events(limit=limit)
        return {
            "schema_version": "market.collector_safety_status.v1",
            "active": [row for row in events if bool(row.get("active"))],
            "events": events,
        }

    async def capture_bounded(
        self,
        *,
        definition_id: str,
        duration_seconds: float,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        owner_id: Optional[str] = None,
    ) -> dict[str, Any]:
        duration = float(duration_seconds)
        if not 1 <= duration <= 3600:
            raise ValueError("market_structure_capture_invalid: duration must be 1..3600 seconds")
        owner = str(owner_id or f"qt:{socket.gethostname()}:{os.getpid()}")
        lease_seconds = max(90.0, duration + 300.0)
        claim = self.repository.claim_stream(
            definition_id=definition_id,
            owner_id=owner,
            lease_seconds=lease_seconds,
            bounded=True,
        )
        if claim.provider != "COINBASE" or claim.venue != "COINBASE_DIRECT":
            with contextlib.suppress(Exception):
                self.repository.release(claim)
            raise ValueError("market_structure_capture_invalid: unsupported provider/venue")
        storage = Path(storage_root).expanduser().resolve()
        require_configured_archive_mount(storage)
        working = configured_working_root(storage).expanduser().resolve()
        require_configured_working_mount(working)
        spool_root = working / "spool"
        object_store = FilesystemRawArchiveObjectStore(storage / "objects")
        temporary_root = working / "tmp"
        temporary_root.mkdir(parents=True, exist_ok=True)
        backlog_tracker = await asyncio.to_thread(
            SpoolBacklogTracker.from_disk,
            root=spool_root,
            definition_id=claim.definition_id,
        )
        started_monotonic = time.monotonic()
        started_at = datetime.now(UTC)
        session_event_ordinal = 0
        stream: CoinbaseAdvancedTradeStream | None = None
        pending: asyncio.Task[ProviderRawMessage] | None = None
        segments: list[DurableRawSpoolSegment] = []
        current_segment: DurableRawSpoolSegment | None = None
        captured: list[CapturedEvent] = []
        raw_records: list[RawStreamRecord] = []
        primary_channel = "level2" if "level2" in claim.channels else "market_trades"
        analysis_state = _CaptureAnalyzer(claim, primary_channel=primary_channel)
        heartbeat_deadline = time.monotonic() + min(30.0, lease_seconds / 3.0)
        try:
            provider = get_provider("COINBASE", venue="COINBASE_DIRECT")
            jwt_factory = (
                provider.build_websocket_jwt
                if claim.auth_mode == "authenticated"
                else None
            )
            stream = self.stream_factory(
                jwt_factory=jwt_factory,
                stream_session_id=claim.session_id,
            )
            connection_epoch = int(await stream.connect())
            if connection_epoch != 0:
                raise RuntimeError(
                    "market_structure_capture_epoch_invalid: "
                    f"expected=0 actual={connection_epoch}"
                )
            self.repository.append_session_event(
                claim,
                event_ordinal=session_event_ordinal,
                connection_epoch=0,
                event_type="connected",
                occurred_at=datetime.now(UTC),
                evidence={"bounded": True, "duration_seconds": duration},
            )
            session_event_ordinal += 1
            await stream.subscribe(
                [
                    MarketSubscription.from_values(
                        provider="COINBASE",
                        venue="COINBASE_DIRECT",
                        symbol=claim.provider_product_id,
                        product_id=claim.provider_product_id,
                        channels=claim.channels,
                        auth_mode=claim.auth_mode,
                    )
                ]
            )
            self.repository.append_session_event(
                claim,
                event_ordinal=session_event_ordinal,
                connection_epoch=0,
                event_type="subscription_sent",
                occurred_at=datetime.now(UTC),
                evidence={
                    "product_id": claim.provider_product_id,
                    "channels": list(claim.channels),
                    "auth_mode": claim.auth_mode,
                },
            )
            session_event_ordinal += 1
            parser = CoinbaseMessageParser(
                symbol_by_product_id={claim.provider_product_id: claim.provider_product_id}
            )
            iterator = stream.raw_messages().__aiter__()
            deadline = time.monotonic() + duration
            while time.monotonic() < deadline:
                remaining = deadline - time.monotonic()
                if pending is None:
                    pending = asyncio.create_task(anext(iterator))
                done, _ = await asyncio.wait({pending}, timeout=min(remaining, 1.0))
                if not done:
                    if time.monotonic() >= heartbeat_deadline:
                        self.repository.heartbeat(claim, lease_seconds=lease_seconds)
                        heartbeat_deadline = time.monotonic() + min(30.0, lease_seconds / 3.0)
                    analysis_state.observe_idle(datetime.now(UTC))
                    continue
                try:
                    message = pending.result()
                except StopAsyncIteration as exc:
                    analysis_state.unexpected_disconnect(datetime.now(UTC))
                    raise RuntimeError("market_stream_disconnected_before_bounded_deadline") from exc
                finally:
                    pending = None
                observed_channel = _observed_channel(message.raw_frame)
                estimated_spool_bytes = len(message.raw_frame) * 2 + 4096
                backlog_tracker.require_capacity(
                    max_backlog_bytes=claim.max_spool_bytes,
                    next_frame_bytes=estimated_spool_bytes,
                )
                if (
                    current_segment is None
                    or (
                        current_segment.record_count > 0
                        and current_segment.current_bytes + estimated_spool_bytes
                        > claim.max_segment_bytes
                    )
                ):
                    if current_segment is not None:
                        current_segment.seal()
                    current_segment = DurableRawSpoolSegment(
                        root=spool_root,
                        definition_id=claim.definition_id,
                        session_id=claim.session_id,
                        connection_epoch=message.connection_epoch,
                        segment_ordinal=len(segments),
                        backlog_tracker=backlog_tracker,
                    )
                    segments.append(current_segment)
                record = RawStreamRecord.from_provider_message(
                    message,
                    definition_id=claim.definition_id,
                    spool_segment_id=current_segment.spool_segment_id,
                    provider_product_id=claim.provider_product_id,
                    requested_channel=primary_channel,
                    observed_channel=observed_channel,
                )
                current_segment.append(record)
                raw_records.append(record)
                events = parser.parse_raw(
                    message.raw_frame,
                    received_at=message.received_at,
                    raw_ref={
                        **message.evidence_ref(),
                        "raw_record_id": record.raw_record_id,
                        "spool_segment_id": record.spool_segment_id,
                    },
                )
                analysis_state.observe(record, events)
                captured.extend(CapturedEvent(event=event, raw_record=record) for event in events)
            if pending is not None:
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                    await pending
                pending = None
            await stream.close()
            stream = None
            stopped_at = datetime.now(UTC)
            analysis_state.observe_idle(stopped_at)
            bounded_stop_event_id = self.repository.append_session_event(
                claim,
                event_ordinal=session_event_ordinal,
                connection_epoch=0,
                event_type="bounded_capture_stopped",
                occurred_at=stopped_at,
                reason="requested_duration_elapsed",
                evidence={"raw_record_count": len(raw_records)},
            )
            session_event_ordinal += 1
            if not raw_records:
                raise RuntimeError("market_structure_capture_empty: no provider frames received")
            if current_segment is not None and current_segment.record_count:
                current_segment.seal()
            self.repository.heartbeat(claim, lease_seconds=lease_seconds)
            manifest_ids: list[str] = []
            for segment in segments:
                if segment.record_count <= 0:
                    continue
                encoded, acknowledgement, segment_records = publish_spool_archive(
                    segment,
                    object_store=object_store,
                    temporary_directory=temporary_root,
                )
                commit = self.repository.commit_archive(
                    claim,
                    encoded=encoded,
                    acknowledgement=acknowledgement,
                    records=segment_records,
                )
                segment.mark_database_acknowledged(
                    manifest_id=commit.manifest_id,
                    object_key=acknowledgement.object_key,
                    object_sha256=acknowledgement.sha256,
                )
                segment.discard_acknowledged_spool()
                manifest_ids.append(commit.manifest_id)
                self.repository.heartbeat(claim, lease_seconds=lease_seconds)

            analysis = analysis_state.finalize()
            if primary_channel == "level2":
                return self._finalize_level2_capture(
                    claim=claim,
                    captured=captured,
                    raw_records=raw_records,
                    analysis=analysis,
                    manifest_ids=manifest_ids,
                    object_store=object_store,
                    temporary_root=temporary_root,
                    storage_root=storage,
                    started_at=started_at,
                    started_monotonic=started_monotonic,
                    bounded_stop_event_id=bounded_stop_event_id,
                    session_event_ordinal=session_event_ordinal,
                    segment_count=len(segments),
                    spool_backlog_bytes=backlog_tracker.current_bytes,
                )
            coverage_interval_id = _stable_hash(
                {
                    "schema_version": "market.trade_coverage_interval_id.v1",
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                    "connection_epoch": 0,
                    "product_id": claim.provider_product_id,
                    "channel": "market_trades",
                }
            )
            quality_event_ids: list[str] = []
            invalidating_quality_ids: list[str] = []
            for quality in analysis.quality_events:
                quality_id = self.repository.record_quality_event(
                    claim,
                    connection_epoch=0,
                    receive_ordinal=int(quality["receive_ordinal"]),
                    channel=str(quality["channel"]),
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    detected_at=quality["detected_at"],
                    raw_record_id=quality.get("raw_record_id"),
                    coverage_interval_id=coverage_interval_id,
                    sequence_before=quality.get("sequence_before"),
                    sequence_after=quality.get("sequence_after"),
                    evidence=quality.get("evidence"),
                )
                quality_event_ids.append(quality_id)
                if bool(quality.get("invalidating")):
                    invalidating_quality_ids.append(quality_id)

            coverage_opened = (
                analysis.subscription_acknowledged
                and analysis.heartbeat_healthy
                and analysis.snapshot_accepted
                and analysis.coverage_opening_ordinal is not None
                and analysis.coverage_opening_effective_at is not None
                and analysis.coverage_last_ordinal is not None
                and analysis.coverage_last_effective_at is not None
            )
            opening_event_id: Optional[str] = None
            coverage: Optional[TradeCoverageIntervalVersion] = None
            if coverage_opened:
                opening_record = next(
                    record
                    for record in raw_records
                    if record.receive_ordinal == analysis.coverage_opening_ordinal
                )
                last_record = next(
                    record
                    for record in reversed(raw_records)
                    if record.receive_ordinal == analysis.coverage_last_ordinal
                )
                opening_event_id = self.repository.append_session_event(
                    claim,
                    event_ordinal=session_event_ordinal,
                    connection_epoch=0,
                    event_type="trade_coverage_opened",
                    occurred_at=analysis.coverage_opening_effective_at,
                    received_at=datetime.now(UTC),
                    evidence={
                        "raw_record_id": opening_record.raw_record_id,
                        "receive_ordinal": opening_record.receive_ordinal,
                        "ordering_assurance": OrderingAssurance.PROVIDER_SEQUENCE_CONTIGUOUS.value,
                    },
                )
                session_event_ordinal += 1
                status = (
                    CoverageStatus.INVALID
                    if invalidating_quality_ids
                    else CoverageStatus.CLOSED_VALID
                )
                known_at = datetime.now(UTC)
                coverage = TradeCoverageIntervalVersion(
                    interval_id=coverage_interval_id,
                    revision=1,
                    definition_id=claim.definition_id,
                    session_id=claim.session_id,
                    connection_epoch=0,
                    provider_product_id=claim.provider_product_id,
                    channel=primary_channel,
                    status=status,
                    ordering_assurance=OrderingAssurance.PROVIDER_SEQUENCE_CONTIGUOUS,
                    archive_status=ArchiveStatus.COMPLETE,
                    opening_raw_record_id=opening_record.raw_record_id,
                    opening_receive_ordinal=opening_record.receive_ordinal,
                    opening_effective_at=analysis.coverage_opening_effective_at,
                    last_raw_record_id=last_record.raw_record_id,
                    last_receive_ordinal=last_record.receive_ordinal,
                    last_effective_at=analysis.coverage_last_effective_at,
                    closing_raw_record_id=last_record.raw_record_id,
                    closing_receive_ordinal=last_record.receive_ordinal,
                    closing_effective_at=analysis.coverage_last_effective_at,
                    canonicalization_watermark_ordinal=raw_records[-1].receive_ordinal,
                    archive_complete_through_ordinal=raw_records[-1].receive_ordinal,
                    known_at=known_at,
                    first_provider_sequence_num=analysis.coverage_first_sequence_num,
                    last_provider_sequence_num=analysis.coverage_last_sequence_num,
                    gap_quality_event_ids=tuple(invalidating_quality_ids),
                    opening_evidence={
                        "subscription_acknowledged": True,
                        "heartbeat_healthy": True,
                        "snapshot_accepted": True,
                    },
                    closing_evidence={
                        "bounded_stop_session_event_id": bounded_stop_event_id,
                        "all_raw_records_mapped": True,
                    },
                )

            translated = []
            quarantined_by_record: dict[str, dict[str, Any]] = {}
            product_contract = self.repository.get_product_contract(
                str(claim.config["product_definition_version_id"])
            )
            for item in captured:
                if item.event.event_kind != "market_trade":
                    continue
                delivery_kind = str(item.event.payload.get("type") or "").lower()
                coverage_ref = (
                    coverage_interval_id
                    if coverage is not None
                    and delivery_kind == "update"
                    and item.raw_record.receive_ordinal >= coverage.opening_receive_ordinal
                    else None
                )
                try:
                    translated.append(
                        translate_coinbase_market_trade(
                            item.event,
                            contract=product_contract,
                            raw_record_id=item.raw_record.raw_record_id,
                            connection_epoch=item.raw_record.connection_epoch,
                            receive_ordinal=item.raw_record.receive_ordinal,
                            accepted_at=datetime.now(UTC),
                            coverage_interval_id=coverage_ref,
                        )
                    )
                except UnsupportedMarketTradeSideError as exc:
                    grouped = quarantined_by_record.setdefault(
                        item.raw_record.raw_record_id,
                        {"record": item.raw_record, "observations": []},
                    )
                    grouped["observations"].append(
                        QuarantinedTradeSide(
                            event=item.event,
                            provider_side=exc.provider_side,
                            invalidates_coverage=coverage_ref is not None,
                        )
                    )

            quarantined_count = 0
            for grouped in quarantined_by_record.values():
                quality = build_trade_side_quarantine_quality(
                    record=grouped["record"],
                    observations=grouped["observations"],
                    detected_at=datetime.now(UTC),
                )
                quarantined_count += int(
                    dict(quality.get("evidence") or {}).get(
                        "quarantined_trade_count", 0
                    )
                )
                quality_id = self.repository.record_quality_event(
                    claim,
                    connection_epoch=int(quality["connection_epoch"]),
                    receive_ordinal=int(quality["receive_ordinal"]),
                    channel=str(quality["channel"]),
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    detected_at=quality["detected_at"],
                    raw_record_id=quality.get("raw_record_id"),
                    coverage_interval_id=(
                        coverage_interval_id
                        if bool(quality.get("invalidating"))
                        else None
                    ),
                    sequence_before=quality.get("sequence_before"),
                    sequence_after=quality.get("sequence_after"),
                    evidence=quality.get("evidence"),
                )
                quality_event_ids.append(quality_id)
                if bool(quality.get("invalidating")):
                    invalidating_quality_ids.append(quality_id)
            if coverage is not None and invalidating_quality_ids:
                coverage = replace(
                    coverage,
                    status=CoverageStatus.INVALID,
                    gap_quality_event_ids=tuple(invalidating_quality_ids),
                )
            try:
                trade_outcome = self.repository.ingest_trades(
                    claim,
                    facts=translated,
                    require_archive_mapping=True,
                )
            except MarketTradeConflictError as exc:
                conflict = translated[0] if translated else None
                self.repository.record_quality_event(
                    claim,
                    connection_epoch=0,
                    receive_ordinal=conflict.receive_ordinal if conflict else raw_records[-1].receive_ordinal,
                    channel=primary_channel,
                    classification="provider_trade_conflict",
                    reason=str(exc),
                    detected_at=datetime.now(UTC),
                    raw_record_id=conflict.raw_record_id if conflict else raw_records[-1].raw_record_id,
                )
                raise
            if coverage is not None and opening_event_id is not None:
                self.repository.append_coverage_version(
                    claim,
                    coverage=coverage,
                    opening_session_event_id=opening_event_id,
                    closing_session_event_id=bounded_stop_event_id,
                )

            aggregate_counts: dict[str, dict[str, int]] = {}
            feature_counts: dict[str, dict[str, int]] = {}
            all_trade_facts = []
            if coverage is not None:
                # Initial snapshot trades are valuable canonical evidence, but
                # they predate proven live delivery and must never be projected
                # as complete flow. Keep current-session update deliveries so a
                # trade first seen in a snapshot and then redelivered live is
                # still represented; aggregate_trade_bucket deduplicates its
                # provider identity deterministically. Membership is based on
                # the delivery's typed coverage reference rather than comparing
                # provider event time to receipt time at the interval edge.
                all_trade_facts = [
                    fact
                    for fact in translated
                    if fact.coverage_interval_id == coverage.interval_id
                ]
            aggregate_series_ids = {
                int(key): int(value)
                for key, value in dict(claim.config.get("aggregate_series_ids") or {}).items()
            }
            flow_feature_series_ids = {
                int(key): int(value)
                for key, value in dict(claim.config.get("flow_feature_series_ids") or {}).items()
            }
            for interval in (1, 60):
                bucket_starts = {
                    bucket_start_for(fact.provider_event_time, interval_seconds=interval)
                    for fact in all_trade_facts
                }
                if coverage is not None:
                    cursor = bucket_start_for(
                        coverage.opening_effective_at, interval_seconds=interval
                    )
                    last = bucket_start_for(
                        coverage.closing_effective_at or coverage.last_effective_at,
                        interval_seconds=interval,
                    )
                    while cursor <= last:
                        if coverage.complete_for_bucket(
                            bucket_start=cursor,
                            bucket_end=cursor + timedelta(seconds=interval),
                        ):
                            bucket_starts.add(cursor)
                        cursor += timedelta(seconds=interval)
                aggregate_facts = []
                for bucket_start in sorted(bucket_starts):
                    bucket_rows = [
                        fact
                        for fact in all_trade_facts
                        if bucket_start
                        <= fact.provider_event_time
                        < bucket_start + timedelta(seconds=interval)
                    ]
                    try:
                        aggregate_facts.append(
                            aggregate_trade_bucket(
                                bucket_rows,
                                interval_seconds=interval,
                                bucket_start=bucket_start,
                                coverage=coverage,
                                computed_at=max(
                                    datetime.now(UTC),
                                    bucket_start + timedelta(seconds=interval),
                                ),
                            )
                        )
                    except ValueError as exc:
                        if "incomplete_zero_forbidden" not in str(exc):
                            raise
                aggregate_outcome = self.repository.ingest_aggregates(
                    series_id=aggregate_series_ids[interval],
                    facts=aggregate_facts,
                )
                aggregate_counts[str(interval)] = {
                    "requested": len(aggregate_facts),
                    "inserted": aggregate_outcome.inserted_count,
                    "noop": aggregate_outcome.noop_count,
                }
                if interval not in flow_feature_series_ids:
                    raise RuntimeError(
                        "market_flow_feature_config_missing: re-run pair configuration"
                    )
                flow_features = []
                for aggregate in aggregate_facts:
                    feature = derive_trade_flow_feature(
                        series_id=flow_feature_series_ids[interval],
                        source_trade_flow_series_id=aggregate_series_ids[interval],
                        aggregate=aggregate,
                        trades=all_trade_facts,
                        computed_at=max(datetime.now(UTC), aggregate.bucket_end),
                    )
                    if feature is not None:
                        flow_features.append(feature)
                feature_outcome = self.repository.ingest_market_state_features(
                    flow_facts=flow_features
                )
                feature_counts[str(interval)] = {
                    "requested": len(flow_features),
                    "inserted": feature_outcome.inserted_count,
                    "noop": feature_outcome.noop_count,
                }
            self.repository.append_session_event(
                claim,
                event_ordinal=session_event_ordinal,
                connection_epoch=0,
                event_type="canonicalization_completed",
                occurred_at=datetime.now(UTC),
                evidence={
                    "trade_requested": trade_outcome.requested_count,
                    "trade_inserted": trade_outcome.inserted_count,
                    "trade_noop": trade_outcome.noop_count,
                    "trade_rejected": quarantined_count,
                    "aggregate_counts": aggregate_counts,
                    "flow_feature_counts": feature_counts,
                    "manifest_ids": manifest_ids,
                },
            )
            status = self.repository.archive_status(definition_id=claim.definition_id)
            result = {
                "schema_version": "market_structure_bounded_capture.v1",
                "status": "completed",
                "definition_id": claim.definition_id,
                "session_id": claim.session_id,
                "product_id": claim.provider_product_id,
                "started_at": started_at.isoformat(),
                "finished_at": datetime.now(UTC).isoformat(),
                "elapsed_seconds": time.monotonic() - started_monotonic,
                "raw_record_count": analysis.raw_record_count,
                "raw_bytes": analysis.raw_bytes,
                "spool_segment_count": len(segments),
                "spool_backlog_bytes": backlog_tracker.current_bytes,
                "manifest_ids": manifest_ids,
                "trade_events": analysis.trade_event_count,
                "snapshot_trades": analysis.snapshot_trade_count,
                "update_trades": analysis.update_trade_count,
                "trade_ingestion": {
                    "requested": trade_outcome.requested_count,
                    "inserted": trade_outcome.inserted_count,
                    "noop": trade_outcome.noop_count,
                    "max_commit_seq": trade_outcome.max_commit_seq,
                    "rejected": quarantined_count,
                },
                "aggregates": aggregate_counts,
                "flow_features": feature_counts,
                "coverage": {
                    "opened": coverage is not None,
                    "status": coverage.status.value if coverage else "unproven",
                    "interval_id": coverage.interval_id if coverage else None,
                    "complete_bucket_eligible": bool(
                        coverage and coverage.status is CoverageStatus.CLOSED_VALID
                    ),
                },
                "quality_event_ids": quality_event_ids,
                "archive_status": status,
                "capture_scope": "bounded",
            }
            logger.info(
                "market_structure_capture_completed | definition_id=%s session_id=%s product_id=%s raw_records=%s trades=%s manifests=%s elapsed_seconds=%.3f",
                claim.definition_id,
                claim.session_id,
                claim.provider_product_id,
                analysis.raw_record_count,
                analysis.trade_event_count,
                len(manifest_ids),
                result["elapsed_seconds"],
            )
            return result
        except SpoolBackpressureError as exc:
            with contextlib.suppress(Exception):
                self.repository.record_quality_event(
                    claim,
                    connection_epoch=0,
                    receive_ordinal=raw_records[-1].receive_ordinal if raw_records else 0,
                    channel=primary_channel,
                    classification="backpressure_stop",
                    reason=str(exc),
                    detected_at=datetime.now(UTC),
                    raw_record_id=raw_records[-1].raw_record_id if raw_records else None,
                )
            raise
        except Exception as exc:
            with contextlib.suppress(Exception):
                self.repository.append_session_event(
                    claim,
                    event_ordinal=session_event_ordinal,
                    connection_epoch=0,
                    event_type="failed",
                    occurred_at=datetime.now(UTC),
                    reason=f"{type(exc).__name__}: {exc}",
                    evidence={"raw_record_count": len(raw_records)},
                )
            logger.exception(
                "market_structure_capture_failed | definition_id=%s session_id=%s product_id=%s",
                claim.definition_id,
                claim.session_id,
                claim.provider_product_id,
            )
            raise
        finally:
            if pending is not None:
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError, StopAsyncIteration):
                    await pending
            if stream is not None:
                with contextlib.suppress(Exception):
                    await stream.close()
            if current_segment is not None:
                with contextlib.suppress(Exception):
                    current_segment.close()
            with contextlib.suppress(Exception):
                self.repository.release(claim)

    def _finalize_level2_capture(
        self,
        *,
        claim: StreamClaim,
        captured: Sequence[CapturedEvent],
        raw_records: Sequence[RawStreamRecord],
        analysis: CaptureAnalysis,
        manifest_ids: Sequence[str],
        object_store: FilesystemRawArchiveObjectStore,
        temporary_root: Path,
        storage_root: Path,
        started_at: datetime,
        started_monotonic: float,
        bounded_stop_event_id: str,
        session_event_ordinal: int,
        segment_count: int,
        spool_backlog_bytes: int,
    ) -> dict[str, Any]:
        """Reduce acknowledged raw L2 evidence and persist one bounded session."""

        config = dict(claim.config or {})
        contract = L2ProductContract(
            provider_product_id=claim.provider_product_id,
            product_definition_version_id=str(
                config.get("product_definition_version_id") or ""
            ),
            provider_size_unit=str(config.get("provider_size_unit") or ""),
            price_increment=config.get("price_increment"),
            quantity_increment=config.get("quantity_increment"),
        )
        reducer = Level2BookReconstructor(
            series_id=claim.series_id,
            contract=contract,
            ordering_assurance=OrderingAssurance.PROVIDER_DELIVERY_GUARANTEED,
        )
        events_by_raw: dict[str, list[CanonicalMarketEvent]] = {}
        for item in captured:
            events_by_raw.setdefault(item.raw_record.raw_record_id, []).append(item.event)
        analyzer_quality_by_ordinal: dict[int, list[Mapping[str, Any]]] = {}
        for item in analysis.quality_events:
            analyzer_quality_by_ordinal.setdefault(
                int(item["receive_ordinal"]), []
            ).append(item)

        snapshots = []
        batches = []
        validity_versions = []
        checkpoints = []
        book_quality: list[BookQualityEvidence] = []
        valid_states = []
        direct_quality: list[Mapping[str, Any]] = []
        interval_by_position: dict[tuple[int, int], str] = {}
        last_l2_event = None
        last_source_position: Optional[BookSourcePosition] = None
        final_interval_id: Optional[str] = None

        def collect(result) -> None:
            nonlocal final_interval_id
            if result.snapshot is not None:
                snapshots.append(result.snapshot)
                final_interval_id = result.snapshot.validity_interval_id
                interval_by_position[
                    (
                        result.snapshot.event.position.receive_ordinal,
                        result.snapshot.event.position.event_ordinal,
                    )
                ] = result.snapshot.validity_interval_id
            if result.batch is not None:
                batches.append(result.batch)
                final_interval_id = result.batch.validity_interval_id
                interval_by_position[
                    (
                        result.batch.event.position.receive_ordinal,
                        result.batch.event.position.event_ordinal,
                    )
                ] = result.batch.validity_interval_id
            validity_versions.extend(result.validity_versions)
            checkpoints.extend(result.checkpoints)
            book_quality.extend(result.quality)
            if result.state is not None:
                valid_states.append(result.state)

        for raw in raw_records:
            raw_events = events_by_raw.get(raw.raw_record_id, [])
            sequence_num = next(
                (
                    event.provider_sequence_num
                    for event in raw_events
                    if event.provider_sequence_num is not None
                ),
                None,
            )
            for quality in analyzer_quality_by_ordinal.get(raw.receive_ordinal, []):
                if not bool(quality.get("invalidating")):
                    direct_quality.append(quality)
                    continue
                position = BookSourcePosition(
                    definition_id=claim.definition_id,
                    session_id=claim.session_id,
                    connection_epoch=raw.connection_epoch,
                    provider_product_id=claim.provider_product_id,
                    provider_sequence_num=(
                        int(quality["sequence_after"])
                        if quality.get("sequence_after") is not None
                        else sequence_num
                    ),
                    receive_ordinal=raw.receive_ordinal,
                    event_ordinal=0,
                )
                result = reducer.invalidate_transport(
                    position=position,
                    effective_at=quality["detected_at"],
                    known_at=quality["detected_at"],
                    raw_record_id=raw.raw_record_id,
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    evidence=dict(quality.get("evidence") or {}),
                )
                collect(result)
                last_source_position = position

            for event in raw_events:
                if event.event_kind not in {"market_l2_snapshot", "market_l2_update"}:
                    continue
                fact = translate_coinbase_l2_event(
                    event,
                    raw_record=raw,
                    contract=contract,
                    accepted_at=datetime.now(UTC),
                )
                prior_lifecycle = reducer.lifecycle
                result = reducer.process(fact)
                collect(result)
                last_l2_event = fact
                last_source_position = fact.position
                if (
                    result.snapshot is not None
                    and prior_lifecycle is BookLifecycle.INVALID
                ):
                    book_quality.append(
                        BookQualityEvidence(
                            classification="resync_snapshot_accepted",
                            reason="fresh complete snapshot restored book validity",
                            position=fact.position,
                            known_at=fact.known_at,
                            raw_record_id=fact.raw_record_id,
                            invalidating=False,
                            evidence={
                                "state_hash": result.snapshot.state_hash,
                                "validity_interval_id": result.snapshot.validity_interval_id,
                            },
                        )
                    )

        if not snapshots or last_l2_event is None or last_source_position is None:
            raise RuntimeError(
                "market_l2_capture_unproven: no valid complete snapshot was accepted"
            )
        terminal_lifecycle = reducer.lifecycle
        final_state_hash = reducer.current_state_hash
        final_interval_id = (
            reducer.current_interval.interval_id
            if reducer.current_interval is not None
            else final_interval_id
        )
        final_position = last_source_position
        if terminal_lifecycle is BookLifecycle.VALID:
            validity_versions.extend(
                reducer.close_bounded(at_event=last_l2_event)
            )

        checkpoint_ids: list[str] = []
        for checkpoint in checkpoints:
            encoded, acknowledgement = publish_book_checkpoint(
                checkpoint,
                object_store=object_store,
                temporary_directory=temporary_root,
            )
            self.repository.commit_book_checkpoint(
                claim,
                checkpoint=checkpoint,
                encoded=encoded,
                acknowledgement=acknowledgement,
                source_manifest_ids=manifest_ids,
            )
            checkpoint_ids.append(checkpoint.checkpoint_id)

        ingest = self.repository.ingest_book_facts(
            claim,
            snapshots=snapshots,
            batches=batches,
            validity_versions=validity_versions,
            lifecycle=(
                BookLifecycle.AWAITING_SNAPSHOT
                if terminal_lifecycle is BookLifecycle.VALID
                else terminal_lifecycle
            ),
            final_validity_interval_id=final_interval_id,
            checkpoint_id=checkpoint_ids[-1] if checkpoint_ids else None,
            final_state_hash=final_state_hash,
            final_connection_epoch=final_position.connection_epoch,
            final_receive_ordinal=final_position.receive_ordinal,
            final_event_ordinal=final_position.event_ordinal,
            final_sequence_num=final_position.provider_sequence_num,
        )
        if "bbo_series_id" not in config or "depth_series_id" not in config:
            raise RuntimeError(
                "market_book_feature_config_missing: re-run pair configuration"
            )
        valuation = MarketStateValuationContract(
            product_definition_version_id=str(
                config.get("product_definition_version_id") or ""
            ),
            provider_size_unit=str(config.get("provider_size_unit") or ""),
            base_currency=str(config.get("base_currency") or ""),
            quote_currency=str(config.get("quote_currency") or ""),
            contract_size=config.get("contract_size"),
        )
        bbo_facts, depth_facts = derive_book_features(
            valid_states,
            contract=valuation,
            bbo_series_id=int(config["bbo_series_id"]),
            depth_series_id=int(config["depth_series_id"]),
            computed_at=datetime.now(UTC),
        )
        feature_ingest = self.repository.ingest_market_state_features(
            bbo_facts=bbo_facts,
            depth_facts=depth_facts,
        )
        response_facts = ()
        response_inserted = 0
        response_noop = 0
        if valid_states:
            required_response_config = (
                "trade_series_id",
                "flow_feature_series_ids",
                "response_feature_series_id",
            )
            if not all(name in config for name in required_response_config):
                raise RuntimeError(
                    "market_response_feature_config_missing: re-run pair configuration"
                )
            response_start = min(row.effective_at for row in valid_states) - timedelta(
                seconds=2
            )
            response_end = max(row.effective_at for row in valid_states) + timedelta(
                seconds=2
            )
            response_known_at = datetime.now(UTC)
            flow_series_id = int(
                dict(config["flow_feature_series_ids"])["1"]
            )
            flow_rows = self.repository.read_trade_flow_features(
                series_id=flow_series_id,
                start=response_start,
                end=response_end,
                known_at=response_known_at,
            )
            trade_rows = self.repository.read_trades(
                series_id=int(config["trade_series_id"]),
                start=response_start,
                end=response_end,
                known_at_lte=response_known_at,
            )
            response_facts = derive_response_features(
                valid_states,
                tuple(row.fact for row in trade_rows),
                flow_rows,
                contract=valuation,
                series_id=int(config["response_feature_series_id"]),
                computed_at=response_known_at,
            )
            response_ingest = self.repository.ingest_market_state_features(
                response_facts=response_facts
            )
            response_inserted = response_ingest.inserted_count
            response_noop = response_ingest.noop_count

        quality_event_ids: list[str] = []
        closing_interval_by_quality_hash = {
            row.closing_quality_hash: row.interval_id
            for row in validity_versions
            if row.closing_quality_hash
        }
        for quality in book_quality:
            quality_id = self.repository.record_quality_event(
                claim,
                connection_epoch=quality.position.connection_epoch,
                receive_ordinal=quality.position.receive_ordinal,
                channel="level2",
                classification=quality.classification,
                reason=quality.reason,
                detected_at=quality.known_at,
                raw_record_id=quality.raw_record_id,
                sequence_after=quality.position.provider_sequence_num,
                evidence={
                    **dict(quality.evidence),
                    "book_quality_evidence_hash": quality.evidence_hash,
                    "event_ordinal": quality.position.event_ordinal,
                },
            )
            quality_event_ids.append(quality_id)
            interval_id = closing_interval_by_quality_hash.get(
                quality.evidence_hash
            ) or interval_by_position.get(
                (
                    quality.position.receive_ordinal,
                    quality.position.event_ordinal,
                )
            )
            if interval_id:
                self.repository.link_book_quality_event(
                    claim,
                    quality_event_id=quality_id,
                    validity_interval_id=interval_id,
                    link_role=(
                        "invalidated" if quality.invalidating else "observed_within"
                    ),
                    known_at=quality.known_at,
                )
        for quality in direct_quality:
            quality_event_ids.append(
                self.repository.record_quality_event(
                    claim,
                    connection_epoch=int(quality["connection_epoch"]),
                    receive_ordinal=int(quality["receive_ordinal"]),
                    channel="level2",
                    classification=str(quality["classification"]),
                    reason=str(quality["reason"]),
                    detected_at=quality["detected_at"],
                    raw_record_id=quality.get("raw_record_id"),
                    sequence_before=quality.get("sequence_before"),
                    sequence_after=quality.get("sequence_after"),
                    evidence=quality.get("evidence"),
                )
            )

        self.repository.append_session_event(
            claim,
            event_ordinal=session_event_ordinal,
            connection_epoch=0,
            event_type="book_canonicalization_completed",
            occurred_at=datetime.now(UTC),
            evidence={
                "bounded_stop_session_event_id": bounded_stop_event_id,
                "snapshot_count": len(snapshots),
                "batch_count": len(batches),
                "checkpoint_ids": checkpoint_ids,
                "final_state_hash": final_state_hash,
                "archive_manifest_ids": list(manifest_ids),
                "feature_counts": {
                    "bbo": len(bbo_facts),
                    "depth": len(depth_facts),
                    "response": len(response_facts),
                    "response_inserted": response_inserted,
                    "response_noop": response_noop,
                    "inserted": feature_ingest.inserted_count,
                    "noop": feature_ingest.noop_count,
                },
            },
        )
        status = self.repository.archive_status(definition_id=claim.definition_id)
        result = {
            "schema_version": "market_structure_l2_bounded_capture.v1",
            "status": "completed",
            "definition_id": claim.definition_id,
            "session_id": claim.session_id,
            "product_id": claim.provider_product_id,
            "started_at": started_at.isoformat(),
            "finished_at": datetime.now(UTC).isoformat(),
            "elapsed_seconds": time.monotonic() - started_monotonic,
            "raw_record_count": analysis.raw_record_count,
            "raw_bytes": analysis.raw_bytes,
            "spool_segment_count": segment_count,
            "spool_backlog_bytes": int(spool_backlog_bytes),
            "manifest_ids": list(manifest_ids),
            "snapshot_count": len(snapshots),
            "mutation_batch_count": len(batches),
            "mutation_count": sum(len(row.event.mutations) for row in batches),
            "checkpoint_ids": checkpoint_ids,
            "final_state_hash": final_state_hash,
            "validity_interval_id": final_interval_id,
            "validity_closed_cleanly": terminal_lifecycle is BookLifecycle.VALID,
            "ingestion": {
                "inserted_snapshots": ingest.inserted_snapshot_count,
                "noop_snapshots": ingest.noop_snapshot_count,
                "inserted_batches": ingest.inserted_batch_count,
                "noop_batches": ingest.noop_batch_count,
                "inserted_validity_versions": ingest.inserted_validity_count,
                "max_commit_seq": ingest.max_commit_seq,
            },
            "features": {
                "bbo_count": len(bbo_facts),
                "depth_count": len(depth_facts),
                "response_count": len(response_facts),
                "response_inserted": response_inserted,
                "response_noop": response_noop,
                "inserted": feature_ingest.inserted_count,
                "noop": feature_ingest.noop_count,
            },
            "quality_event_ids": quality_event_ids,
            "archive_status": status,
            "capture_scope": "bounded",
        }
        logger.info(
            "market_structure_l2_capture_completed | definition_id=%s session_id=%s product_id=%s snapshots=%s batches=%s mutations=%s checkpoints=%s final_state_hash=%s",
            claim.definition_id,
            claim.session_id,
            claim.provider_product_id,
            len(snapshots),
            len(batches),
            result["mutation_count"],
            len(checkpoint_ids),
            final_state_hash,
        )
        return result

    def replay_manifest(
        self, *, manifest_id: str, storage_root: Path = DEFAULT_STORAGE_ROOT
    ) -> dict[str, Any]:
        retention = self.repository.archive_retention_status(
            target_kind="raw_manifest",
            target_id=manifest_id,
        )
        if retention["object_retention_state"] == "expired":
            raise RuntimeError(
                "market_archive_object_expired: "
                f"manifest_id={manifest_id} expiration={retention['expiration']}"
            )
        manifest = self.repository.get_manifest(manifest_id)
        store = FilesystemRawArchiveObjectStore(
            Path(storage_root).expanduser().resolve() / "objects"
        )
        path = store.local_path(str(manifest["object_key"]))
        if not path.exists():
            raise RuntimeError(
                f"market_archive_object_missing: manifest_id={manifest_id} object_key={manifest['object_key']}"
            )
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != manifest["object_sha256"]:
            raise RuntimeError("market_archive_replay_invalid: object checksum mismatch")
        records = read_raw_archive_parquet(path)
        parser = CoinbaseMessageParser()
        trade_ids: list[str] = []
        for record in records:
            for event in parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={"raw_record_id": record.raw_record_id},
            ):
                if event.event_kind == "market_trade":
                    trade_ids.append(str(event.payload.get("trade_id")))
        fingerprint = _stable_hash(
            {
                "schema_version": "market_structure_trade_replay.v1",
                "raw_record_ids": [record.raw_record_id for record in records],
                "trade_ids": trade_ids,
            }
        )
        reconciliation = self.repository.reconcile_manifest_trade_ids(
            manifest_id=manifest_id,
            provider_product_id=(
                records[0].provider_product_id if records else ""
            ),
            provider_trade_ids=trade_ids,
        )
        return {
            "schema_version": "market_structure_manifest_replay.v1",
            "manifest_id": manifest_id,
            "object_sha256": digest,
            "raw_record_count": len(records),
            "trade_count": len(trade_ids),
            "first_receive_ordinal": records[0].receive_ordinal if records else None,
            "last_receive_ordinal": records[-1].receive_ordinal if records else None,
            "replay_fingerprint": fingerprint,
            "reconciliation": reconciliation,
        }

    def compact_session_archives(
        self,
        *,
        definition_id: str,
        source_session_id: str,
        source_manifest_ids: Sequence[str],
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        owner_id: Optional[str] = None,
    ) -> dict[str, Any]:
        """Compact an explicit active source set without provider access."""

        requested_ids = tuple(dict.fromkeys(str(value) for value in source_manifest_ids))
        if len(requested_ids) < 2:
            raise ValueError(
                "market_archive_compaction_invalid: at least two source manifests required"
            )
        active = self.repository.list_session_manifests(
            definition_id=definition_id,
            session_id=source_session_id,
        )
        active_by_id = {str(row["id"]): row for row in active}
        if any(manifest_id not in active_by_id for manifest_id in requested_ids):
            raise ValueError(
                "market_archive_compaction_invalid: source is missing or already replaced"
            )
        selected = sorted(
            (active_by_id[manifest_id] for manifest_id in requested_ids),
            key=lambda row: (int(row["connection_epoch"]), int(row["first_receive_ordinal"])),
        )
        if len({int(row["connection_epoch"]) for row in selected}) != 1:
            raise ValueError(
                "market_archive_compaction_invalid: source objects cross connection epochs"
            )
        store = FilesystemRawArchiveObjectStore(
            Path(storage_root).expanduser().resolve() / "objects"
        )
        source_paths: list[Path] = []
        for manifest in selected:
            path = store.local_path(str(manifest["object_key"]))
            if not path.exists():
                raise RuntimeError(
                    f"market_archive_object_missing: manifest_id={manifest['id']}"
                )
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != str(manifest["object_sha256"]):
                raise RuntimeError(
                    "market_archive_compaction_invalid: source checksum mismatch"
                )
            source_paths.append(path)

        owner = str(owner_id or f"qt-compaction:{socket.gethostname()}:{os.getpid()}")
        claim = self.repository.claim_stream(
            definition_id=definition_id,
            owner_id=owner,
            lease_seconds=600,
            bounded=True,
        )
        event_ordinal = 0
        try:
            self.repository.append_session_event(
                claim,
                event_ordinal=event_ordinal,
                connection_epoch=int(selected[0]["connection_epoch"]),
                event_type="archive_compaction_started",
                occurred_at=datetime.now(UTC),
                evidence={
                    "source_session_id": source_session_id,
                    "source_manifest_ids": [str(row["id"]) for row in selected],
                },
            )
            event_ordinal += 1
            encoded, acknowledgement, records = publish_compacted_raw_archives(
                source_paths,
                object_store=store,
                temporary_directory=(
                    Path(storage_root).expanduser().resolve() / "tmp"
                ),
            )
            commit = self.repository.commit_archive(
                claim,
                encoded=encoded,
                acknowledgement=acknowledgement,
                records=records,
                compaction_source_manifest_ids=[str(row["id"]) for row in selected],
            )
            self.repository.append_session_event(
                claim,
                event_ordinal=event_ordinal,
                connection_epoch=int(selected[0]["connection_epoch"]),
                event_type="archive_compaction_completed",
                occurred_at=datetime.now(UTC),
                evidence={
                    "source_session_id": source_session_id,
                    "source_manifest_ids": [str(row["id"]) for row in selected],
                    "replacement_manifest_id": commit.manifest_id,
                    "content_fingerprint": encoded.content_fingerprint,
                },
            )
            return {
                "schema_version": "market.raw_archive_compaction.v1",
                "definition_id": definition_id,
                "source_session_id": source_session_id,
                "compaction_session_id": claim.session_id,
                "source_manifest_ids": [str(row["id"]) for row in selected],
                "replacement_manifest_id": commit.manifest_id,
                "record_count": len(records),
                "first_receive_ordinal": records[0].receive_ordinal,
                "last_receive_ordinal": records[-1].receive_ordinal,
                "object_sha256": acknowledgement.sha256,
                "content_fingerprint": encoded.content_fingerprint,
                "reused_existing": acknowledgement.reused_existing,
                "source_objects_deleted": False,
            }
        except Exception as exc:
            with contextlib.suppress(Exception):
                self.repository.append_session_event(
                    claim,
                    event_ordinal=event_ordinal,
                    connection_epoch=int(selected[0]["connection_epoch"]),
                    event_type="archive_compaction_failed",
                    occurred_at=datetime.now(UTC),
                    reason=str(exc),
                    evidence={
                        "source_session_id": source_session_id,
                        "source_manifest_ids": [str(row["id"]) for row in selected],
                    },
                )
            raise
        finally:
            with contextlib.suppress(Exception):
                self.repository.release(claim)

    def advance_book_quotes(self, *, storage_root: Path, session_id: str | None = None,
                            definition_id: str | None = None, publish_source: bool = False,
                            _storage_policy_witness=None) -> dict | None:
        """Resolve at most one decision for a retained definition or explicit session."""
        from .book_projection import VERIFIER_VERSION

        if (session_id is None) == (definition_id is None):
            raise ValueError("market_book_quote_owner_required")
        if definition_id is not None:
            head = self.repository.next_book_quote_head(definition_id=definition_id, verifier=VERIFIER_VERSION)
            session_id = head.session_id
        else:
            head = self.repository.book_quote_head(session_id=session_id, verifier=VERIFIER_VERSION)
        target = dict(session_id=session_id, storage_root=storage_root)
        if head.ordinal and not head.completed:
            return self.retain_book_quotes(**target, ordinal=head.ordinal)
        if not head.manifest_id:
            if head.ordinal or head.interrupted_digest:
                raise RuntimeError("market_book_quote_source_missing")
            return None
        prior = BookDeliveryRange.from_bounds(head.previous) if head.previous else None
        due = head.unfinished and datetime.fromisoformat(head.unfinished["due"]) <= head.computed
        publication = None
        if not head.prefix or not head.source_at:
            if due and prior and prior.through_manifest_id != head.manifest_id:
                # A missing certificate on the next spool cannot expand an
                # earlier timer's verified scope or prevent it from closing.
                timer = replace(prior, previous_manifest_id=head.unfinished["after"],
                                previous_prefix_hash=head.unfinished["prefix"], computed_at=head.computed)
                return self.retain_book_quotes(**target, ordinal=head.ordinal + 1, decision=timer)
            if publish_source is True:
                # Publish only this original spool, then sample both clocks
                # again after commit. A concurrent decision gets its own turn.
                publication = self.repository.publish_book_quote_source(
                    **target, day=head.storage_day, manifest_id=head.manifest_id,
                    storage_policy_witness=_storage_policy_witness)
                fresh = self.repository.book_quote_head(session_id=session_id, verifier=VERIFIER_VERSION)
                if (fresh.ordinal, fresh.manifest_id) != (head.ordinal, head.manifest_id):
                    raise RuntimeError("market_book_quote_head_changed")
                head = fresh
            if not head.prefix or not head.source_at:
                raise RuntimeError("market_book_quote_source_uncertified")
        if head.source_at > head.cutoff or (head.interruption and (
            head.interrupted_digest != head.digest or head.interrupted_at > head.cutoff
        )):
            raise RuntimeError("market_book_quote_source_not_visible")
        anchor = prefix = None
        ceiling = head.ceiling
        if prior:
            ceiling = max(ceiling, prior.as_of_commit_seq)
            anchor, prefix = prior.through_manifest_id, prior.through_prefix_hash
            if anchor == head.manifest_id:
                if prefix != head.prefix or (prior.interruption_hash and prior.interruption_hash != head.interruption):
                    raise RuntimeError("market_book_quote_source_changed")
                if prior.interruption_hash == head.interruption and not due:
                    return None
                anchor, prefix = prior.previous_manifest_id, prior.previous_prefix_hash
            if head.unfinished:
                anchor, prefix = head.unfinished["after"], head.unfinished["prefix"]

        cut = BookDeliveryRange(
            previous_manifest_id=anchor, previous_prefix_hash=prefix,
            through_manifest_id=head.manifest_id, through_prefix_hash=head.prefix,
            as_of_commit_seq=ceiling, source_cutoff=head.cutoff, computed_at=head.computed,
            interruption_hash=head.interruption,
        )
        return self.retain_book_quotes(**target, ordinal=(head.ordinal or 0) + 1, decision=cut,
                                       _publication=publication)

    def retain_book_quotes(self, *, session_id: str, ordinal: int | None, storage_root: Path,
                           decision: BookDeliveryRange | None = None, _publication=None) -> dict:
        """Publish or resume an exact retained range. This is not a consumer acknowledgement."""
        from market_data.book_calculation import RESPONSE_MAX_LEVELS
        from market_data.book_segments import MAX_EVENTS
        from .book_projection import VERIFIER_VERSION

        if ordinal is None and decision is not None:
            raise ValueError("market_book_quote_ordinal_required")
        ordinal, contract, rows = self.repository.book_quote_context(session_id=session_id, ordinal=ordinal)
        saved = rows.get((ordinal, False))
        if saved is not None:
            if decision is not None and _quote_bounds(decision) != saved["decision"]:
                raise RuntimeError("market_book_quote_claim_changed")
            result = rows.get((ordinal, True))
            if result is not None:
                if result["input_hash"] != _stable_hash(saved):
                    raise RuntimeError("market_book_quote_receipt_changed")
                return result
            decision = BookDeliveryRange.from_bounds(saved["decision"])
        if decision is None:
            raise ValueError("market_book_quote_cut_required")

        prior = rows.get((ordinal - 1, False))
        carry = None
        if prior is None:
            if ordinal != 1 or decision.previous_manifest_id is not None:
                raise ValueError("market_book_quote_origin_required")
        else:
            previous = BookDeliveryRange.from_bounds(prior["decision"])
            if (rows[ordinal - 1, True]["input_hash"] != _stable_hash(prior)
                    or decision.source_cutoff < previous.source_cutoff
                    or decision.computed_at < previous.computed_at
                    or decision.as_of_commit_seq < previous.as_of_commit_seq
                    or (previous.interruption_hash is not None and
                        (previous.through_manifest_id != decision.through_manifest_id
                         or previous.interruption_hash != decision.interruption_hash))):
                raise ValueError("market_book_quote_continuity_invalid")
            if prior["unfinished"]:
                carry = replace(previous, previous_manifest_id=prior["unfinished"]["after"],
                                previous_prefix_hash=prior["unfinished"]["prefix"])
            if decision.through_manifest_id == previous.through_manifest_id:
                if decision.interruption_hash and not previous.interruption_hash:
                    carry = carry or previous
                elif not carry or decision.computed_at < datetime.fromisoformat(prior["unfinished"]["due"]):
                    raise ValueError("market_book_quote_timer_not_due")
            if not carry and (decision.previous_manifest_id, decision.previous_prefix_hash) != (
                    previous.through_manifest_id, previous.through_prefix_hash):
                raise ValueError("market_book_quote_source_skipped")

        unfinished = None
        response_states = []

        def read():
            nonlocal unfinished
            count = 0
            _, valuation = unpack_book_contract(contract)
            selection = RetainedBookSelection(contract=valuation, max_levels=RESPONSE_MAX_LEVELS)
            replay = carry is not None
            after, prefix = decision.previous_manifest_id, decision.previous_prefix_hash
            for span in self.certified_book_spans(definition_id=contract["definition_id"], session_id=session_id,
                                                  storage_root=storage_root, delivery=decision,
                                                  _quote_retry=ordinal if saved is not None else None,
                                                  _quote_selection=selection,
                                                  _publication=_publication if not carry and not saved else None):
                count += len(span.states)
                if count > MAX_EVENTS:
                    raise ValueError("market_book_quote_limit: reduce selected range")
                # Only new accepted states belong to this response decision.
                # Earlier states are replayed solely to finish open quotes.
                if replay:
                    replay = span.manifest_id != carry.through_manifest_id
                else:
                    response_states.extend(span.states)
                for state in span.states:
                    due = state.effective_at.astimezone(UTC).replace(microsecond=0) + timedelta(seconds=1)
                    if due > decision.computed_at:
                        if unfinished is None:
                            unfinished = dict(after=after, prefix=prefix, due=due.isoformat())
                        else:
                            unfinished["due"] = min(unfinished["due"], due.isoformat())
                yield span
                after, prefix = span.manifest_id, span.prefix_hash

        bbo, depth = retained_book_features(
            read(), contract=contract, session_id=session_id, decision=decision, carry=carry,
            _recorded_carry=prior is not None)
        pin = dict(version="market.book.quotes.v2", session=session_id, ordinal=ordinal,
                   contract=_stable_hash(contract), verifier=VERIFIER_VERSION,
                   prior=_stable_hash(rows[ordinal - 1, True]) if prior else None,
                   decision=_quote_bounds(decision), unfinished=unfinished)
        responses = ()
        if response_states:
            pin["response"], responses = self.repository._retained_book_responses(
                response_states, contract=contract, saved=saved.get("response") if saved else None)
            if datetime.fromisoformat(pin["response"]["computed_at"]) < decision.computed_at:
                raise RuntimeError("market_book_quote_uncertified_or_future")
        return self.repository._commit_book_quote(pin=pin, bbo=bbo, depth=depth, responses=responses)

    def certified_book_spans(
        self, *, definition_id: str, session_id: str, storage_root: Path = DEFAULT_STORAGE_ROOT,
        window: dict | None = None, delivery: BookDeliveryRange | None = None,
        _quote_retry: int | None = None, _quote_selection: RetainedBookSelection | None = None,
        _publication=None,
    ) -> Iterator[CertifiedBookSpan]:
        """Stream a verified prefix of one managed book without generating research outputs."""
        from .book_projection import VERIFIER_VERSION, certified_projections, certified_window, prefix_hash

        store = FilesystemRawArchiveObjectStore(Path(storage_root).expanduser().resolve() / "objects")
        scope = dict(definition_id=definition_id, session_id=session_id, store=store)
        projections = (certified_projections(self.repository, **scope) if window is None and delivery is None else
                       certified_window(self.repository, **scope, window=window, delivery=delivery,
                                        quote_retry=_quote_retry, quote_selection=_quote_selection,
                                        publication=_publication))
        chain = None
        for segment, project, records, _, high_water, at in projections:
            chain = project.prefix_hash or prefix_hash(chain, segment.digest)
            evidence = segment.evidence
            contract = evidence["contract"]
            _, valuation = unpack_book_contract(contract)
            yield CertifiedBookSpan(
                manifest_id=segment.manifest_id, series_id=segment.series_id, session_id=session_id,
                connection_epoch=segment.connection_epoch,
                first_receive_ordinal=segment.first_receive_ordinal,
                last_receive_ordinal=segment.last_receive_ordinal,
                first_received_at=records[0].received_at, last_received_at=records[-1].received_at,
                known_at=at, states=tuple(project.states),
                closures=tuple(v for v in project.validity if v.closing_position is not None),
                max_commit_seq=high_water, source_hash=segment.digest, prefix_hash=chain,
                verifier_version=VERIFIER_VERSION,
                contract_hash=_stable_hash(contract), valuation_hash=valuation.material_hash,
                trade_series_id=contract["config"].get("trade_series_id"),
                interruption=project.interruption, interrupted_at=project.interrupted_at,
                interruption_hash=project.interruption_hash,
            )

    def _replay_segment_session(self, *, definition_id, session_id, storage_root, execution_instrument_id):
        from .book_projection import certified_projections

        store = FilesystemRawArchiveObjectStore(Path(storage_root).expanduser().resolve() / "objects")
        states, closures, hashes, manifests = [], [], [], []
        snapshots = batches = checkpoints = raw_count = invalidations = 0
        for segment, projection, records, _, _, _ in certified_projections(
            self.repository, definition_id=definition_id, session_id=session_id, store=store,
        ):
            if execution_instrument_id is not None:
                states.extend(projection.states)
                closures.extend(row for row in projection.validity if row.closing_position is not None)
                if projection.interruption:
                    closures.append(projection.interruption)
            snapshots += len(projection.snapshots)
            batches += len(projection.batches)
            checkpoints += len(projection.checkpoints)
            invalidations += sum(q.invalidating for q in projection.book_quality)
            raw_count += len(records)
            hashes.append(segment.digest)
            if projection.interruption_hash:
                hashes.append(projection.interruption_hash)
                invalidations += 1
            manifests.append(segment.manifest_id)
        if not hashes:
            raise RuntimeError("market_book_segment_session_empty")
        evidence = segment.evidence
        trade_records = ()
        trade_series = evidence["contract"]["config"].get("trade_series_id")
        if states and trade_series is not None:
            trade_records = tuple(self.repository.read_trades(
                series_id=int(trade_series),
                start=min(row.effective_at for row in states) - timedelta(seconds=2),
                end=max(row.effective_at for row in states) + timedelta(seconds=2),
                known_at_lte=max(row.known_at for row in states),
            ))
        version = "market.book_session_replay.v2"
        fingerprint = _stable_hash({
            "schema_version": version, "definition_id": definition_id, "session_id": session_id,
            "segments": hashes,
            "execution_trades": [(row.version_id, row.fact.material_hash) for row in trade_records],
        })
        result = {
            "schema_version": version, "definition_id": definition_id, "session_id": session_id,
            "raw_manifest_ids": manifests, "raw_record_count": raw_count, "snapshot_count": snapshots,
            "mutation_batch_count": batches, "checkpoint_count": checkpoints,
            "checkpoint_delta_equal": True if checkpoints else None, "replay_fingerprint": fingerprint,
            "final_state_hash": None if projection.interrupted_at else evidence["state_hash"],
            "transport_invalidation_count": invalidations,
            "reconciliation": {"equal": True, "certificate": "source_only"},
            "features": {"bbo_count": 0, "depth_count": 0, "persisted_equal": None},
        }
        if execution_instrument_id is not None:
            if not checkpoints or not states:
                raise RuntimeError("market_book_tape_missing_certified_states")
            tape = _build_execution_book_tape_from_replay(
                states=states, closing_validity=closures, instrument_id=execution_instrument_id,
                replay_fingerprint=fingerprint, trade_records=trade_records,
            )
            result["execution_book_tape"] = tape.to_dict()
            result["execution_book_tape_bundle"] = ExecutionBookTapeBundle(
                schema_version=EXECUTION_BOOK_TAPE_BUNDLE_SCHEMA_VERSION, tapes=(tape,),
            ).to_dict()
        return result

    def _terminal_second_was_open(
        self, *, definition_id: str, session_id: str,
        records: Sequence[RawStreamRecord], states: Sequence[BookStateView], start: datetime, end: datetime,
    ) -> bool:
        """Require independent evidence that every candidate belonged to the open tail."""
        last = records[-1]
        receipt = self.repository.book_segment_publication(
            definition_id=definition_id, session_id=session_id,
            connection_epoch=last.connection_epoch, spool_segment_id=last.spool_segment_id,
        )
        if not receipt:
            return False
        evidence = receipt["evidence"]
        # Older receipts only establish an upper bound. Never fall back
        # when an explicit computation clock is malformed or inconsistent.
        cutoff = receipt["occurred_at"]
        if "book_features_computed_at" in evidence:
            stamp = evidence["book_features_computed_at"]
            try:
                cutoff = datetime.fromisoformat(stamp)
            except (ValueError, TypeError):
                return False
            if cutoff.utcoffset() != timedelta(0) or cutoff.isoformat() != stamp:
                return False
        if not start <= cutoff < end or cutoff > receipt["occurred_at"]:
            return False
        # Original manifests remain immutable even when compaction has
        # replaced their physical objects. Bind to actual replayed bytes.
        segment = [row for row in records if row.spool_segment_id == last.spool_segment_id]
        if (
            evidence.get("terminal") is not True
            or evidence.get("spool_segment_id") != last.spool_segment_id
            or not receipt["original_id"] or receipt["original_id"] != evidence.get("manifest_id")
            or evidence.get("record_count") != len(segment)
            or len(segment) != receipt["original_count"]
            or any(
                row.session_id != session_id or row.definition_id != definition_id
                or row.connection_epoch != last.connection_epoch
                or row.received_at > cutoff for row in segment
            )
            or receipt["original_hash"] != raw_archive_content_fingerprint(
                raw_record_ids=(row.raw_record_id for row in segment),
                raw_frame_sha256=(row.raw_frame_sha256 for row in segment),
            )
        ):
            return False
        positions = {(row.connection_epoch, row.receive_ordinal) for row in segment}
        return len(positions) == len(segment) and all(
            state.known_at <= cutoff
            and (state.source_position.connection_epoch, state.source_position.receive_ordinal) in positions
            for state in states if start <= state.effective_at < end
        )

    def replay_book_session(
        self,
        *,
        definition_id: str,
        session_id: str,
        execution_instrument_id: Optional[str] = None,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
    ) -> dict[str, Any]:
        """Replay acknowledged raw objects without provider access."""

        if self.repository.book_segment_session(session_id=session_id):
            return self._replay_segment_session(
                definition_id=definition_id, session_id=session_id,
                storage_root=storage_root, execution_instrument_id=execution_instrument_id,
            )
        definitions = self.repository.list_stream_definitions(
            definition_id=definition_id
        )
        if len(definitions) != 1 or "level2" not in tuple(definitions[0]["channels"]):
            raise ValueError("market_book_replay_invalid: Level 2 definition required")
        definition = definitions[0]
        config = dict(definition.get("config") or {})
        contract = L2ProductContract(
            provider_product_id=str(definition["provider_product_id"]),
            product_definition_version_id=str(
                config.get("product_definition_version_id") or ""
            ),
            provider_size_unit=str(config.get("provider_size_unit") or ""),
            price_increment=config.get("price_increment"),
            quantity_increment=config.get("quantity_increment"),
        )
        manifests = self.repository.list_session_manifests(
            definition_id=definition_id, session_id=session_id
        )
        if not manifests:
            raise ValueError("market_book_replay_invalid: session has no archive manifests")
        store = FilesystemRawArchiveObjectStore(
            Path(storage_root).expanduser().resolve() / "objects"
        )
        records_by_id: dict[str, RawStreamRecord] = {}
        for manifest in manifests:
            path = store.local_path(str(manifest["object_key"]))
            if not path.exists():
                raise RuntimeError(
                    f"market_archive_object_missing: manifest_id={manifest['id']}"
                )
            if hashlib.sha256(path.read_bytes()).hexdigest() != str(
                manifest["object_sha256"]
            ):
                raise RuntimeError("market_book_replay_invalid: raw object checksum mismatch")
            for record in read_raw_archive_parquet(path):
                prior = records_by_id.get(record.raw_record_id)
                if prior is not None and prior.raw_frame_sha256 != record.raw_frame_sha256:
                    raise RuntimeError("market_book_replay_invalid: raw identity conflict")
                records_by_id[record.raw_record_id] = record
        records = sorted(
            records_by_id.values(),
            key=lambda row: (row.connection_epoch, row.receive_ordinal),
        )
        parser = CoinbaseMessageParser(
            symbol_by_product_id={contract.provider_product_id: contract.provider_product_id}
        )
        operations: list[tuple[str, BookSourcePosition, Any]] = []
        restart_hashes: set[str] = set()
        invalidating_classes = {
            "collector_restart_gap",
            "sequence_gap",
            "out_of_order",
            "heartbeat_gap",
            "disconnect",
            "decode_error",
        }
        quality_rows = self.repository.list_session_quality_events(
            definition_id=definition_id,
            session_id=session_id,
        )
        quality_by_position: dict[tuple[int, int], list[Mapping[str, Any]]] = {}
        for quality in quality_rows:
            if str(quality["classification"]) not in invalidating_classes:
                continue
            key = (
                int(quality["connection_epoch"]),
                int(quality["receive_ordinal"]),
            )
            quality_by_position.setdefault(key, []).append(quality)
        for record in records:
            parsed = parser.parse_raw(
                record.raw_frame,
                received_at=record.received_at.isoformat(),
                raw_ref={"raw_record_id": record.raw_record_id},
            )
            frame_start = len(operations)
            boundaries = quality_by_position.pop(
                (record.connection_epoch, record.receive_ordinal), ()
            )
            for quality in boundaries:
                evidence = dict(quality.get("evidence") or {})
                event_ordinal = int(evidence.pop("event_ordinal", 0))
                quality_hash = evidence.pop("book_quality_evidence_hash", None)
                position = BookSourcePosition(
                    definition_id=definition_id,
                    session_id=session_id,
                    connection_epoch=record.connection_epoch,
                    provider_product_id=contract.provider_product_id,
                    provider_sequence_num=(
                        int(quality["sequence_after"])
                        if quality.get("sequence_after") is not None
                        else None
                    ),
                    receive_ordinal=record.receive_ordinal,
                    event_ordinal=event_ordinal,
                )
                if quality["classification"] == "collector_restart_gap":
                    gap = BookQualityEvidence(
                        classification="collector_restart_gap", reason=quality["reason"],
                        position=position, known_at=quality["known_at"],
                        raw_record_id=record.raw_record_id, invalidating=True, evidence=evidence,
                    )
                    digest = stream_quality_event_hash(
                        session_id=session_id, product_id=contract.provider_product_id,
                        channel="level2", receive_ordinal=record.receive_ordinal,
                        classification=gap.classification, reason=gap.reason,
                        sequence_before=quality["sequence_before"], sequence_after=quality["sequence_after"],
                        raw_record_id=record.raw_record_id, evidence=quality["evidence"],
                    )
                    if (
                        quality["raw_record_id"] != record.raw_record_id
                        or quality["evidence_hash"] != digest or quality["id"] != f"msq_{digest}"
                        or quality["detected_at"] != quality["known_at"]
                        or evidence.get("restart_recovery") is not True
                        or gap.evidence_hash != quality_hash
                    ):
                        raise RuntimeError("market_book_replay_invalid: restart gap evidence mismatch")
                    restart_hashes.add(quality_hash)
                operations.append(
                    (
                        "invalidate",
                        position,
                        {
                            "effective_at": quality["detected_at"],
                            "known_at": quality["known_at"],
                            "raw_record_id": str(
                                quality.get("raw_record_id") or record.raw_record_id
                            ),
                            "classification": str(quality["classification"]),
                            "reason": str(quality["reason"]),
                            "evidence": evidence,
                        },
                    )
                )
            for event in parsed:
                if event.event_kind not in {"market_l2_snapshot", "market_l2_update"}:
                    continue
                fact = translate_coinbase_l2_event(
                    event,
                    raw_record=record,
                    contract=contract,
                    accepted_at=record.received_at,
                )
                operations.append(("event", fact.position, fact))
            if boundaries:
                # A gap at the same position precedes the event. A terminal
                # disconnect or recovery gap has its own ordinal after it.
                operations[frame_start:] = sorted(
                    operations[frame_start:], key=lambda op: op[1].event_ordinal,
                )
        if any(row["classification"] == "collector_restart_gap"
               for group in quality_by_position.values() for row in group):
            raise RuntimeError("market_book_replay_invalid: restart gap has no raw record")

        def reduce_operations(
            reducer: Level2BookReconstructor,
            selected: Sequence[tuple[str, BookSourcePosition, Any]],
        ) -> tuple[
            list[str],
            list[str],
            dict[str, Any],
            dict[str, Any],
            list[Any],
            list[Any],
        ]:
            snapshot_ids: list[str] = []
            batch_ids: list[str] = []
            checkpoints: dict[str, Any] = {}
            opening_validity: dict[str, Any] = {}
            states: list[Any] = []
            closing_validity: list[Any] = []
            for kind, position, payload in selected:
                if kind == "invalidate":
                    result = reducer.invalidate_transport(
                        position=position,
                        **payload,
                    )
                else:
                    result = reducer.process(payload)
                if result.snapshot is not None:
                    snapshot_ids.append(result.snapshot.snapshot_id)
                if result.batch is not None:
                    batch_ids.append(result.batch.batch_id)
                if result.state is not None:
                    states.append(result.state)
                for checkpoint in result.checkpoints:
                    checkpoints[checkpoint.checkpoint_id] = checkpoint
                for validity in result.validity_versions:
                    if validity.revision == 1:
                        opening_validity[validity.interval_id] = validity
                    elif validity.closing_position is not None:
                        closing_validity.append(validity)
            return (
                snapshot_ids,
                batch_ids,
                checkpoints,
                opening_validity,
                states,
                closing_validity,
            )

        full = Level2BookReconstructor(
            series_id=int(definition["series_id"]),
            contract=contract,
            ordering_assurance=OrderingAssurance.PROVIDER_DELIVERY_GUARANTEED,
        )
        (
            snapshot_ids,
            batch_ids,
            replay_checkpoints,
            opening_validity,
            replay_states,
            closing_validity,
        ) = reduce_operations(full, operations)
        final_state_hash = full.current_state_hash
        reconciliation = self.repository.reconcile_book_replay(
            definition_id=definition_id,
            session_id=session_id,
            snapshot_ids=snapshot_ids,
            batch_ids=batch_ids,
            final_state_hash=final_state_hash,
            restart_closures=tuple(v for v in closing_validity if v.closing_quality_hash in restart_hashes),
        )

        persisted_checkpoints = self.repository.list_book_checkpoints(
            definition_id=definition_id, session_id=session_id
        )
        checkpoint_checks: list[dict[str, Any]] = []
        latest_checkpoint = None
        for row in persisted_checkpoints:
            checkpoint = replay_checkpoints.get(str(row["id"]))
            if checkpoint is None:
                raise RuntimeError(
                    "market_book_replay_invalid: persisted checkpoint was not reproduced"
                )
            path = store.local_path(str(row["object_key"]))
            rows = read_book_checkpoint_parquet(path, expected=row)
            digest = str(row["object_sha256"])
            if rows != checkpoint_canonical_rows(checkpoint):
                raise RuntimeError(
                    "market_book_replay_invalid: checkpoint typed levels differ"
                )
            checkpoint_checks.append(
                {
                    "checkpoint_id": checkpoint.checkpoint_id,
                    "object_sha256": digest,
                    "state_hash": checkpoint.state_hash,
                    "level_count": len(rows),
                }
            )
            latest_checkpoint = checkpoint

        checkpoint_delta_equal: Optional[bool] = None
        if latest_checkpoint is not None:
            validity = opening_validity.get(latest_checkpoint.validity_interval_id)
            if validity is None:
                raise RuntimeError(
                    "market_book_replay_invalid: checkpoint validity opening is missing"
                )
            resumed = Level2BookReconstructor.from_checkpoint(
                latest_checkpoint,
                contract=contract,
                validity=validity,
            )
            checkpoint_position = (
                latest_checkpoint.source_position.connection_epoch,
                latest_checkpoint.source_position.receive_ordinal,
                latest_checkpoint.source_position.event_ordinal,
            )
            deltas = [
                operation
                for operation in operations
                if (
                    operation[1].connection_epoch,
                    operation[1].receive_ordinal,
                    operation[1].event_ordinal,
                )
                > checkpoint_position
            ]
            reduce_operations(resumed, deltas)
            checkpoint_delta_equal = resumed.current_state_hash == final_state_hash
            if not checkpoint_delta_equal:
                raise RuntimeError(
                    "market_book_replay_invalid: checkpoint-plus-delta differs from full replay"
                )

        replay_bbo = ()
        replay_depth = ()
        persisted_bbo = ()
        persisted_depth = ()
        feature_equal: Optional[bool] = None
        if replay_states:
            valuation = MarketStateValuationContract(
                product_definition_version_id=str(
                    config.get("product_definition_version_id") or ""
                ),
                provider_size_unit=str(config.get("provider_size_unit") or ""),
                base_currency=str(config.get("base_currency") or ""),
                quote_currency=str(config.get("quote_currency") or ""),
                contract_size=config.get("contract_size"),
            )
            replay_bbo, replay_depth = derive_book_features(
                replay_states,
                contract=valuation,
                bbo_series_id=int(config["bbo_series_id"]),
                depth_series_id=int(config["depth_series_id"]),
                computed_at=datetime.now(UTC),
            )
            if replay_bbo:
                feature_start = replay_bbo[0].bucket_start
                feature_end = replay_bbo[-1].bucket_end
                read_known_at = datetime.now(UTC)
                persisted_bbo = self.repository.read_bbo_features(
                    series_id=int(config["bbo_series_id"]),
                    start=feature_start,
                    end=feature_end,
                    known_at=read_known_at,
                )
                persisted_depth = self.repository.read_depth_features(
                    series_id=int(config["depth_series_id"]),
                    start=feature_start,
                    end=feature_end,
                    known_at=read_known_at,
                )
                def equal_material(expected, persisted) -> bool:
                    return sorted(row.material_hash for row in expected) == sorted(
                        row.material_hash for row in persisted
                    )

                # Capture derives closed seconds only. If the terminal segment
                # finished before the last second closed, replaying later must
                # not invent that observation. Keep the full read interval and
                # compare every persisted row, including unexpected tail rows.
                if len(replay_bbo) == len(persisted_bbo) + 1:
                    tail = replay_bbo[-1]
                    if self._terminal_second_was_open(
                        definition_id=definition_id, session_id=session_id,
                        records=records, states=replay_states,
                        start=tail.bucket_start, end=tail.bucket_end,
                    ):
                        replay_bbo = replay_bbo[:-1]
                        replay_depth = tuple(
                            row for row in replay_depth if row.bucket_start != tail.bucket_start
                        )
                feature_equal = equal_material(replay_bbo, persisted_bbo) and equal_material(
                    replay_depth, persisted_depth
                )
                if not feature_equal:
                    raise RuntimeError(
                        "market_book_replay_invalid: persisted features differ from raw replay"
                    )
        execution_trade_records = ()
        if replay_states and config.get("trade_series_id") is not None:
            execution_trade_records = tuple(
                self.repository.read_trades(
                    series_id=int(config["trade_series_id"]),
                    start=min(row.effective_at for row in replay_states) - timedelta(seconds=2),
                    end=max(row.effective_at for row in replay_states) + timedelta(seconds=2),
                    known_at_lte=max(row.known_at for row in replay_states),
                )
            )
        fingerprint = _stable_hash(
            {
                "schema_version": "market.book_session_replay.v1",
                "raw_record_ids": [row.raw_record_id for row in records],
                "snapshot_ids": snapshot_ids,
                "batch_ids": batch_ids,
                "final_state_hash": final_state_hash,
                "checkpoint_checks": checkpoint_checks,
                "bbo_feature_hashes": sorted(row.material_hash for row in replay_bbo),
                "depth_feature_hashes": sorted(row.material_hash for row in replay_depth),
                "execution_trade_version_ids": [
                    row.version_id for row in execution_trade_records
                ],
                "execution_trade_material_hashes": [
                    row.fact.material_hash for row in execution_trade_records
                ],
                "transport_quality_hashes": sorted(
                    str(row["evidence_hash"])
                    for row in quality_rows
                    if str(row["classification"]) in invalidating_classes
                ),
            }
        )
        execution_book_tape = None
        if execution_instrument_id is not None:
            execution_book_tape = _build_execution_book_tape_from_replay(
                states=replay_states,
                closing_validity=closing_validity,
                instrument_id=execution_instrument_id,
                replay_fingerprint=fingerprint,
                trade_records=execution_trade_records,
            ).to_dict()
        result = {
            "schema_version": "market.book_session_replay.v1",
            "definition_id": definition_id,
            "session_id": session_id,
            "raw_manifest_ids": [str(row["id"]) for row in manifests],
            "raw_record_count": len(records),
            "snapshot_count": len(snapshot_ids),
            "mutation_batch_count": len(batch_ids),
            "final_state_hash": final_state_hash,
            "checkpoint_count": len(checkpoint_checks),
            "checkpoint_delta_equal": checkpoint_delta_equal,
            "transport_invalidation_count": sum(
                1
                for row in quality_rows
                if str(row["classification"]) in invalidating_classes
            ),
            "replay_fingerprint": fingerprint,
            "reconciliation": reconciliation,
            "features": {
                "bbo_count": len(replay_bbo),
                "depth_count": len(replay_depth),
                "persisted_equal": feature_equal,
            },
        }
        if execution_book_tape is not None:
            result["execution_book_tape"] = execution_book_tape
            result["execution_book_tape_bundle"] = ExecutionBookTapeBundle(
                schema_version=EXECUTION_BOOK_TAPE_BUNDLE_SCHEMA_VERSION,
                tapes=(ExecutionBookTape.from_dict(execution_book_tape),),
            ).to_dict()
        return result

    def reconcile_recent_trades(
        self, *, definition_id: str, limit: int = 100
    ) -> dict[str, Any]:
        """Compare one bounded REST window with stored IDs; never claim backfill."""

        bounded_limit = max(1, min(int(limit), 1000))
        definitions = self.repository.list_stream_definitions(
            definition_id=definition_id
        )
        if len(definitions) != 1:
            raise ValueError(
                f"market_stream_definition_unknown: definition_id={definition_id}"
            )
        definition = definitions[0]
        provider = get_provider("COINBASE", venue="COINBASE_DIRECT")
        payload = provider.fetch_recent_market_trades_proof(
            str(definition["provider_product_id"]),
            auth_mode=str(definition["auth_mode"]),
            limit=bounded_limit,
        )
        raw_trades = payload.get("trades")
        if not isinstance(raw_trades, Sequence) or isinstance(
            raw_trades, (str, bytes)
        ):
            raise RuntimeError(
                "market_recent_trade_reconciliation_invalid: Coinbase response lacks trades"
            )
        trade_ids = [
            str(row.get("trade_id") or "").strip()
            for row in raw_trades
            if isinstance(row, Mapping) and str(row.get("trade_id") or "").strip()
        ]
        overlap = self.repository.recent_trade_id_overlap(
            definition_id=definition_id,
            provider_trade_ids=trade_ids,
        )
        return {
            "schema_version": "market.recent_trade_reconciliation.v1",
            "definition_id": definition_id,
            "provider_product_id": overlap["provider_product_id"],
            "auth_mode": str(definition["auth_mode"]),
            "rest_limit": bounded_limit,
            "rest_trade_count": len(trade_ids),
            "rest_unique_trade_count": len(set(trade_ids)),
            "canonical_overlap_count": len(
                overlap["canonical_overlap_trade_ids"]
            ),
            "rest_only_trade_ids": overlap["rest_only_trade_ids"],
            "historical_completeness_claim": "none",
            "interpretation": (
                "bounded diagnostic only; REST-only IDs may have occurred after the latest capture"
            ),
        }


class _CaptureAnalyzer:
    """Coinbase market-structure analyzer owned by its projection adapters."""

    def __init__(self, claim: StreamClaim, *, primary_channel: str = "market_trades") -> None:
        self.claim = claim
        self.primary_channel = str(primary_channel)
        self.raw_count = 0
        self.raw_bytes = 0
        self.trade_events = 0
        self.snapshot_trades = 0
        self.update_trades = 0
        self.first_sequence: Optional[int] = None
        self.last_sequence: Optional[int] = None
        self.subscription_ack = False
        self.first_heartbeat_at: Optional[datetime] = None
        self.last_heartbeat_at: Optional[datetime] = None
        self.snapshot = False
        self.baseline_ready_ordinal: Optional[int] = None
        self.coverage_opening_ordinal: Optional[int] = None
        self.coverage_opening_effective_at: Optional[datetime] = None
        self.coverage_first_sequence_num: Optional[int] = None
        self.coverage_last_ordinal: Optional[int] = None
        self.coverage_last_effective_at: Optional[datetime] = None
        self.coverage_last_sequence_num: Optional[int] = None
        self.sequence_hashes: dict[int, str] = {}
        self.quality: list[dict[str, Any]] = []
        self.last_record: Optional[RawStreamRecord] = None

    def observe(
        self, record: RawStreamRecord, events: Sequence[CanonicalMarketEvent]
    ) -> None:
        self.raw_count += 1
        self.raw_bytes += len(record.raw_frame)
        self.last_record = record
        message_sequence: Optional[int] = None
        try:
            payload = json.loads(record.raw_frame)
            if isinstance(payload, Mapping) and isinstance(payload.get("sequence_num"), int):
                message_sequence = int(payload["sequence_num"])
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
        if message_sequence is not None:
            self.first_sequence = (
                message_sequence if self.first_sequence is None else self.first_sequence
            )
            self.last_sequence = max(message_sequence, self.last_sequence or message_sequence)
            prior_hash = self.sequence_hashes.get(message_sequence)
            if prior_hash is None:
                self.sequence_hashes[message_sequence] = record.raw_frame_sha256
                if len(self.sequence_hashes) > MAX_ANALYZER_SEQUENCE_HASHES:
                    self.sequence_hashes.pop(next(iter(self.sequence_hashes)))
            elif prior_hash != record.raw_frame_sha256:
                self._quality(
                    record,
                    classification="divergent_duplicate",
                    reason="same connection sequence carried different raw bytes",
                    invalidating=True,
                    sequence_before=message_sequence,
                    sequence_after=message_sequence,
                )
        for event in events:
            if event.event_kind == "provider_subscription_ack":
                subscriptions = json.dumps(dict(event.payload or {})).lower()
                if self.primary_channel in subscriptions:
                    self.subscription_ack = True
            elif event.event_kind == "provider_heartbeat":
                now = record.received_at
                self.first_heartbeat_at = self.first_heartbeat_at or now
                self.last_heartbeat_at = now
            elif event.event_kind == "provider_sequence_gap":
                status = str(event.payload.get("status") or "")
                classification = {
                    "gap": "sequence_gap",
                    "out_of_order": "out_of_order",
                    "duplicate": "duplicate",
                }.get(status, "sequence_gap")
                # A divergent duplicate is already classified from exact bytes.
                invalidating = classification in {"sequence_gap", "out_of_order"}
                self._quality(
                    record,
                    classification=classification,
                    reason=f"provider connection sequence status={status}",
                    invalidating=invalidating,
                    sequence_before=event.payload.get("previous_sequence_num"),
                    sequence_after=event.payload.get("current_sequence_num"),
                )
            elif event.event_kind == "provider_malformed_message":
                self._quality(
                    record,
                    classification="decode_error",
                    reason=str(event.payload.get("error") or "provider frame decode failed"),
                    invalidating=True,
                )
            elif event.event_kind == "market_trade":
                self.trade_events += 1
                delivery = str(event.payload.get("type") or "").lower()
                if delivery == "snapshot":
                    self.snapshot = True
                    self.snapshot_trades += 1
                elif delivery == "update":
                    self.update_trades += 1
            elif event.event_kind == "market_l2_snapshot":
                self.snapshot = True
        if self._baseline_ready(record.receive_ordinal) and self.baseline_ready_ordinal is None:
            self.baseline_ready_ordinal = record.receive_ordinal
        # Trade coverage is a connection-delivery assertion, not an assertion
        # that a trade occurred. Once subscription, heartbeat, and initial
        # snapshot evidence are all present, every subsequently received frame
        # advances the healthy interval. This is what makes an explicitly empty
        # bucket distinguishable from a missed or unhealthy stream.
        if self.baseline_ready_ordinal is not None:
            if self.coverage_opening_ordinal is None:
                self.coverage_opening_ordinal = record.receive_ordinal
                self.coverage_opening_effective_at = record.received_at
                self.coverage_first_sequence_num = message_sequence
            self.coverage_last_ordinal = record.receive_ordinal
            self.coverage_last_effective_at = record.received_at
            self.coverage_last_sequence_num = message_sequence

    def _baseline_ready(self, current_ordinal: int) -> bool:
        return bool(
            self.subscription_ack
            and self.first_heartbeat_at is not None
            and self.snapshot
            and (self.baseline_ready_ordinal is None or current_ordinal >= self.baseline_ready_ordinal)
        )

    def observe_idle(self, now: datetime) -> None:
        if (
            self.last_heartbeat_at is not None
            and (now - self.last_heartbeat_at).total_seconds() > 5
            and self.last_record is not None
            and not any(item["classification"] == "heartbeat_gap" for item in self.quality)
        ):
            self._quality(
                self.last_record,
                classification="heartbeat_gap",
                reason="no heartbeat received for more than five seconds",
                invalidating=True,
            )

    def unexpected_disconnect(self, now: datetime) -> None:
        if self.last_record is None:
            return
        self._quality(
            self.last_record,
            classification="disconnect",
            reason=f"stream ended before bounded deadline at {now.isoformat()}",
            invalidating=True,
        )

    def _quality(
        self,
        record: RawStreamRecord,
        *,
        classification: str,
        reason: str,
        invalidating: bool,
        sequence_before: Optional[int] = None,
        sequence_after: Optional[int] = None,
    ) -> None:
        material = {
            "classification": classification,
            "connection_epoch": record.connection_epoch,
            "receive_ordinal": record.receive_ordinal,
            "raw_record_id": record.raw_record_id,
            "sequence_before": sequence_before,
            "sequence_after": sequence_after,
        }
        if any(
            item.get("dedupe_hash") == _stable_hash(material) for item in self.quality
        ):
            return
        self.quality.append(
            {
                "dedupe_hash": _stable_hash(material),
                "connection_epoch": record.connection_epoch,
                "receive_ordinal": record.receive_ordinal,
                "channel": record.observed_channel,
                "classification": classification,
                "reason": reason,
                "detected_at": record.received_at,
                "raw_record_id": record.raw_record_id,
                "sequence_before": sequence_before,
                "sequence_after": sequence_after,
                "invalidating": invalidating,
                "evidence": {"raw_frame_sha256": record.raw_frame_sha256},
            }
        )

    def finalize(self) -> CaptureAnalysis:
        heartbeat_healthy = bool(
            self.first_heartbeat_at is not None
            and not any(item["classification"] == "heartbeat_gap" for item in self.quality)
        )
        return CaptureAnalysis(
            raw_record_count=self.raw_count,
            raw_bytes=self.raw_bytes,
            trade_event_count=self.trade_events,
            snapshot_trade_count=self.snapshot_trades,
            update_trade_count=self.update_trades,
            first_sequence_num=self.first_sequence,
            last_sequence_num=self.last_sequence,
            subscription_acknowledged=self.subscription_ack,
            heartbeat_healthy=heartbeat_healthy,
            snapshot_accepted=self.snapshot,
            coverage_opening_ordinal=self.coverage_opening_ordinal,
            coverage_opening_effective_at=self.coverage_opening_effective_at,
            coverage_first_sequence_num=self.coverage_first_sequence_num,
            coverage_last_ordinal=self.coverage_last_ordinal,
            coverage_last_effective_at=self.coverage_last_effective_at,
            coverage_last_sequence_num=self.coverage_last_sequence_num,
            quality_events=tuple(self.quality),
        )


market_structure_service = MarketStructureService()


__all__ = [
    "DEFAULT_SEGMENT_BYTES",
    "DEFAULT_SPOOL_BYTES",
    "DEFAULT_STORAGE_ROOT",
    "MarketStructureService",
    "MARKET_STRUCTURE_PAIRS",
    "market_structure_service",
]
