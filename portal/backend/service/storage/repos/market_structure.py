"""PostgreSQL authority for continuous stream evidence and projections."""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import uuid
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from itertools import islice
from typing import Any, Optional
from urllib.parse import quote

from sqlalchemy import text

from data_providers.streams.runtime import ContinuousStreamPolicy
from market_data.archive import (
    ArchiveObjectAcknowledgement,
    EncodedRawArchive,
    RAW_ARCHIVE_COMPRESSION,
    RAW_ARCHIVE_FORMAT,
    RAW_ARCHIVE_SCHEMA_VERSION,
)
from market_data.book_archive import (
    BOOK_CHECKPOINT_COMPRESSION,
    BOOK_CHECKPOINT_FORMAT,
    EncodedBookCheckpoint,
)
from market_data.book_segments import event_id as book_event_id
from market_data.canonical_adapters import (
    DERIVED_MARKET_STATE_SOURCE,
    canonicalize_basis_feature,
    canonicalize_bbo_feature,
    canonicalize_depth_feature,
    canonicalize_derivative_state_feature,
    canonicalize_l2_mutation_batch,
    canonicalize_l2_snapshot,
    canonicalize_market_trade,
    canonicalize_response_feature,
    canonicalize_trade_flow,
    canonicalize_trade_flow_feature,
    decode_basis_feature_record,
    decode_bbo_feature_record,
    decode_depth_feature_record,
    decode_derivative_state_feature_record,
    decode_response_feature_record,
    decode_trade_flow_feature_record,
    decode_market_trade_record,
    decode_trade_flow_record,
)
from market_data.contracts import TypedFeatureRecord
from market_data.canonical_storage import record_from_storage_row
from market_data.market_state import (
    APPROVED_DEPTH_BANDS_BPS,
    BasisFeatureFact,
    BboFeatureFact,
    DepthFeatureFact,
    DerivativeStateFeatureFact,
    ResponseFeatureFact,
    TradeFlowFeatureFact,
)
from market_data.order_book import (
    BOOK_CHECKPOINT_SCHEMA_VERSION,
    BOOK_RECONSTRUCTION_VERSION,
    L2_BOOK_FACT_VERSION,
    BookCheckpointFact,
    BookLifecycle,
    BookSourcePosition,
    BookValidityIntervalVersion,
    L2MutationBatchFact,
    L2SnapshotFact,
)
from market_data.stream_enrollment import BookDeliveryRelease
from market_data.structure import (
    MARKET_TRADE_FACT_VERSION,
    MarketSide,
    MarketTradeFact,
    MarketTradeRecord,
    ProductContract,
    RawStreamRecord,
    TradeCoverageIntervalVersion,
    TradeDeliveryKind,
    TradeFlowAggregateFact,
    TradeFlowAggregateRecord,
)
from market_data.stream_quality import normalize_stream_quality_classification

from ._shared import db
from .cold_history import cold_page_is_visible
from .fact_dependencies import _cold_enabled
from .market_data import market_data_repo
from .market_lifecycle import market_storage_lifecycle_repository
from .fact_storage import canonical_fact_storage_repository


class MarketStructureOwnershipError(RuntimeError):
    """Raised when a stale or expired stream worker tries to mutate state."""


class MarketTradeConflictError(RuntimeError):
    """Raised when one provider trade ID arrives with divergent material."""


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _json(value: Mapping[str, Any] | Sequence[Any] | None) -> str:
    return json.dumps(value if value is not None else {}, sort_keys=True, separators=(",", ":"), default=str)


def _stable_hash(value: Mapping[str, Any]) -> str:
    return hashlib.sha256(_json(value).encode("utf-8")).hexdigest()


def _session_event_material(
    *, session_id: str, event_ordinal: int, connection_epoch: int, event_type: str,
    occurred_at: datetime, reason: Optional[str], evidence: Optional[Mapping[str, Any]],
) -> dict[str, Any]:
    return {
        "schema_version": "market.stream_session_event.v1",
        "session_id": session_id,
        "event_ordinal": int(event_ordinal),
        "connection_epoch": int(connection_epoch),
        "event_type": str(event_type),
        "occurred_at": _utc(occurred_at).isoformat(),
        "reason": reason,
        "evidence": dict(evidence or {}),
    }


def verify_session_event_identity(row: Mapping[str, Any]) -> None:
    """Check a stored capture event against its original immutable evidence."""
    material = _session_event_material(
        session_id=row["session_id"], event_ordinal=row["event_ordinal"],
        connection_epoch=row["connection_epoch"], event_type=row["event_type"],
        occurred_at=row["occurred_at"], reason=row["reason"], evidence=row["evidence"],
    )
    digest = _stable_hash(material)
    if row["evidence_hash"] != digest or row["id"] != f"mse_{digest}":
        raise RuntimeError("market_book_replay_invalid: publication receipt mismatch")


def stream_quality_event_hash(
    *, session_id: str, product_id: str, channel: str, receive_ordinal: int,
    classification: str, reason: str, sequence_before: Optional[int],
    sequence_after: Optional[int], raw_record_id: Optional[str],
    evidence: Optional[Mapping[str, Any]],
) -> str:
    material = {
        "schema_version": "market.stream_quality_event.v1",
        "session_id": session_id,
        "product_id": product_id,
        "channel": channel,
        "receive_ordinal": int(receive_ordinal),
        "classification": classification,
        "reason": reason,
        "sequence_before": sequence_before,
        "sequence_after": sequence_after,
        "raw_record_id": raw_record_id,
        "evidence": dict(evidence or {}),
    }
    return _stable_hash(material)


def _token_hash(value: str) -> str:
    return hashlib.sha256(str(value).encode("utf-8")).hexdigest()


def _version_id(prefix: str, payload: Mapping[str, Any]) -> str:
    return f"{prefix}_{_stable_hash(payload)}"


def _instrument_mapping_parameters(
    *,
    primary_instrument_id: str,
    related_instrument_id: str,
    role: str,
    effective_from: datetime,
    mapping_reason: str,
    mapping_source: str,
) -> dict[str, Any]:
    effective = _utc(effective_from)
    material = {
        "schema_version": "market.instrument_role_mapping.v1",
        "primary_instrument_id": primary_instrument_id,
        "related_instrument_id": related_instrument_id,
        "role": role,
        "effective_from": effective.isoformat(),
        "mapping_reason": mapping_reason,
        "mapping_source": mapping_source,
    }
    return {
        "id": _version_id("mirm", material),
        "primary": primary_instrument_id,
        "related": related_instrument_id,
        "role": role,
        "reason": mapping_reason,
        "source": mapping_source,
        "effective": effective,
        "material_hash": _stable_hash(material),
        "provenance_hash": _stable_hash({"mapping_source": mapping_source}),
    }


def _book_observation_key(position: Mapping[str, Any]) -> str:
    return (
        f"{position['definition_id']}:{position['session_id']}:"
        f"{int(position['connection_epoch'])}:{int(position['receive_ordinal'])}:"
        f"{int(position['event_ordinal'])}"
    )


@dataclass(frozen=True)
class StreamClaim:
    definition_id: str
    definition_generation: int
    source_id: int
    series_id: int
    provider: str
    venue: str
    provider_product_id: str
    channels: tuple[str, ...]
    auth_mode: str
    contract_version: str
    max_spool_bytes: int
    max_segment_bytes: int
    config: Mapping[str, Any]
    owner_id: str
    lease_token: str
    lease_generation: int
    lease_expires_at: datetime
    session_id: str
    segmented_book: bool = False

    def public_dict(self) -> dict[str, Any]:
        return {
            "definition_id": self.definition_id,
            "definition_generation": self.definition_generation,
            "source_id": self.source_id,
            "series_id": self.series_id,
            "provider": self.provider,
            "venue": self.venue,
            "provider_product_id": self.provider_product_id,
            "channels": list(self.channels),
            "auth_mode": self.auth_mode,
            "contract_version": self.contract_version,
            "max_spool_bytes": self.max_spool_bytes,
            "max_segment_bytes": self.max_segment_bytes,
            "owner_id": self.owner_id,
            "lease_generation": self.lease_generation,
            "lease_expires_at": self.lease_expires_at.isoformat(),
            "session_id": self.session_id,
        }


@dataclass(frozen=True)
class ArchiveCommitResult:
    manifest_id: str
    inserted_manifest: bool
    inserted_mapping_count: int
    mapped_record_count: int


@dataclass(frozen=True)
class TradeIngestionOutcome:
    requested_count: int
    inserted_count: int
    noop_count: int
    max_commit_seq: int
    records: tuple[MarketTradeRecord, ...]


@dataclass(frozen=True)
class AggregateIngestionOutcome:
    inserted_count: int
    noop_count: int
    max_commit_seq: int
    records: tuple[TradeFlowAggregateRecord, ...]


@dataclass(frozen=True)
class BookIngestionOutcome:
    inserted_snapshot_count: int
    noop_snapshot_count: int
    inserted_batch_count: int
    noop_batch_count: int
    inserted_validity_count: int
    max_commit_seq: int

@dataclass(frozen=True)
class FeatureIngestionOutcome:
    inserted_count: int
    noop_count: int
    max_commit_seq: int
    material_hashes: tuple[str, ...]


def _retained_series_clock(session, release, config):
    """Require all six real series on the same product, even before the first decision."""
    from market_data.market_state import TRADE_FLOW_FEATURE_FACT_TYPE, TRADE_FLOW_FEATURE_FACT_VERSION
    from market_data.stream_enrollment import book_output_series
    from market_data.structure import MARKET_TRADE_FACT_TYPE

    flow = config.get("flow_feature_series_ids")
    if (not isinstance(flow, dict)
            or any(type(v) is not int or v <= 0 for v in (config.get("trade_series_id"), flow.get("1")))):
        raise ValueError("market_book_response_inputs_missing")
    declared = book_output_series(release.series_id, release.bbo_series_id, release.depth_series_id,
                                  release.response_feature_series_id)
    expected = {r["series_id"]: (r["fact_type"], r["schema_version"], r.get("timeframe_seconds"))
                for r in declared}
    expected[config["trade_series_id"]] = (MARKET_TRADE_FACT_TYPE, MARKET_TRADE_FACT_VERSION, None)
    expected[config["flow_feature_series_ids"]["1"]] = (
        TRADE_FLOW_FEATURE_FACT_TYPE, TRADE_FLOW_FEATURE_FACT_VERSION, 1)
    actual = session.execute(text("""
        SELECT id, fact_type, contract_version, timeframe_seconds, statement_timestamp()
        FROM market.series WHERE id=ANY(:series)
          AND instrument_id=(SELECT instrument_id FROM market.series WHERE id=:book)
    """), {"series": list(expected), "book": release.series_id}).all()
    if len(expected) != 6 or {r[0]: tuple(r[1:4]) for r in actual} != expected:
        raise ValueError("market_book_response_series_scope_mismatch")
    return actual[0][4].astimezone(UTC)


def _require_retained_handoff(session, release, config):
    from core.settings import get_settings
    from portal.backend.db.cold_history_models import _assert_hdd_placement
    from ..history_policy import _read

    # The collector knows the owner and shared group. Execution flags and
    # limits belong to the dedicated worker and are checked in that process.
    storage = get_settings().storage
    if storage.maintenance_owner != "dedicated" or storage.archive_shared_group_id is None:
        raise ValueError("market_book_retained_dedicated_worker_required")
    saved, _ = _read(session)
    if saved is None or not saved.movement_enabled:
        raise ValueError("market_book_retained_movement_required")
    _assert_hdd_placement(session, ("book_quote_decisions",), "market_book_quote_placement_required")
    _retained_series_clock(session, release, config)


# Share the previous fresh output ceiling (63 quote seconds and 62 two-sided
# flows). Keep the separate flow cap because each flow scans the input tape.
_MAX_FRESH_ROWS = 376
_QUOTE_ROWS_PER_SECOND = 1 + len(APPROVED_DEPTH_BANDS_BPS)


def _retained_response_bounds(states):
    """Keep the exact fresh extent and bound occupied UTC seconds, including open ones."""
    first = last = _utc(states[0].effective_at)
    seconds = set()
    for state in states:
        at = _utc(state.effective_at)
        seconds.add(at.replace(microsecond=0))
        if len(seconds) * _QUOTE_ROWS_PER_SECOND > _MAX_FRESH_ROWS:
            raise ValueError("book_response_limit: too many fresh quote seconds")
        first, last = min(first, at), max(last, at)
    return first, last, len(seconds) * _QUOTE_ROWS_PER_SECOND


def _retained_response_flows(flows, first, last):
    # Up to 62 eligible one-second buckets, each with at most two directions.
    eligible = [flow for flow in flows if flow.bucket_end > first
                and flow.bucket_start + timedelta(seconds=1) <= last]
    if len(eligible) > 62:
        raise ValueError("book_response_limit: too many eligible flow buckets")
    return eligible


def _quote_candidate_hash(bbo, depth, responses=()):
    """Bind clocks and provenance with the canonical hash in exact writer order."""
    rows = []
    for features, adapter in ((bbo, canonicalize_bbo_feature), (depth, canonicalize_depth_feature),
                              (responses, canonicalize_response_feature)):
        for feature in features:
            fact = adapter(feature, source=DERIVED_MARKET_STATE_SOURCE)
            rows.append((fact.fact_type, feature.series_id, fact.observation_time.isoformat(),
                         fact.observation_key, fact.row_hash))
    rows.sort()
    return _stable_hash({"rows": rows})


def _require_book_operational_rollup(
    session,
    *,
    series_id: int,
    phase: str,
) -> None:
    present = session.execute(
        text(
            "SELECT 1 FROM market.book_operational_rollups "
            "WHERE series_id = :series_id"
        ),
        {"series_id": int(series_id)},
    ).scalar_one_or_none()
    if present is None:
        raise RuntimeError(
            "market_book_operational_rollup_missing: existing canonical book "
            f"material has no seeded counters series_id={int(series_id)} "
            f"phase={phase}; run "
            "scripts/db/manual_migration_book_operational_rollups_v1.sql "
            "with writers stopped"
        )


def _increment_book_operational_rollup(
    session,
    *,
    series_id: int,
    snapshot_delta: int = 0,
    batch_delta: int = 0,
    mutation_delta: int = 0,
    fact_high_water_commit_seq: int = 0,
) -> None:
    counters = {
        "snapshot_delta": int(snapshot_delta),
        "batch_delta": int(batch_delta),
        "mutation_delta": int(mutation_delta),
        "fact_high_water": int(fact_high_water_commit_seq),
    }
    if any(value < 0 for value in counters.values()):
        raise ValueError(
            "market_book_operational_rollup_invalid: counter deltas and high-water "
            f"must be non-negative series_id={int(series_id)} counters={counters}"
        )
    updated = session.execute(
        text(
            """
            UPDATE market.book_operational_rollups
            SET snapshot_count = snapshot_count + :snapshot_delta,
                batch_count = batch_count + :batch_delta,
                mutation_count = mutation_count + :mutation_delta,
                fact_high_water_commit_seq = GREATEST(
                    fact_high_water_commit_seq,
                    :fact_high_water
                ),
                updated_at = now()
            WHERE series_id = :series_id
            RETURNING series_id
            """
        ),
        {"series_id": int(series_id), **counters},
    ).scalar_one_or_none()
    if updated is None:
        _require_book_operational_rollup(
            session,
            series_id=series_id,
            phase="counter_increment",
        )


def _advance_book_fact_rollup(
    session,
    *,
    series_id: int,
    expected_new_fact_count: int,
) -> None:
    high_water = session.execute(
        text(
            """
            SELECT fact_high_water_commit_seq
            FROM market.book_operational_rollups
            WHERE series_id = :series_id
            FOR UPDATE
            """
        ),
        {"series_id": int(series_id)},
    ).scalar_one_or_none()
    if high_water is None:
        _require_book_operational_rollup(
            session,
            series_id=series_id,
            phase="canonical_fact_fold",
        )
    folded = dict(fact_count=0, snapshot_count=0, batch_count=0, mutation_count=0, high_water=int(high_water))
    with canonical_fact_storage_repository.stream_rows_by_ids(session, text("""
        SELECT id FROM market.fact_versions
        WHERE series_id=:series_id AND market_commit_seq>:high_water AND payload_schema_id='market.l2_book.v1'
        ORDER BY market_commit_seq,id
    """), {"series_id": int(series_id), "high_water": int(high_water)}) as rows:
        for row in rows:
            payload = row["payload"]
            folded["fact_count"] += 1
            folded["snapshot_count"] += int(payload["event_type"] == "snapshot")
            folded["batch_count"] += int(payload["event_type"] == "update")
            if payload["event_type"] == "update":
                folded["mutation_count"] += int(payload["entry_count"])
            folded["high_water"] = max(folded["high_water"], row["market_commit_seq"])
    fact_count = int(folded["fact_count"])
    if fact_count != int(expected_new_fact_count):
        raise RuntimeError(
            "market_book_operational_rollup_stale: canonical L2 Fact suffix "
            "does not match the current fenced ingest "
            f"series_id={int(series_id)} expected_new_fact_count="
            f"{int(expected_new_fact_count)} actual_new_fact_count={fact_count}; "
            "stop writers and rerun "
            "scripts/db/manual_migration_book_operational_rollups_v1.sql"
        )
    snapshot_count = int(folded["snapshot_count"])
    batch_count = int(folded["batch_count"])
    if fact_count != snapshot_count + batch_count:
        raise RuntimeError(
            "market_book_operational_rollup_corrupt: unsupported canonical L2 "
            f"event type series_id={int(series_id)} fact_count={fact_count} "
            f"snapshot_count={snapshot_count} batch_count={batch_count}"
        )
    _increment_book_operational_rollup(
        session,
        series_id=series_id,
        snapshot_delta=snapshot_count,
        batch_delta=batch_count,
        mutation_delta=int(folded["mutation_count"]),
        fact_high_water_commit_seq=int(folded["high_water"]),
    )



def _book_source_id(position):
    return book_event_id(position["session_id"], position["connection_epoch"],
                         position["receive_ordinal"], position["event_ordinal"])


def _book_source_bindings(session, session_ids):
    """Select immutable managed owners, never the stream's present configuration."""
    from market_data.book_certification import unpack_book_contract
    from .book_segments import installed

    if not session_ids or not installed(session):
        return {}
    owners = session.execute(text("""
        SELECT b.session_id,b.definition_id,b.series_id,b.source_id,b.contract,
               src.identity_key,series.fact_type,series.contract_version
        FROM market.book_segment_sessions b
        LEFT JOIN market.sources src ON src.id=b.source_id
        LEFT JOIN market.series series ON series.id=b.series_id
        WHERE b.session_id=ANY(:sessions)
    """), {"sessions": list(session_ids)}).mappings()
    result = {}
    for owner in owners:
        contract = owner["contract"]
        if (owner["fact_type"] != "market.l2_book"
                or owner["contract_version"] != L2_BOOK_FACT_VERSION
                or contract["contract_version"] != L2_BOOK_FACT_VERSION
                or contract["definition_id"] != owner["definition_id"]
                or contract["series_id"] != owner["series_id"]):
            raise RuntimeError("market_feature_book_binding_mismatch")
        product, _ = unpack_book_contract(contract)
        result[owner["session_id"]] = owner, product
    return result


def _managed_book_sources(session, positions):
    """Resolve the batch once per immutable session, including repeated feature inputs."""
    groups = defaultdict(list)
    for position in positions:
        groups[position["session_id"]].append(position)
    result = {}
    for sid, (owner, product) in _book_source_bindings(session, groups).items():
        ids = {_book_source_id(p) for p in groups[sid]}
        rows = canonical_fact_storage_repository.read_rows_by_ids(session, sorted(ids))
        result[sid] = owner, product, rows
    return result


def _require_book_state_source(
    session,
    *,
    series_id: int,
    position: Mapping[str, Any],
    validity_interval_id: str,
    state_hash: str,
    feature: BboFeatureFact | DepthFeatureFact | ResponseFeatureFact | None = None,
    managed_sources=None,
) -> None:
    """Require a canonical archive-acknowledged snapshot or mutation state."""

    observation_key = _book_observation_key(position)
    def matches(row):
        evidence = row["provenance"].get("_qt_l2_evidence", {})
        return (isinstance(evidence, Mapping)
                and all(str(evidence.get(key)) == str(int(position[key]))
                        for key in ("connection_epoch", "receive_ordinal", "event_ordinal"))
                and row["payload"].get("validity_interval_id") == str(validity_interval_id)
                and row["payload"].get("after_state_hash") == str(state_hash))

    if managed_sources is None:
        managed_sources = _managed_book_sources(session, [position])
    if position["session_id"] in managed_sources:
        # The exact reader verifies the segment digest, directory, decision and
        # accepted position. A bound session must never fall back to legacy rows.
        owner, product, rows = managed_sources[position["session_id"]]
        row = rows[_book_source_id(position)]
        evidence = row["provenance"]["_qt_l2_evidence"]
        payload = row["payload"]
        if (feature is None or owner["series_id"] != series_id or row["series_id"] != series_id
                or row["source_id"] != owner["source_id"] or row["source_identity_key"] != owner["identity_key"]
                or row["payload_schema_id"] != L2_BOOK_FACT_VERSION or row["observation_key"] != observation_key
                or position["provider_product_id"] != product.provider_product_id
                or evidence != {**position, "raw_record_id": evidence["raw_record_id"]}
                or payload["product_definition_version_id"] != product.product_definition_version_id
                or payload["reconstruction_version"] != BOOK_RECONSTRUCTION_VERSION
                or not matches(row)):
            raise ValueError("market_feature_source_incomplete: managed book state mismatch")
        if isinstance(feature, ResponseFeatureFact):
            # The post state determines the response clock. Pre and trough may be earlier.
            time_matches = row["observation_time"] <= feature.effective_at and (
                position != feature.post_book_source_position.material()
                or row["observation_time"] == feature.effective_at)
        else:
            if (feature.provider_size_unit != product.provider_size_unit
                    or (isinstance(feature, BboFeatureFact)
                        and feature.product_definition_version_id != product.product_definition_version_id)):
                raise ValueError("market_feature_source_incomplete: managed book product mismatch")
            time_matches = row["observation_time"] == feature.source_effective_at
        if (not time_matches or row["known_at_method"] != "platform_acceptance"
                or row["observation_time_method"] != "provider_event_time_max"
                or not row["accepted_at"] <= row["known_at"] <= feature.known_at):
            raise ValueError("market_feature_source_incomplete: managed book clock mismatch")
        return

    with canonical_fact_storage_repository.stream_rows_by_ids(session, text("""
        SELECT id FROM market.fact_versions
        WHERE series_id=:series_id AND observation_key=:observation_key AND payload_schema_id='market.l2_book.v1'
        ORDER BY revision DESC,id
    """), {"series_id": int(series_id), "observation_key": observation_key}) as rows:
        for row in rows:
            if matches(row):
                return
    if _cold_enabled(session):
        cold = canonical_fact_storage_repository.cold_history(session)
        candidates = cold.key_candidate_ids(
            session, series_id=int(series_id), key=observation_key, max_candidates=1000,
        )
        for row in cold.read_by_ids(session, candidates).values():
            if (row["series_id"] != int(series_id) or row["observation_key"] != observation_key
                    or row["payload_schema_id"] != "market.l2_book.v1"):
                raise RuntimeError(f"market_book_cold_source_mismatch: fact_version_id={row['id']}")
            if matches(row):
                return
    raise ValueError("market_feature_source_incomplete: canonical acknowledged book state is missing")


def _require_material_source(
    session,
    *,
    series_id: int,
    material_hash: str,
) -> None:
    found = session.execute(
        text(
            "SELECT 1 FROM market.fact_versions "
            "WHERE series_id = :series_id AND material_hash = :material_hash LIMIT 1"
        ),
        {"series_id": int(series_id), "material_hash": str(material_hash)},
    ).scalar_one_or_none()
    if found is None and _cold_enabled(session):
        cold = canonical_fact_storage_repository.cold_history(session)
        candidates = cold.material_candidates(
            session, series_ids=[series_id], material_hashes=[material_hash], include_legacy=False,
        )
        if candidates:
            fact_id, claim = candidates[0]
            row = cold.read_by_ids(session, [fact_id])[fact_id]
            if row["series_id"] != series_id or row["material_hash"] != claim:
                raise RuntimeError(f"market_feature_cold_material_mismatch: fact_version_id={fact_id}")
            found = 1
    if found is None:
        raise ValueError("market_feature_source_incomplete: canonical source material is missing")


def _require_canonical_typed_material_source(
    session,
    *,
    series_id: int,
    evidence_key: str,
    material_hash: str,
) -> None:
    if not str(evidence_key).startswith("_qt_"):
        raise ValueError("market_feature_storage_invalid: unsafe evidence key")
    if not canonical_fact_storage_repository.material_witness_exists(
        session, series_ids=[series_id], evidence_key=evidence_key,
        material_hash=material_hash, include_canonical=False,
    ):
        raise ValueError(
            "market_feature_source_incomplete: canonical typed source material "
            "is missing"
        )


def _matched_provider_trade_ids(session, scope, trade_ids):
    """Find accepted provider trade identities in the exact stream series/source."""
    product = str(scope["provider_product_id"])
    series_id, source_id = int(scope["series_id"]), int(scope["source_id"])
    cold = None
    found = set()
    for offset in range(0, len(trade_ids), 256):
        requested = {f"{product}:{trade_id}": trade_id for trade_id in trade_ids[offset:offset+256]}
        hot = session.execute(text("""
            SELECT DISTINCT external_event_key FROM market.fact_versions
            WHERE series_id=:series AND source_id=:source AND fact_type='market.trade'
              AND external_event_group_key=:product AND observation_key=ANY(:keys)
              AND external_event_key=ANY(:trade_ids)
              AND observation_key=external_event_group_key || ':' || external_event_key
        """), {"series": series_id, "source": source_id, "product": product,
               "keys": list(requested), "trade_ids": list(requested.values())}).scalars()
        found.update(hot)
        remaining = [key for key, trade_id in requested.items() if trade_id not in found]
        if not remaining or not _cold_enabled(session):
            continue
        if cold is None:
            cold = canonical_fact_storage_repository.cold_history(session)
        claims = cold.key_candidates(session, series_id=series_id, keys=remaining, max_candidates=4096)
        for fact_id, row in cold.read_by_ids(session, list(claims)).items():
            observation_key = claims[fact_id]
            if (row["series_id"] != series_id or row["observation_key"] != observation_key
                    or row["fact_type"] != "market.trade"):
                raise RuntimeError(f"market_trade_cold_source_mismatch: fact_version_id={fact_id}")
            if (row["source_id"] == source_id and row["external_event_group_key"] == product
                    and row["external_event_key"] == requested[observation_key]):
                found.add(requested[observation_key])
    return found


def _trade_flow_archive_status(session, series_ids):
    if not series_ids:
        return [], {"state": "not_applicable"}
    if _cold_enabled(session) and session.scalar(text(f"""
        SELECT EXISTS (
            SELECT FROM market.cold_fact_page_series AS scope
            JOIN market.cold_fact_pages AS page ON page.id=scope.page_id
            WHERE scope.series_id=ANY(:series_ids) AND {cold_page_is_visible("page")}
        )
    """), {"series_ids": series_ids}):
        return [], {"state": "unavailable", "reason": "exact_lifetime_aggregate_requires_cold_history_scan"}
    aggregates = {}
    with canonical_fact_storage_repository.stream_rows_by_ids(session, text("""
        WITH latest AS (
            SELECT DISTINCT ON (series_id,observation_key) id
            FROM market.fact_versions WHERE series_id=ANY(:series_ids) AND fact_type='market.trade_flow'
            ORDER BY series_id,observation_key,revision DESC,market_commit_seq DESC
        ) SELECT id FROM latest ORDER BY id
    """), {"series_ids": list(series_ids)}) as rows:
        for row in rows:
            fact = decode_trade_flow_record(record_from_storage_row(row)).fact
            key = (row["series_id"], fact.interval_seconds)
            summary = aggregates.setdefault(key, dict(
                series_id=key[0], interval_seconds=key[1], bucket_count=0,
                complete_bucket_count=0, incomplete_bucket_count=0, latest_bucket_end=fact.bucket_end,
            ))
            summary["bucket_count"] += 1
            summary["complete_bucket_count"] += int(fact.aggregate_complete)
            summary["incomplete_bucket_count"] += int(not fact.aggregate_complete)
            summary["latest_bucket_end"] = max(summary["latest_bucket_end"], fact.bucket_end)
    rows = sorted(aggregates.values(), key=lambda row: (row["interval_seconds"], row["series_id"]))
    return rows, {"state": "complete"}

def _book_position_from_material(value: Mapping[str, Any]) -> BookSourcePosition:
    return BookSourcePosition(
        definition_id=str(value["definition_id"]),
        session_id=str(value["session_id"]),
        connection_epoch=int(value["connection_epoch"]),
        provider_product_id=str(value["provider_product_id"]),
        provider_sequence_num=(
            int(value["provider_sequence_num"])
            if value.get("provider_sequence_num") is not None
            else None
        ),
        receive_ordinal=int(value["receive_ordinal"]),
        event_ordinal=int(value["event_ordinal"]),
    )


class BookCertificationScope:
    """Bounded replay inputs under the existing maintenance transaction."""

    def __init__(self, session, *, day, version, store, publication=None):
        self.session, self.version, self.store = session, version, store
        self.reader = day is None
        self.pending = None
        if self.reader:
            return
        params = {"day": day, "v": version}
        target = ""
        if publication is not None:
            params.update(sid=publication.session_id, id=publication.manifest_id, delivery=publication.delivery)
            target = """AND s.manifest_id=:id AND s.session_id=:sid AND EXISTS (
                SELECT FROM market.book_segment_sessions b
                WHERE b.session_id=s.session_id AND b.contract->>'delivery'=:delivery)"""
        self.pending = session.scalar(text(f"""
            SELECT s.manifest_id FROM market.book_segments s
            WHERE s.storage_day=:day {target} AND NOT EXISTS (
                SELECT FROM market.book_segment_certificates c
                WHERE c.manifest_id=s.manifest_id AND c.verifier_version=:v AND c.digest=s.digest)
            ORDER BY s.session_id,s.connection_epoch,s.first_receive_ordinal LIMIT 1
        """), params)

    def load(self, manifest_id):
        from .book_segments import _raw_scope, committed_segment

        segment = committed_segment(self.session, manifest_id=manifest_id, store=self.store, reader=self.reader)
        raw, mapped = _raw_scope(self.session, segment, manifest_id)
        if any(raw[field] != getattr(segment, field) for field in (
                "connection_epoch", "first_receive_ordinal", "last_receive_ordinal")):
            raise RuntimeError("market_book_raw_scope_changed")
        return segment, raw, mapped

    def previous(self, segment):
        row = self.session.execute(text("""
            SELECT s.*, c.receipt FROM market.book_segments s
            LEFT JOIN market.book_segment_certificates c ON s.manifest_id=c.manifest_id
                AND c.digest=s.digest AND c.verifier_version=:v
            WHERE s.session_id=:sid AND (s.connection_epoch,s.first_receive_ordinal)<(:ep,:first)
            ORDER BY s.connection_epoch DESC,s.first_receive_ordinal DESC LIMIT 1
        """), {"sid": segment.session_id, "ep": segment.connection_epoch,
               "first": segment.first_receive_ordinal, "v": self.version}).mappings().one_or_none()
        if row is None:
            if segment.first_receive_ordinal != 1:
                raise RuntimeError("market_book_missing_prefix")
            return None
        if not row["receipt"] or row["receipt"]["digest"] != row["digest"]:
            raise RuntimeError("market_book_predecessor_uncertified")
        if row["connection_epoch"] == segment.connection_epoch:
            contiguous = not row["terminal"] and row["last_receive_ordinal"] + 1 == segment.first_receive_ordinal
        else:
            require_empty_book_epochs(
                self.session, session_id=segment.session_id, previous_epoch=row["connection_epoch"],
                current_epoch=segment.connection_epoch,
            )
            contiguous = row["terminal"] and segment.first_receive_ordinal == 1
        if not contiguous:
            raise RuntimeError("market_book_segment_discontinuity")
        return row["receipt"]

    def checkpoint(self, checkpoint_id):
        row = self.checkpoints([checkpoint_id])[checkpoint_id]
        opening = self.session.execute(text("""
            SELECT * FROM market.book_validity_interval_versions
            WHERE interval_id=:interval AND revision=1
        """), {"interval": row["validity_interval_id"]}).mappings().one()
        return row, opening

    def checkpoints(self, ids):
        if not ids:
            return {}
        rows = self.session.execute(text("""
            SELECT * FROM market.book_checkpoint_manifests WHERE id=ANY(:ids)
        """), {"ids": ids}).mappings()
        return {row["id"]: row for row in rows}

    def prior_segments(self, segment, *, first=1, sequence=None):
        predicate = "" if sequence is None else """
            AND (c.receipt->>'min_sequence')::bigint <= :seq
            AND (c.receipt->>'max_sequence')::bigint >= :seq"""
        rows = self.session.execute(text(f"""
            SELECT s.manifest_id FROM market.book_segments s
            JOIN market.book_segment_certificates c ON s.manifest_id=c.manifest_id
                AND s.digest=c.digest AND c.verifier_version=:v
            WHERE s.session_id=:sid AND s.connection_epoch=:ep
                AND s.last_receive_ordinal>=:start AND s.first_receive_ordinal<:stop
                {predicate} ORDER BY s.first_receive_ordinal
        """).execution_options(yield_per=4), {
            "sid": segment.session_id, "ep": segment.connection_epoch, "start": first,
            "stop": segment.first_receive_ordinal, "v": self.version, "seq": sequence,
        })
        try:
            for manifest_id in rows.scalars():
                yield self.load(manifest_id)
        finally:
            rows.close()

    def ordered_receipts(self, *, session_id, delivery=None):
        """Close the cursor before opening archives. Include a pinned predecessor as an anchor."""
        params = {"sid": session_id, "v": self.version}
        bounds = ""
        if delivery is not None:
            for comparison, key, manifest_id in (
                (">=", "anchor", delivery.previous_manifest_id), ("<=", "end_id", delivery.through_manifest_id),
            ):
                if manifest_id is not None:
                    params[key] = manifest_id
                    bounds += f"""
                        AND (s.connection_epoch,s.first_receive_ordinal) {comparison} (
                            SELECT connection_epoch,first_receive_ordinal FROM market.book_segments
                            WHERE session_id=:sid AND manifest_id=:{key})
                    """
        rows = self.session.execute(text(f"""
            SELECT s.manifest_id,s.digest,c.receipt
            FROM market.book_segments s
            LEFT JOIN market.book_segment_certificates c ON s.manifest_id=c.manifest_id
                AND s.digest=c.digest AND c.verifier_version=:v
            WHERE s.session_id=:sid {bounds} ORDER BY s.connection_epoch,s.first_receive_ordinal
        """).execution_options(yield_per=128), params)
        try:
            yield from rows
        finally:
            rows.close()

    def save(self, segment, receipt):
        self.session.execute(text("""
            INSERT INTO market.book_segment_certificates(manifest_id,verifier_version,digest,receipt)
            VALUES (:id,:v,:digest,CAST(:receipt AS jsonb)) ON CONFLICT DO NOTHING
        """), {"id": segment.manifest_id, "v": self.version, "digest": segment.digest,
               "receipt": json.dumps(receipt)})
        saved = self.session.scalar(text("""
            SELECT receipt FROM market.book_segment_certificates
            WHERE manifest_id=:id AND verifier_version=:v AND digest=:digest
        """), {"id": segment.manifest_id, "v": self.version, "digest": segment.digest})
        if saved != receipt:
            raise RuntimeError("market_book_certificate_conflict")


def _insert_book_validity(session, validity):
    return int(
        bool(
            session.execute(
                text(
                    """
                    INSERT INTO market.book_validity_interval_versions (
                        id, interval_id, revision, series_id, status,
                        ordering_assurance, reconstruction_version,
                        opening_snapshot_id, opening_session_id,
                        opening_connection_epoch, opening_sequence_num,
                        opening_receive_ordinal, opening_event_ordinal,
                        opening_effective_at, opening_known_at,
                        last_session_id, last_connection_epoch,
                        last_sequence_num, last_receive_ordinal,
                        last_event_ordinal, last_valid_effective_at,
                        last_state_hash, closing_session_id,
                        closing_connection_epoch, closing_sequence_num,
                        closing_receive_ordinal, closing_event_ordinal,
                        closing_effective_at, closing_quality_hash,
                        reason, known_at
                    ) VALUES (
                        :id, :interval_id, :revision, :series_id,
                        :status, :ordering_assurance,
                        :reconstruction_version, :opening_snapshot_id,
                        :opening_session_id, :opening_epoch,
                        :opening_sequence, :opening_receive,
                        :opening_event, :opening_effective,
                        :opening_known, :last_session_id, :last_epoch,
                        :last_sequence, :last_receive, :last_event,
                        :last_effective, :last_state_hash,
                        :closing_session_id, :closing_epoch,
                        :closing_sequence, :closing_receive,
                        :closing_event, :closing_effective,
                        :closing_quality_hash, :reason, :known_at
                    ) ON CONFLICT (id) DO NOTHING RETURNING id
                    """
                ),
                {
                    "id": validity.version_id,
                    "interval_id": validity.interval_id,
                    "revision": validity.revision,
                    "series_id": validity.series_id,
                    "status": validity.status.value,
                    "ordering_assurance": validity.ordering_assurance.value,
                    "reconstruction_version": BOOK_RECONSTRUCTION_VERSION,
                    "opening_snapshot_id": validity.opening_snapshot_id,
                    "opening_session_id": validity.opening_position.session_id,
                    "opening_epoch": validity.opening_position.connection_epoch,
                    "opening_sequence": validity.opening_position.provider_sequence_num,
                    "opening_receive": validity.opening_position.receive_ordinal,
                    "opening_event": validity.opening_position.event_ordinal,
                    "opening_effective": validity.opening_effective_at,
                    "opening_known": validity.opening_known_at,
                    "last_session_id": validity.last_valid_position.session_id,
                    "last_epoch": validity.last_valid_position.connection_epoch,
                    "last_sequence": validity.last_valid_position.provider_sequence_num,
                    "last_receive": validity.last_valid_position.receive_ordinal,
                    "last_event": validity.last_valid_position.event_ordinal,
                    "last_effective": validity.last_valid_effective_at,
                    "last_state_hash": validity.last_state_hash,
                    "closing_session_id": (
                        validity.closing_position.session_id
                        if validity.closing_position else None
                    ),
                    "closing_epoch": (
                        validity.closing_position.connection_epoch
                        if validity.closing_position else None
                    ),
                    "closing_sequence": (
                        validity.closing_position.provider_sequence_num
                        if validity.closing_position else None
                    ),
                    "closing_receive": (
                        validity.closing_position.receive_ordinal
                        if validity.closing_position else None
                    ),
                    "closing_event": (
                        validity.closing_position.event_ordinal
                        if validity.closing_position else None
                    ),
                    "closing_effective": validity.closing_effective_at,
                    "closing_quality_hash": validity.closing_quality_hash,
                    "reason": validity.reason,
                    "known_at": validity.known_at,
                },
            ).scalar_one_or_none()
        )
    )


_BOOK_INTERRUPTION = "book_session_interrupted"


def require_empty_book_epochs(session, *, session_id, previous_epoch, current_epoch):
    """An established but empty websocket can advance the connection counter."""
    if current_epoch <= previous_epoch:
        raise RuntimeError("market_book_epoch_reordered")
    if current_epoch == previous_epoch + 1:
        return
    evidence = session.scalar(text("""
        WITH boundaries AS (
            SELECT connection_epoch,
                min(event_ordinal) FILTER (WHERE event_type IN ('connected','reconnected')) AS opened,
                max(event_ordinal) FILTER (WHERE event_type='provider_disconnected'
                    AND evidence->>'raw_record_count'='0') AS closed
            FROM market.stream_session_events
            WHERE session_id=:sid AND connection_epoch>:prev AND connection_epoch<:next
            GROUP BY connection_epoch HAVING
                count(*) FILTER (WHERE event_type IN ('connected','reconnected'))=1 AND
                bool_and(event_type<>'provider_disconnected'
                         OR coalesce(evidence->>'raw_record_count','')='0')
        )
        SELECT count(*) FROM boundaries b WHERE opened<closed AND NOT EXISTS (
            SELECT FROM market.raw_archive_manifests r WHERE r.session_id=:sid
            AND r.connection_epoch=b.connection_epoch)
    """), {"sid": session_id, "prev": previous_epoch, "next": current_epoch})
    if evidence != current_epoch - previous_epoch - 1:
        raise RuntimeError("market_book_unproven_empty_epoch")


def _book_interruption(session, session_id):
    return session.execute(text("""
        SELECT id, evidence_hash, evidence, known_at FROM market.stream_session_events
        WHERE session_id=:sid AND event_type=:event
    """), {"sid": session_id, "event": _BOOK_INTERRUPTION}).mappings().one_or_none()


def interrupted_book_session(session, *, session_id, digest):
    marker = _book_interruption(session, session_id)
    return bool(marker and marker["evidence"]["digest"] == digest)


def _bind_quote_predecessor(session, pin):
    """Bind a closed source and its final retained result in the first pin transaction.

    The successor binding already fences new source appends. No legal decision
    can advance beyond a completed terminal cut with no carry or unseen marker.
    A concurrent incomplete result therefore blocks handoff, never needs waiting.
    """
    current, cut = pin["session"], pin["decision"]
    empty = {}
    while True:
        link = session.execute(text("""
            SELECT n.predecessor,b.session_id FROM market.book_segment_sessions n
            LEFT JOIN market.book_segment_sessions b ON b.session_id=n.predecessor
              AND (b.definition_id,b.series_id,b.source_id,b.contract)
                 =(n.definition_id,n.series_id,n.source_id,n.contract)
            WHERE n.session_id=:sid
        """), {"sid": current}).one()
        if link.predecessor is None:
            tail = None
            break
        current = link.session_id
        if not current or current in empty:
            raise RuntimeError("market_book_quote_binding_changed")
        tail = session.execute(text("""
            SELECT s.manifest_id,s.digest,s.terminal,c.receipt->>'prefix_hash' AS prefix
            FROM market.book_segments s
            LEFT JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id
              AND c.digest=s.digest AND c.verifier_version=:verifier
            WHERE s.session_id=:sid ORDER BY s.connection_epoch DESC,s.first_receive_ordinal DESC LIMIT 1
        """), {"sid": current, "verifier": pin["verifier"]}).one_or_none()
        marker = _book_interruption(session, current)
        if marker and (marker["evidence"]["digest"] != (tail.digest if tail else None)
                       or marker["known_at"] > datetime.fromisoformat(cut["source_cutoff"])):
            raise RuntimeError("market_book_quote_interruption_changed")
        if not marker and (not tail or not tail.terminal):
            raise RuntimeError("market_book_quote_predecessor_open")
        if tail:
            break
        # An authenticated empty interruption has no source or quote to deliver.
        # Follow its own binding so it cannot conceal an outstanding obligation.
        empty[current] = marker["evidence_hash"]

    if empty:
        pin["empty_sessions_hash"] = _stable_hash(empty)
    if tail is None:
        return
    last = session.execute(text("""
        SELECT p.ordinal,p.manifest_id,p.evidence AS pin,r.evidence AS result FROM market.book_quote_decisions p
        LEFT JOIN market.book_quote_decisions r ON r.session_id=p.session_id AND r.ordinal=p.ordinal
            AND r.completed AND r.manifest_id=p.manifest_id
        WHERE p.session_id=:sid AND NOT p.completed ORDER BY p.ordinal DESC LIMIT 1
    """), {"sid": current}).one_or_none()
    if not last or not last.result or last.pin["unfinished"] is not None:
        raise RuntimeError("market_book_quote_predecessor_incomplete")
    prior = last.pin["decision"]
    if (last.manifest_id != tail.manifest_id or last.result["input_hash"] != _stable_hash(last.pin)
            or last.pin["session"] != current or last.pin["ordinal"] != last.ordinal
            or last.pin["contract"] != pin["contract"] or last.pin["verifier"] != pin["verifier"]
            or prior["through_manifest_id"] != tail.manifest_id or prior["through_prefix_hash"] != tail.prefix
            or prior["interruption_hash"] != (marker["evidence_hash"] if marker else None)):
        raise RuntimeError("market_book_quote_predecessor_unresolved")
    if (cut["as_of_commit_seq"] < prior["as_of_commit_seq"] or any(
            datetime.fromisoformat(cut[key]) < datetime.fromisoformat(prior[key])
            for key in ("computed_at", "source_cutoff"))):
        raise ValueError("market_book_quote_continuity_invalid")
    pin["predecessor"] = dict(session=current, ordinal=last.ordinal)
    pin["prior"] = _stable_hash(last.result)


_STREAM_LEASE_SQL = """
    SELECT definitions.generation AS definition_generation,
           definitions.source_id AS definition_source_id,
           definitions.series_id AS definition_series_id,
           definitions.provider AS definition_provider,
           definitions.venue AS definition_venue,
           definitions.provider_product_id
               AS definition_provider_product_id,
           definitions.channels AS definition_channels,
           definitions.auth_mode AS definition_auth_mode,
           definitions.contract_version
               AS definition_contract_version,
           definitions.max_spool_bytes
               AS definition_max_spool_bytes,
           definitions.max_segment_bytes
               AS definition_max_segment_bytes,
           definitions.config AS definition_config,
           leases.*, leases.expires_at > clock_timestamp() AS lease_current
    FROM market.stream_definitions AS definitions
    JOIN market.stream_lease_state AS leases
      ON leases.definition_id = definitions.id
    WHERE definitions.id = :definition_id
"""


def _validate_stream_lease(
    row: Mapping[str, Any] | None, claim: StreamClaim,
) -> Mapping[str, Any]:
    if (
        row is None
        or int(row["definition_generation"]) != claim.definition_generation
        or int(row["definition_source_id"]) != claim.source_id
        or int(row["definition_series_id"]) != claim.series_id
        or str(row["definition_provider"]) != claim.provider
        or str(row["definition_venue"]) != claim.venue
        or str(row["definition_provider_product_id"])
        != claim.provider_product_id
        or tuple(str(value) for value in row["definition_channels"])
        != claim.channels
        or str(row["definition_auth_mode"]) != claim.auth_mode
        or str(row["definition_contract_version"])
        != claim.contract_version
        or int(row["definition_max_spool_bytes"]) != claim.max_spool_bytes
        or int(row["definition_max_segment_bytes"])
        != claim.max_segment_bytes
        or dict(row["definition_config"] or {}) != claim.config
        or str(row["owner_id"]) != claim.owner_id
        or str(row["token_hash"]) != _token_hash(claim.lease_token)
        or int(row["lease_generation"]) != claim.lease_generation
        or not bool(row["lease_current"])
    ):
        raise MarketStructureOwnershipError(
            "market_stream_ownership_lost: stale worker mutation rejected"
        )
    return row


class PostgresMarketStructureRepository:
    """One transactional authority for stream facts and projections."""

    def upsert_stream_definition(
        self,
        *,
        definition_id: str,
        source_id: int,
        series_id: int,
        provider: str,
        venue: str,
        provider_product_id: str,
        channels: Sequence[str],
        auth_mode: str,
        contract_version: str,
        max_spool_bytes: int,
        max_segment_bytes: int,
        enabled: Optional[bool] = None,
        config: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        normalized_channels = tuple(
            dict.fromkeys(
                str(channel).strip().lower()
                for channel in channels
                if str(channel).strip()
            )
        )
        if not normalized_channels or len(normalized_channels) > 16:
            raise ValueError(
                "market_stream_definition_invalid: one to sixteen channels are required"
            )
        invalid_channels = [
            channel
            for channel in normalized_channels
            if len(channel) > 64
            or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]*", channel)
        ]
        if invalid_channels:
            raise ValueError(
                "market_stream_definition_invalid: channels must use bounded "
                "lowercase identifiers"
            )
        normalized_auth = str(auth_mode or "").strip().lower()
        if normalized_auth not in {"public", "authenticated"}:
            raise ValueError("market_stream_definition_invalid: unsupported auth mode")
        spool_bytes = int(max_spool_bytes)
        segment_bytes = int(max_segment_bytes)
        if spool_bytes <= 0 or segment_bytes <= 0 or segment_bytes > spool_bytes:
            raise ValueError("market_stream_definition_invalid: invalid spool bounds")
        identity = {
            "schema_version": "market.stream_definition_identity.v1",
            "source_id": int(source_id),
            "series_id": int(series_id),
            "provider": str(provider).upper(),
            "venue": str(venue).upper(),
            "provider_product_id": str(provider_product_id),
            "channels": list(normalized_channels),
            "contract_version": str(contract_version),
        }
        identity_key = _stable_hash(identity)
        if "book_delivery_release" in (config or {}):
            raise ValueError("market_book_delivery_requires_fenced_handoff")
        insert_enabled = bool(enabled) if enabled is not None else False
        material = {
            "auth_mode": normalized_auth,
            "max_spool_bytes": spool_bytes,
            "max_segment_bytes": segment_bytes,
            "enabled": insert_enabled,
            "config": dict(config or {}),
        }
        with db.session() as session:
            series_contract_version = session.execute(
                text(
                    """
                    SELECT contract_version
                    FROM market.series
                    WHERE id = :series_id
                    FOR SHARE
                    """
                ),
                {"series_id": int(series_id)},
            ).scalar_one_or_none()
            if series_contract_version is None:
                raise ValueError(
                    "market_stream_definition_invalid: unknown "
                    f"series_id={int(series_id)}"
                )
            if str(series_contract_version) != str(contract_version):
                raise ValueError(
                    "market_stream_definition_invalid: contract_version "
                    "disagrees with series "
                    f"series_id={int(series_id)} "
                    f"series_contract_version={series_contract_version} "
                    f"definition_contract_version={contract_version}"
                )
            existing = session.execute(
                text(
                    """
                    SELECT * FROM market.stream_definitions
                    WHERE identity_key = :identity_key
                    FOR UPDATE
                    """
                ),
                {"identity_key": identity_key},
            ).mappings().first()
            if existing is None:
                session.execute(
                    text(
                        """
                        INSERT INTO market.stream_definitions (
                            id, identity_key, source_id, series_id, provider, venue,
                            provider_product_id, channels, auth_mode, contract_version,
                            enabled, max_spool_bytes,
                            max_segment_bytes, generation, desired_state, config
                        ) VALUES (
                            :id, :identity_key, :source_id, :series_id, :provider,
                            :venue, :product_id, CAST(:channels AS jsonb), :auth_mode,
                            :contract_version, :enabled,
                            :max_spool_bytes, :max_segment_bytes, 1, :desired_state,
                            CAST(:config AS jsonb)
                        )
                        """
                    ),
                    {
                        "id": str(definition_id),
                        "identity_key": identity_key,
                        "source_id": int(source_id),
                        "series_id": int(series_id),
                        "provider": str(provider).upper(),
                        "venue": str(venue).upper(),
                        "product_id": str(provider_product_id),
                        "channels": _json(list(normalized_channels)),
                        "auth_mode": normalized_auth,
                        "contract_version": str(contract_version),
                        "enabled": insert_enabled,
                        "max_spool_bytes": spool_bytes,
                        "max_segment_bytes": segment_bytes,
                        "desired_state": "running" if insert_enabled else "stopped",
                        "config": _json(config),
                    },
                )
            else:
                next_config = dict(config or {})
                existing_config = dict(existing["config"] or {})
                for operational_key in ("runtime_policy",):
                    if (
                        operational_key in existing_config
                        and operational_key not in next_config
                    ):
                        next_config[operational_key] = existing_config[operational_key]
                if "book_delivery_release" in existing_config:
                    # Re-applying the same base enrollment may not undo an
                    # approved session transition or silently change its terms.
                    release = BookDeliveryRelease(**existing_config["book_delivery_release"])
                    next_config = release.successor_config(next_config)
                    if next_config != existing_config:
                        raise ValueError("market_book_managed_enrollment_changed")
                prior_slots = (existing_config.get("runtime_policy") or {}).get(
                    "max_inflight_segments", ContinuousStreamPolicy.max_inflight_segments
                )
                next_slots = (next_config.get("runtime_policy") or {}).get(
                    "max_inflight_segments", ContinuousStreamPolicy.max_inflight_segments
                )
                if prior_slots != next_slots:
                    # The definition row also serializes claims/lifecycle changes.
                    # Never fence a live finalizer merely to resize its queue.
                    active_lease = session.execute(text(
                        "SELECT 1 FROM market.stream_lease_state "
                        "WHERE definition_id=:id AND expires_at>clock_timestamp()"
                    ), {"id": existing["id"]}).first()
                    if existing["desired_state"] == "running" or active_lease is not None:
                        raise RuntimeError(
                            "market_stream_buffer_change_requires_stopped_owner: "
                            f"definition_id={existing['id']}; stop or pause and wait for drain"
                        )
                # Enrollment owns initial state and reviewed configuration.
                # Once installed, audited lifecycle actions are the only
                # authority allowed to start, stop, pause, or resume a stream.
                next_enabled = bool(existing["enabled"])
                material = {
                    **material,
                    "enabled": next_enabled,
                    "config": next_config,
                }
                existing_material = {
                    "auth_mode": existing["auth_mode"],
                    "max_spool_bytes": int(existing["max_spool_bytes"]),
                    "max_segment_bytes": int(existing["max_segment_bytes"]),
                    "enabled": bool(existing["enabled"]),
                    "config": dict(existing["config"] or {}),
                }
                generation = int(existing["generation"]) + (existing_material != material)
                session.execute(
                    text(
                        """
                        UPDATE market.stream_definitions
                        SET auth_mode = :auth_mode, enabled = :enabled,
                            max_spool_bytes = :max_spool_bytes,
                            max_segment_bytes = :max_segment_bytes,
                            generation = :generation, config = CAST(:config AS jsonb),
                            updated_at = now()
                        WHERE id = :id
                        """
                    ),
                    {
                        "id": str(existing["id"]),
                        "auth_mode": normalized_auth,
                        "enabled": next_enabled,
                        "max_spool_bytes": spool_bytes,
                        "max_segment_bytes": segment_bytes,
                        "generation": generation,
                        "config": _json(next_config),
                    },
                )
            if str(contract_version) == L2_BOOK_FACT_VERSION:
                _require_book_operational_rollup(
                    session,
                    series_id=series_id,
                    phase=(
                        "stream_definition_create"
                        if existing is None
                        else "stream_definition_update"
                    ),
                )
            row = session.execute(
                text("SELECT * FROM market.stream_definitions WHERE identity_key = :identity_key"),
                {"identity_key": identity_key},
            ).mappings().one()
        return dict(row)

    def list_stream_definitions(
        self, *, definition_id: Optional[str] = None
    ) -> list[dict[str, Any]]:
        predicate = "WHERE definitions.id = :definition_id" if definition_id else ""
        with db.session() as session:
            rows = session.execute(
                text(
                    f"""
                    SELECT definitions.*, series.instrument_id,
                           series.fact_type AS series_fact_type,
                           series.timeframe_seconds,
                           sources.source_kind,
                           sources.adapter_version,
                           instruments.symbol AS instrument_symbol,
                           instruments.instrument_type AS instrument_type,
                           leases.owner_id, leases.lease_generation,
                           leases.heartbeat_at, leases.expires_at,
                           CASE WHEN leases.expires_at > now() THEN true ELSE false END AS lease_current
                    FROM market.stream_definitions AS definitions
                    JOIN market.series AS series ON series.id = definitions.series_id
                    JOIN market.sources AS sources ON sources.id = definitions.source_id
                    JOIN portal_instruments AS instruments
                      ON instruments.id = series.instrument_id
                    LEFT JOIN market.stream_lease_state AS leases
                      ON leases.definition_id = definitions.id
                    {predicate}
                    ORDER BY definitions.id
                    """
                ),
                {"definition_id": definition_id} if definition_id else {},
            ).mappings().all()
        return [dict(row) for row in rows]

    def record_automatic_warning(
        self,
        *,
        request_id: str,
        definition_id: str,
        owner_id: str,
        reason: str,
        policy_hash: str,
        evidence: Mapping[str, Any],
    ) -> None:
        """Retain the first immutable sample for this stream/policy/reason window."""
        intent = {
            "scope_type": "stream",
            "scope_id": definition_id,
            "event_type": "warning",
            "severity": "warning",
            "reason": reason,
            "policy_hash": policy_hash,
        }

        def already_sampled() -> bool:
            with db.session() as session:
                stored = session.execute(
                    text("""
                        SELECT scope_type, scope_id, event_type, severity, actor_id,
                               reason, policy_hash
                        FROM market.collector_safety_events WHERE request_id = :request_id
                    """),
                    {"request_id": request_id},
                ).mappings().first()
            return (
                stored is not None
                and str(stored["actor_id"]).startswith("supervisor:")
                and all(stored[key] == value for key, value in intent.items())
            )

        if already_sampled():
            return
        try:
            self.record_safety_event(
                request_id=request_id, actor_id=f"supervisor:{owner_id}",
                evidence=evidence, **intent,
            )
        except ValueError as exc:
            # A concurrent supervisor may have recorded the first sample.
            # Every unrelated conflict still fails the strict request contract.
            if str(exc) != "collector_safety_request_conflict" or not already_sampled():
                raise

    def record_safety_event(
        self,
        *,
        request_id: str,
        scope_type: str,
        scope_id: str,
        event_type: str,
        severity: str,
        actor_id: str,
        reason: str,
        policy_hash: str,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Append idempotent safety evidence and update the persistent latch."""

        request = str(request_id or "").strip()
        scope = str(scope_type or "").strip().lower()
        scoped_id = str(scope_id or "").strip()
        event = str(event_type or "").strip().lower()
        level = str(severity or "").strip().lower()
        actor = str(actor_id or "").strip()
        explanation = str(reason or "").strip()
        policy = str(policy_hash or "").strip()
        if not all((request, scoped_id, actor, explanation, policy)):
            raise ValueError("collector_safety_event_invalid: required field is empty")
        if scope not in {"global", "fleet", "stream"}:
            raise ValueError("collector_safety_event_invalid: unsupported scope")
        if event not in {"warning", "halted", "acknowledged"}:
            raise ValueError("collector_safety_event_invalid: unsupported event type")
        if level not in {"warning", "critical", "operator"}:
            raise ValueError("collector_safety_event_invalid: unsupported severity")
        occurred_at = datetime.now(UTC)
        evidence_payload = dict(evidence or {})
        evidence_hash = _stable_hash(evidence_payload)
        event_id = _version_id(
            "cse",
            {
                "schema_version": "market.collector_safety_event.v1",
                "request_id": request,
                "scope_type": scope,
                "scope_id": scoped_id,
                "event_type": event,
                "severity": level,
                "actor_id": actor,
                "reason": explanation,
                "policy_hash": policy,
                "evidence_hash": evidence_hash,
            },
        )
        with db.session() as session:
            inserted = session.execute(
                text(
                    """
                    INSERT INTO market.collector_safety_events (
                        id, request_id, scope_type, scope_id, event_type,
                        severity, occurred_at, actor_id, reason, policy_hash,
                        evidence_hash, evidence
                    ) VALUES (
                        :id, :request_id, :scope_type, :scope_id, :event_type,
                        :severity, :occurred_at, :actor_id, :reason, :policy_hash,
                        :evidence_hash, CAST(:evidence AS jsonb)
                    ) ON CONFLICT (request_id) DO NOTHING
                    RETURNING *
                    """
                ),
                {
                    "id": event_id,
                    "request_id": request,
                    "scope_type": scope,
                    "scope_id": scoped_id,
                    "event_type": event,
                    "severity": level,
                    "occurred_at": occurred_at,
                    "actor_id": actor,
                    "reason": explanation,
                    "policy_hash": policy,
                    "evidence_hash": evidence_hash,
                    "evidence": _json(evidence_payload),
                },
            ).mappings().one_or_none()
            # Only a newly appended event owns a state transition. A replay
            # still checks the original intent but cannot overwrite a later halt.
            stored = inserted if inserted is not None else session.execute(
                text(
                    """
                    SELECT * FROM market.collector_safety_events
                    WHERE request_id = :request_id
                    """
                ),
                {"request_id": request},
            ).mappings().one()
            stored_identity = {
                "scope_type": str(stored["scope_type"]),
                "scope_id": str(stored["scope_id"]),
                "event_type": str(stored["event_type"]),
                "severity": str(stored["severity"]),
                "actor_id": str(stored["actor_id"]),
                "reason": str(stored["reason"]),
                "policy_hash": str(stored["policy_hash"]),
                "evidence_hash": str(stored["evidence_hash"]),
            }
            requested_identity = {
                "scope_type": scope,
                "scope_id": scoped_id,
                "event_type": event,
                "severity": level,
                "actor_id": actor,
                "reason": explanation,
                "policy_hash": policy,
                "evidence_hash": evidence_hash,
            }
            if stored_identity != requested_identity:
                raise ValueError("collector_safety_request_conflict")
            if inserted is not None and event in {"halted", "acknowledged"}:
                active = event == "halted"
                if not active and "halt_event_id" in evidence_payload:
                    # Serialize a targeted acknowledgement with replacement halts.
                    current_halt = session.scalar(
                        text("""
                            SELECT halt_event_id FROM market.collector_safety_state
                            WHERE scope_type = :scope AND scope_id = :scope_id
                            FOR UPDATE
                        """),
                        {"scope": scope, "scope_id": scoped_id},
                    )
                    if current_halt is None or current_halt != evidence_payload["halt_event_id"]:
                        raise ValueError(f"collector_safety_halt_mismatch: scope={scope}:{scoped_id}")
                session.execute(
                    text(
                        """
                        INSERT INTO market.collector_safety_state (
                            scope_type, scope_id, active, halt_event_id,
                            acknowledged_event_id, reason, updated_at
                        ) VALUES (
                            :scope_type, :scope_id, :active, :halt_event_id,
                            :acknowledged_event_id, :reason, :updated_at
                        ) ON CONFLICT (scope_type, scope_id) DO UPDATE
                        SET active = EXCLUDED.active,
                            halt_event_id = CASE
                                WHEN EXCLUDED.active THEN EXCLUDED.halt_event_id
                                ELSE market.collector_safety_state.halt_event_id
                            END,
                            acknowledged_event_id = CASE
                                WHEN EXCLUDED.active THEN NULL
                                ELSE EXCLUDED.acknowledged_event_id
                            END,
                            reason = EXCLUDED.reason,
                            updated_at = EXCLUDED.updated_at
                        """
                    ),
                    {
                        "scope_type": scope,
                        "scope_id": scoped_id,
                        "active": active,
                        "halt_event_id": str(stored["id"]) if active else None,
                        "acknowledged_event_id": (
                            None if active else str(stored["id"])
                        ),
                        "reason": explanation,
                        "updated_at": occurred_at,
                    },
                )
            result = session.execute(
                text(
                    """
                    SELECT events.*, states.active
                    FROM market.collector_safety_events AS events
                    LEFT JOIN market.collector_safety_state AS states
                      ON states.scope_type = events.scope_type
                     AND states.scope_id = events.scope_id
                    WHERE events.request_id = :request_id
                    """
                ),
                {"request_id": request},
            ).mappings().one()
        return dict(result)

    def active_safety_halts(
        self,
        *,
        fleet_id: Optional[str] = None,
        definition_id: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        with db.session() as session:
            return self._active_safety_halts(session, fleet_id=fleet_id, definition_id=definition_id)

    @staticmethod
    def _active_safety_halts(session, *, fleet_id, definition_id):
        scopes: list[tuple[str, str]] = [("global", "*")]
        if fleet_id:
            scopes.append(("fleet", str(fleet_id)))
        if definition_id:
            scopes.append(("stream", str(definition_id)))
        clauses = " OR ".join(
            f"(scope_type = :scope_type_{index} AND scope_id = :scope_id_{index})"
            for index in range(len(scopes))
        )
        params: dict[str, Any] = {}
        for index, (scope, scoped_id) in enumerate(scopes):
            params[f"scope_type_{index}"] = scope
            params[f"scope_id_{index}"] = scoped_id
        rows = session.execute(text(f"""
            SELECT * FROM market.collector_safety_state
            WHERE active AND ({clauses})
            ORDER BY scope_type, scope_id
        """), params).mappings()
        return [dict(row) for row in rows]

    def list_safety_events(self, *, limit: int = 100) -> list[dict[str, Any]]:
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT events.*, states.active
                    FROM market.collector_safety_events AS events
                    LEFT JOIN market.collector_safety_state AS states
                      ON states.scope_type = events.scope_type
                     AND states.scope_id = events.scope_id
                    ORDER BY events.occurred_at DESC, events.id DESC
                    LIMIT :limit
                    """
                ),
                {"limit": max(1, min(int(limit), 1000))},
            ).mappings().all()
        return [dict(row) for row in rows]

    def stream_storage_growth(self, *, definition_id: str) -> dict[str, Any]:
        """Derive recent canonical archive growth without operator estimates."""

        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT COALESCE(sum(byte_count), 0)::bigint AS byte_count,
                           min(acknowledged_at) AS first_at,
                           max(acknowledged_at) AS last_at,
                           now() AS observed_at
                    FROM market.raw_archive_manifests
                    WHERE definition_id = :definition_id
                      AND acknowledged_at >= now() - interval '24 hours'
                    """
                ),
                {"definition_id": str(definition_id)},
            ).mappings().one()
        byte_count = int(row["byte_count"])
        first_at = row["first_at"]
        observed_at = row["observed_at"]
        window_seconds = (
            max((_utc(observed_at) - _utc(first_at)).total_seconds(), 1.0)
            if first_at is not None
            else 0.0
        )
        bytes_per_hour = (
            byte_count * 3600.0 / window_seconds if window_seconds > 0 else 0.0
        )
        return {
            "schema_version": "market.stream_storage_growth.v1",
            "definition_id": str(definition_id),
            "byte_count": byte_count,
            "window_seconds": window_seconds,
            "bytes_per_hour": bytes_per_hour,
            "first_at": first_at,
            "last_at": row["last_at"],
            "observed_at": observed_at,
        }

    def _require_book_safety(self, session, definition_id, config):
        fleet_id = str(config.get("fleet_id") or "").strip()
        if not fleet_id:
            raise ValueError("collector_qualification_invalid: fleet_id is absent")
        if self._active_safety_halts(session, fleet_id=fleet_id, definition_id=definition_id):
            raise MarketStructureOwnershipError(f"market_book_handoff_safety_halt: definition_id={definition_id}")

    def check_book_handoff(self, release, config, *, current_owner=None):
        """Reject a halted stream or unsupported inputs before closing transport."""
        from .book_segments import require_directory_placement
        from .cold_history import cold_layout_active

        with db.session() as session:
            self._require_book_safety(session, release.definition_id, config)
            # A spool recovery can reuse the session, owner and even the
            # generation after a released lease. Only a live claim subscribes.
            if current_owner is not None and not session.scalar(text("""
                SELECT EXISTS (
                    SELECT FROM market.stream_session_events e
                    JOIN market.stream_lease_state l USING (definition_id, owner_id, lease_generation)
                    WHERE e.session_id=:sid AND e.definition_id=:did AND e.owner_id=:owner
                      AND e.lease_generation=:generation AND e.event_type='subscription_sent'
                      AND l.claimed_at<=e.occurred_at AND l.expires_at>statement_timestamp()
                )
            """), {"sid": release.session_id, "did": release.definition_id,
                   "owner": current_owner, "generation": release.lease_generation}):
                raise RuntimeError("book_handoff_session_mismatch")
            if not cold_layout_active(session):
                raise RuntimeError("market_book_handoff_requires_authoritative_cold")
            require_directory_placement(session)
            if release.delivery == "retained":
                _require_retained_handoff(session, release, config)

    def handoff_closed_book(self, claim, *, completion_id, spool_root, lease_seconds, release):
        """One quiesced, reconciled predecessor. No background or automatic enrollment.

        The caller owns the stopped transport and its entire spool root. A terminal
        completion is immutable and already pins the old session, epoch, generation,
        manifest, source position and actual publication high water.
        """
        from pathlib import Path
        from market_data.archive import discover_spool_segments
        if (not isinstance(release, BookDeliveryRelease) or not release.releases(claim)
                or not Path(spool_root).is_dir()):
            raise ValueError("book_handoff_predecessor_required")
        successor_config = release.successor_config(claim.config)
        with db.session() as session:
            from .cold_history import cold_layout_active
            if not cold_layout_active(session):
                raise RuntimeError("market_book_handoff_requires_authoritative_cold")
            # Same definition-before-lease lock order as ordinary claims.
            row = session.execute(text("""
                SELECT enabled, desired_state, control_generation FROM market.stream_definitions
                WHERE id=:d FOR UPDATE
            """), {"d": claim.definition_id}).one()
            if tuple(row) != (True, "running", release.control_generation):
                raise MarketStructureOwnershipError("market_book_handoff_control_changed")
            self._require_fence(session, claim, raw_mapping_access=True)
            session.execute(text("SELECT pg_advisory_xact_lock(:series)"), {"series": claim.series_id})
            if discover_spool_segments(spool_root, definition_id=claim.definition_id):
                raise RuntimeError("book_handoff_pending_spool")
            valid = session.scalar(text("""
                SELECT EXISTS (
                    SELECT FROM market.stream_session_events e
                    JOIN market.raw_archive_manifests m ON m.id=e.evidence->>'manifest_id'
                        AND (m.session_id,m.definition_id,m.connection_epoch)=
                            (e.session_id,e.definition_id,e.connection_epoch)
                    WHERE e.definition_id=:d AND e.session_id=:sid AND e.owner_id=:owner
                        AND e.lease_generation=:generation AND e.id=:eid
                        AND e.event_type='book_segment_canonicalized'
                        AND e.evidence @> '{"terminal": true}'::jsonb
                        AND e.evidence ? 'book_ingest_commit_seq'
                        AND m.record_count=(e.evidence->>'record_count')::bigint
                        AND NOT EXISTS (
                            SELECT FROM market.stream_session_events tail WHERE tail.session_id=e.session_id
                            AND tail.event_ordinal>e.event_ordinal AND tail.event_type='book_segment_canonicalized')
                        AND NOT EXISTS (
                            SELECT FROM market.raw_archive_manifests a WHERE a.session_id=e.session_id
                            AND (a.connection_epoch,a.last_receive_ordinal)>(m.connection_epoch,m.last_receive_ordinal))
                )
            """), {"eid": completion_id, "sid": claim.session_id, "d": claim.definition_id,
                   "owner": claim.owner_id, "generation": claim.lease_generation})
            if not valid:
                raise RuntimeError("book_handoff_terminal_mismatch")
            if release.delivery == "retained":
                _require_retained_handoff(session, release, claim.config)
            self._require_fence(session, claim)
            session.execute(text("""
                UPDATE market.stream_definitions SET config=CAST(:config AS jsonb), generation=generation+1
                WHERE id=:d
            """), {"d": claim.definition_id, "config": _json(successor_config)})
            session.execute(text("UPDATE market.stream_lease_state SET expires_at=now() "
                                 "WHERE definition_id=:d"), {"d": claim.definition_id})
            return self.claim_stream(definition_id=claim.definition_id, owner_id=claim.owner_id,
                                     lease_seconds=lease_seconds, bounded=False, segment_source_only=True,
                                     _handoff=(session, completion_id))

    def claim_stream(
        self,
        *,
        definition_id: str,
        owner_id: str,
        lease_seconds: float,
        bounded: bool,
        resume_session_id: Optional[str] = None,
        segment_source_only: bool = False,
        predecessor: str | None = None,
        _handoff=None,
    ) -> StreamClaim:
        owner = str(owner_id or "").strip()
        ttl = float(lease_seconds)
        if not owner or ttl <= 0:
            raise ValueError("market_stream_claim_invalid: owner and positive lease required")
        token = secrets.token_urlsafe(32)
        token_hash = _token_hash(token)
        requested_session_id = str(resume_session_id or "").strip() or None
        session_id = requested_session_id or f"mss_{uuid.uuid4().hex}"
        with (nullcontext(_handoff[0]) if _handoff else db.session()) as session:
            definition = session.execute(
                text(
                    """
                    SELECT * FROM market.stream_definitions
                    WHERE id = :definition_id
                    FOR UPDATE
                    """
                ),
                {"definition_id": str(definition_id)},
            ).mappings().first()
            if definition is None:
                raise ValueError(
                    f"market_stream_definition_unknown: definition_id={definition_id}"
                )
            if not bounded and not bool(definition["enabled"]):
                raise ValueError(
                    "market_stream_not_enabled: continuous collection requires an enabled definition"
                )
            if not bounded and str(definition["desired_state"]) != "running":
                raise ValueError(
                    "market_stream_not_desired_running: continuous collection requires desired_state=running"
                )
            if requested_session_id is not None:
                resumable = session.execute(
                    text(
                        """
                        SELECT 1
                        FROM market.stream_session_events
                        WHERE definition_id = :definition_id
                          AND session_id = :session_id
                        LIMIT 1
                        """
                    ),
                    {
                        "definition_id": str(definition_id),
                        "session_id": requested_session_id,
                    },
                ).first()
                if resumable is None and "level2" in definition["channels"]:
                    from .book_segments import installed
                    if installed(session):
                        resumable = session.scalar(text("""
                            SELECT 1 FROM market.book_segment_sessions
                            WHERE definition_id=:d AND session_id=:sid
                        """), {"d": definition_id, "sid": requested_session_id})
                if resumable is None:
                    raise ValueError(
                        "market_stream_resume_invalid: session does not belong to definition"
                    )
            prior = session.execute(
                text(
                    """
                    SELECT * FROM market.stream_lease_state
                    WHERE definition_id = :definition_id
                    FOR UPDATE
                    """
                ),
                {"definition_id": str(definition_id)},
            ).mappings().first()
            now = _utc(session.execute(text("SELECT now()")).scalar_one())
            if prior is not None and _utc(prior["expires_at"]) > now:
                raise MarketStructureOwnershipError(
                    "market_stream_claim_conflict: current lease has not expired"
                )
            lease_generation = int(prior["lease_generation"] if prior else 0) + 1
            expires_at = now + timedelta(seconds=ttl)
            session.execute(
                text(
                    """
                    INSERT INTO market.stream_lease_state (
                        definition_id, owner_id, token_hash, lease_generation,
                        claimed_at, heartbeat_at, expires_at
                    ) VALUES (
                        :definition_id, :owner_id, :token_hash, :lease_generation,
                        :now, :now, :expires_at
                    )
                    ON CONFLICT (definition_id) DO UPDATE
                    SET owner_id = EXCLUDED.owner_id,
                        token_hash = EXCLUDED.token_hash,
                        lease_generation = EXCLUDED.lease_generation,
                        claimed_at = EXCLUDED.claimed_at,
                        heartbeat_at = EXCLUDED.heartbeat_at,
                        expires_at = EXCLUDED.expires_at
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "owner_id": owner,
                    "token_hash": token_hash,
                    "lease_generation": lease_generation,
                    "now": now,
                    "expires_at": expires_at,
                },
            )
            segmented = False
            if segment_source_only or "level2" in definition["channels"]:
                from .book_segments import has_segment_owner, is_segment_session
                segmented = segment_source_only or is_segment_session(session, session_id=session_id)
                if not segmented and has_segment_owner(session, definition_id=definition_id):
                    raise MarketStructureOwnershipError("market_book_cannot_revert_managed_session")
                if segment_source_only:
                    config = definition["config"] or {}
                    if not bounded and "book_delivery_release" not in config:
                        raise ValueError("market_book_delivery_release_required")
                    if "book_delivery_release" in config:
                        release = BookDeliveryRelease(**config["book_delivery_release"])
                        release.successor_config(config, installed=True)
                        if (release.definition_id != definition_id or release.series_id != definition["series_id"]
                                or not (_handoff or predecessor)):
                            raise ValueError("market_book_managed_predecessor_required")
                    elif any(k in config for k in (
                            "output_series", "bbo_series_id", "depth_series_id", "response_feature_series_id")):
                        raise ValueError("book_delivery_commitments_unresolved")
                if segment_source_only and (
                    definition["contract_version"] != L2_BOOK_FACT_VERSION
                    or "level2" not in definition["channels"]
                    or definition["provider"].upper() != "COINBASE"
                    or requested_session_id is not None
                ):
                    raise ValueError("market_book_binding_requires_fresh_managed_session")
                if segmented and _book_interruption(session, session_id):
                    raise MarketStructureOwnershipError("market_book_session_already_interrupted")
            channels = tuple(str(value) for value in definition["channels"])
            claim = StreamClaim(
                definition_id=str(definition["id"]),
                definition_generation=int(definition["generation"]),
                source_id=int(definition["source_id"]),
                series_id=int(definition["series_id"]),
                provider=str(definition["provider"]),
                venue=str(definition["venue"]),
                provider_product_id=str(definition["provider_product_id"]),
                channels=channels,
                auth_mode=str(definition["auth_mode"]),
                contract_version=str(definition["contract_version"]),
                max_spool_bytes=int(definition["max_spool_bytes"]),
                max_segment_bytes=int(definition["max_segment_bytes"]),
                config=dict(definition["config"] or {}),
                owner_id=owner,
                lease_token=token,
                lease_generation=lease_generation,
                lease_expires_at=expires_at,
                session_id=session_id, segmented_book=segmented,
            )
            if segmented:
                from market_data.book_certification import book_contract
                from .book_segments import bind_session
                bind_session(session, claim=claim, contract=book_contract(claim), predecessor=predecessor,
                             legacy_completion_id=_handoff[1] if _handoff else None)
                if segment_source_only and "book_delivery_release" in claim.config:
                    # A first halt has no row to lock. Serialize only this final
                    # read and commit with latch writes, after all binding work.
                    # Recovery of an existing spool still owns its old session.
                    if session.connection().get_isolation_level() != "READ COMMITTED":
                        raise MarketStructureOwnershipError("market_book_handoff_requires_read_committed")
                    session.execute(text("LOCK TABLE market.collector_safety_state IN SHARE MODE NOWAIT"))
                    self._require_book_safety(session, claim.definition_id, claim.config)
            return claim

    def require_empty_book_epochs(self, **scope):
        with db.session() as session:
            require_empty_book_epochs(session, **scope)

    def book_interruption(self, *, session_id, through_manifest_id=None):
        with db.session() as session:
            marker = _book_interruption(session, session_id)
            if marker and through_manifest_id is not None:
                # A later session closure applies only at its exact terminal
                # manifest, even when the whole session predates this read.
                tail = session.execute(text("""
                    SELECT manifest_id,digest FROM market.book_segments WHERE session_id=:sid
                    ORDER BY connection_epoch DESC,first_receive_ordinal DESC LIMIT 1
                """), {"sid": session_id}).one_or_none()
                if not tail or tail.digest != marker["evidence"]["digest"]:
                    raise RuntimeError("market_book_delivery_interruption_changed")
                if tail.manifest_id != through_manifest_id:
                    return None
            return marker

    def latest_book_session(self, *, definition_id):
        with db.session() as session:
            return session.execute(text("""
                SELECT b.session_id, tail.digest, tail.terminal FROM market.book_segment_sessions b
                LEFT JOIN LATERAL (
                    SELECT s.digest,s.terminal FROM market.book_segments s WHERE s.session_id=b.session_id
                    ORDER BY s.connection_epoch DESC,s.first_receive_ordinal DESC LIMIT 1
                ) tail ON true
                WHERE b.definition_id=:d AND NOT EXISTS (
                    SELECT FROM market.book_segment_sessions n WHERE n.definition_id=b.definition_id
                     AND n.predecessor=b.session_id)
            """), {"d": definition_id}).mappings().one_or_none()

    def interrupt_book_session(self, claim, *, at, evidence, result, spool_root):
        """Close the proven end of a crashed transport. Never rewrite the committed tail."""
        from market_data.archive import discover_spool_segments

        if not claim.segmented_book:
            raise ValueError("market_book_interruption_requires_managed_session")
        with db.session() as session:
            self._require_fence(session, claim)
            if list(discover_spool_segments(spool_root, definition_id=claim.definition_id)):
                raise RuntimeError("market_book_interruption_pending_spool")
            row = session.execute(text("""
                SELECT digest,terminal FROM market.book_segments WHERE session_id=:sid
                ORDER BY connection_epoch DESC,first_receive_ordinal DESC LIMIT 1
            """), {"sid": claim.session_id}).mappings().one_or_none()
            if (row and row["terminal"] or _book_interruption(session, claim.session_id)
                    or (row["digest"] if row else None) != evidence["digest"]
                    or bool(row) != bool(result) or session.scalar(text("""
                        SELECT EXISTS (SELECT FROM market.raw_archive_manifests r
                            WHERE r.session_id=:sid AND NOT EXISTS (
                                SELECT FROM market.book_segments s
                                WHERE s.session_id=:sid AND s.manifest_id=r.id))
                    """), {"sid": claim.session_id})):
                raise RuntimeError("market_book_interruption_scope_changed")
            if result:
                quality, = result.quality
                quality_id = self.record_quality_event(
                    claim, connection_epoch=quality.position.connection_epoch,
                    receive_ordinal=quality.position.receive_ordinal, channel="level2",
                    classification=quality.classification, reason=quality.reason,
                    detected_at=quality.known_at, raw_record_id=quality.raw_record_id,
                    sequence_before=quality.position.provider_sequence_num,
                    evidence=dict(quality.evidence, book_quality_evidence_hash=quality.evidence_hash),
                    _session=session,
                )
                for validity in result.validity_versions:
                    if not _insert_book_validity(session, validity):
                        raise RuntimeError("market_book_interruption_validity_conflict")
                    self.link_book_quality_event(
                        claim, quality_event_id=quality_id, validity_interval_id=validity.interval_id,
                        link_role="invalidated", known_at=at, _session=session,
                    )
                session.execute(text("""
                    UPDATE market.book_reconstruction_state SET lifecycle='invalid',
                        validity_interval_id=NULL,state_hash=NULL,updated_at=now()
                    WHERE session_id=:sid AND series_id=:series
                """), {"sid": claim.session_id, "series": claim.series_id})
            ordinal = session.scalar(text("""
                SELECT COALESCE(max(event_ordinal),-1)+1 FROM market.stream_session_events
                WHERE session_id=:sid
            """), {"sid": claim.session_id})
            self.append_session_event(
                claim, event_ordinal=ordinal, connection_epoch=evidence["connection_epoch"],
                event_type=_BOOK_INTERRUPTION, occurred_at=at,
                reason="Transport continuity ended at the last committed source position",
                evidence=evidence, _session=session,
            )
            self.release(claim, _session=session)

    def committed_book_segment(self, *, manifest_id):
        from .book_segments import committed_segment
        with db.session() as session:
            return committed_segment(session, manifest_id=manifest_id)

    def book_segment_session(self, *, session_id):
        from .book_segments import is_segment_session
        with db.session() as session:
            return is_segment_session(session, session_id=session_id)

    @contextmanager
    def book_replay_scope(self, *, version, store):
        with db.session() as session:
            yield BookCertificationScope(session, day=None, store=store, version=version)

    def prior_book_deliveries(self, *, record, sequence, store):
        """Only ambiguous redeliveries revisit earlier raw in this exact session and epoch.

        Raw channel bounds are true min/max, including rejected L2 updates. An
        incomplete set of ranges cannot rule out a delivery. Read it in full.
        """
        with db.session() as session:
            rows = session.execute(text("""
                SELECT s.manifest_id FROM market.book_segments s
                JOIN market.book_segment_sessions b USING(session_id)
                LEFT JOIN market.raw_archive_ranges r ON r.manifest_id=s.manifest_id
                    AND r.provider_product_id=:product
                WHERE s.session_id=:sid AND b.definition_id=:definition AND s.connection_epoch=:epoch
                  AND s.last_receive_ordinal<:first
                GROUP BY s.manifest_id
                HAVING NOT EXISTS (
                    SELECT FROM pg_trigger
                    WHERE tgrelid='market.raw_archive_ranges'::regclass
                      AND tgname='trg_reject_mutation_raw_archive_ranges'
                      AND tgfoid='market.reject_immutable_mutation()'::regprocedure
                      AND (tgenabled='A' OR tgenabled='O' AND current_setting('session_replication_role')='origin'))
                    OR coalesce(sum(r.record_count),0)<>s.last_receive_ordinal-s.first_receive_ordinal+1
                    OR bool_or(r.first_provider_sequence_num IS NULL OR r.last_provider_sequence_num IS NULL
                        OR r.last_provider_sequence_num<r.first_provider_sequence_num
                        OR :seq BETWEEN r.first_provider_sequence_num AND r.last_provider_sequence_num)
                ORDER BY s.first_receive_ordinal
            """).execution_options(yield_per=4), {
                "sid": record.session_id, "epoch": record.connection_epoch,
                "definition": record.definition_id, "product": record.provider_product_id,
                "first": record.receive_ordinal, "seq": sequence,
            })
            scope = BookCertificationScope(session, day=None, version=None, store=store)
            try:
                for manifest_id in rows.scalars():
                    yield scope.load(manifest_id)
            finally:
                rows.close()

    def iter_book_segments(self, *, session_id, store=None):
        from .book_segments import session_segments
        with db.session() as session:
            yield from session_segments(session, session_id=session_id, store=store)

    def next_session_event_ordinal(self, claim: StreamClaim) -> int:
        """Return the next append-only event ordinal for a claimed session."""

        with db.session() as session:
            self._require_fence(session, claim)
            value = session.execute(
                text(
                    """
                    SELECT COALESCE(max(event_ordinal), -1) + 1
                    FROM market.stream_session_events
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    """
                ),
                {
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                },
            ).scalar_one()
        return int(value)

    @staticmethod
    def _require_fence(
        session, claim: StreamClaim, *, raw_mapping_access: bool = False,
    ) -> Mapping[str, Any]:
        if raw_mapping_access:
            from .fact_references import lock_stream_raw_mapping_access
            lock_stream_raw_mapping_access(session)
        row = session.execute(
            text(_STREAM_LEASE_SQL + " FOR UPDATE OF leases"),
            {"definition_id": claim.definition_id},
        ).mappings().first()
        return _validate_stream_lease(row, claim)

    def heartbeat(
        self, claim: StreamClaim, *, lease_seconds: float,
        receive_interval_seconds: float | None = None,
    ) -> datetime | None:
        """Return the new expiry, or None for a checked, unextended live lease."""
        ttl = float(lease_seconds)
        if ttl <= 0:
            raise ValueError("market_stream_heartbeat_invalid: lease must be positive")
        with db.session() as session:
            params = {"definition_id": claim.definition_id}
            if receive_interval_seconds is None:
                self._require_fence(session, claim)
            else:
                if not 0 < receive_interval_seconds < ttl:
                    raise ValueError("market_stream_heartbeat_invalid: invalid receive cadence")
                locked = session.execute(
                    text(_STREAM_LEASE_SQL + " FOR UPDATE OF leases SKIP LOCKED"), params,
                ).mappings().first()
                if locked is not None:
                    _validate_stream_lease(locked, claim)
                else:
                    # The finalizer can hold this row through cold lookups. Only
                    # socket intake may defer. This read never grants a write.
                    live = session.execute(
                        text(_STREAM_LEASE_SQL + """
                            AND current_setting('transaction_isolation') = 'read committed'
                            AND leases.expires_at > clock_timestamp()
                                + (:margin * interval '1 second')
                        """),
                        {**params, "margin": max(ttl / 2, 2 * receive_interval_seconds)},
                    ).mappings().first()
                    if live is not None:
                        _validate_stream_lease(live, claim)
                        return None
                    self._require_fence(session, claim)

            # The blocking lock may have outlasted the lease. Never renew
            # using the transaction start time or resurrect an expired owner.
            row = session.execute(
                text(
                    """
                    UPDATE market.stream_lease_state
                    SET heartbeat_at = statement_timestamp(),
                        expires_at = statement_timestamp() + (:ttl * interval '1 second')
                    WHERE definition_id = :definition_id AND expires_at > clock_timestamp()
                    RETURNING expires_at
                    """
                ),
                {**params, "ttl": ttl},
            ).first()
            if row is None:
                raise MarketStructureOwnershipError(
                    "market_stream_ownership_lost: lease expired before renewal"
                )
        return _utc(row[0])

    def release(self, claim: StreamClaim, *, _session=None) -> None:
        with (db.session() if _session is None else nullcontext(_session)) as session:
            self._require_fence(session, claim)
            session.execute(
                text("DELETE FROM market.stream_lease_state WHERE definition_id = :definition_id"),
                {"definition_id": claim.definition_id},
            )

    def append_session_event(
        self,
        claim: StreamClaim,
        *,
        event_ordinal: int,
        connection_epoch: int,
        event_type: str,
        occurred_at: datetime,
        received_at: Optional[datetime] = None,
        reason: Optional[str] = None,
        evidence: Optional[Mapping[str, Any]] = None,
        _session=None,
    ) -> str:
        if event_type == _BOOK_INTERRUPTION and _session is None:
            raise ValueError("market_book_interrupt_requires_fenced_close")
        occurred = _utc(occurred_at)
        received = _utc(received_at or occurred)
        known_at = max(occurred, received)
        material = _session_event_material(
            session_id=claim.session_id, event_ordinal=event_ordinal,
            connection_epoch=connection_epoch, event_type=event_type,
            occurred_at=occurred, reason=reason, evidence=evidence,
        )
        evidence_hash = _stable_hash(material)
        event_id = _version_id("mse", material)
        with (db.session() if _session is None else nullcontext(_session)) as session:
            self._require_fence(session, claim)
            session.execute(
                text(
                    """
                    INSERT INTO market.stream_session_events (
                        id, definition_id, session_id, event_ordinal,
                        connection_epoch, owner_id, lease_generation, event_type,
                        occurred_at, received_at, known_at, reason,
                        evidence_hash, evidence
                    ) VALUES (
                        :id, :definition_id, :session_id, :event_ordinal,
                        :connection_epoch, :owner_id, :lease_generation,
                        :event_type, :occurred_at, :received_at, :known_at,
                        :reason, :evidence_hash, CAST(:evidence AS jsonb)
                    ) ON CONFLICT (session_id, event_ordinal) DO NOTHING
                    """
                ),
                {
                    "id": event_id,
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                    "event_ordinal": int(event_ordinal),
                    "connection_epoch": int(connection_epoch),
                    "owner_id": claim.owner_id,
                    "lease_generation": claim.lease_generation,
                    "event_type": str(event_type),
                    "occurred_at": occurred,
                    "received_at": received,
                    "known_at": known_at,
                    "reason": reason,
                    "evidence_hash": evidence_hash,
                    "evidence": _json(evidence),
                },
            )
            stored = session.execute(
                text(
                    """
                    SELECT id, evidence_hash FROM market.stream_session_events
                    WHERE session_id = :session_id AND event_ordinal = :event_ordinal
                    """
                ),
                {"session_id": claim.session_id, "event_ordinal": int(event_ordinal)},
            ).mappings().one()
            if stored["evidence_hash"] != evidence_hash:
                raise RuntimeError("market_stream_session_event_conflict")
        return str(stored["id"])

    def register_product_definition(
        self,
        *,
        definition_version_id: str,
        source_id: int,
        instrument_id: str,
        provider_product_id: str,
        product_type: str,
        venue: str,
        status: str,
        base_currency: str,
        quote_currency: str,
        provider_size_unit: str,
        contract_size: Optional[Decimal],
        price_increment: Optional[Decimal],
        base_increment: Optional[Decimal],
        effective_at: datetime,
        received_at: datetime,
        provenance: Mapping[str, Any],
    ) -> str:
        effective = _utc(effective_at)
        received = _utc(received_at)
        material = {
            "schema_version": "market.product_definition.v1",
            "provider_product_id": provider_product_id,
            "product_type": product_type,
            "venue": venue,
            "status": status,
            "base_currency": base_currency,
            "quote_currency": quote_currency,
            "provider_size_unit": provider_size_unit,
            "contract_size": str(contract_size) if contract_size is not None else None,
            "price_increment": str(price_increment) if price_increment is not None else None,
            "base_increment": str(base_increment) if base_increment is not None else None,
            "effective_at": effective.isoformat(),
        }
        material_hash = _stable_hash(material)
        provenance_hash = _stable_hash(dict(provenance))
        with db.session() as session:
            existing = session.execute(
                text("SELECT material_hash FROM market.product_definition_versions WHERE id = :id"),
                {"id": definition_version_id},
            ).scalar_one_or_none()
            if existing is not None and existing != material_hash:
                raise RuntimeError("market_product_definition_conflict")
            session.execute(
                text(
                    """
                    INSERT INTO market.product_definition_versions (
                        id, source_id, instrument_id, provider_product_id,
                        product_type, venue, status, base_currency, quote_currency,
                        provider_size_unit, price_increment, base_increment,
                        contract_size, effective_at, received_at, known_at,
                        revision, material_hash, provenance_hash, provenance
                    ) VALUES (
                        :id, :source_id, :instrument_id, :provider_product_id,
                        :product_type, :venue, :status, :base_currency,
                        :quote_currency, :provider_size_unit, :price_increment,
                        :base_increment, :contract_size, :effective_at,
                        :received_at, :known_at, 1, :material_hash,
                        :provenance_hash, CAST(:provenance AS jsonb)
                    ) ON CONFLICT (id) DO NOTHING
                    """
                ),
                {
                    "id": definition_version_id,
                    "source_id": int(source_id),
                    "instrument_id": instrument_id,
                    "provider_product_id": provider_product_id,
                    "product_type": product_type,
                    "venue": venue,
                    "status": status,
                    "base_currency": base_currency,
                    "quote_currency": quote_currency,
                    "provider_size_unit": provider_size_unit,
                    "price_increment": price_increment,
                    "base_increment": base_increment,
                    "contract_size": contract_size,
                    "effective_at": effective,
                    "received_at": received,
                    "known_at": received,
                    "material_hash": material_hash,
                    "provenance_hash": provenance_hash,
                    "provenance": _json(provenance),
                },
            )
        return definition_version_id

    def get_product_contract(self, definition_version_id: str) -> ProductContract:
        """Resolve the immutable provider translation contract by exact version."""

        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT id, provider_product_id, provider_size_unit,
                           base_currency, quote_currency, contract_size
                    FROM market.product_definition_versions
                    WHERE id = :id
                    """
                ),
                {"id": str(definition_version_id)},
            ).mappings().first()
        if row is None:
            raise ValueError(
                "market_product_contract_unknown: "
                f"definition_version_id={definition_version_id}"
            )
        return ProductContract(
            provider_product_id=str(row["provider_product_id"]),
            provider_size_unit=str(row["provider_size_unit"]),
            base_currency=str(row["base_currency"]),
            quote_currency=str(row["quote_currency"]),
            product_definition_version_id=str(row["id"]),
            contract_size=(
                Decimal(str(row["contract_size"]))
                if row["contract_size"] is not None
                else None
            ),
        )

    def register_instrument_mapping(
        self,
        *,
        primary_instrument_id: str,
        related_instrument_id: str,
        role: str,
        effective_from: datetime,
        mapping_reason: str,
        mapping_source: str,
    ) -> str:
        params = _instrument_mapping_parameters(
            primary_instrument_id=primary_instrument_id,
            related_instrument_id=related_instrument_id,
            role=role,
            effective_from=effective_from,
            mapping_reason=mapping_reason,
            mapping_source=mapping_source,
        )
        with db.session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO market.instrument_role_mapping_versions (
                        id, primary_instrument_id, related_instrument_id, role,
                        mapping_reason, mapping_source, effective_from,
                        received_at, known_at, revision, material_hash,
                        provenance_hash
                    ) VALUES (
                        :id, :primary, :related, :role, :reason, :source,
                        :effective, now(), now(), 1, :material_hash,
                        :provenance_hash
                    ) ON CONFLICT (id) DO NOTHING
                    """
                ),
                params,
            )
        return params["id"]

    def require_instrument_mapping(
        self,
        *,
        primary_instrument_id: str,
        related_instrument_id: str,
        role: str,
        effective_from: datetime,
        mapping_reason: str,
        mapping_source: str,
        known_at: datetime,
    ) -> str:
        """Require the unique, already known and effective open mapping at decision time."""
        params = _instrument_mapping_parameters(
            primary_instrument_id=primary_instrument_id,
            related_instrument_id=related_instrument_id,
            role=role,
            effective_from=effective_from,
            mapping_reason=mapping_reason,
            mapping_source=mapping_source,
        )
        with db.session() as session:
            mapping_id = session.scalar(
                text(
                    """
                    SELECT id FROM market.instrument_role_mapping_versions AS mapping
                    WHERE id=:id AND primary_instrument_id=:primary
                      AND related_instrument_id=:related AND role=:role
                      AND mapping_reason=:reason AND mapping_source=:source
                      AND effective_from=:effective AND effective_to IS NULL
                      AND effective_from<=:known_at AND mapping.known_at<=:known_at
                      AND revision=1 AND material_hash=:material_hash
                      AND provenance_hash=:provenance_hash
                      AND NOT EXISTS (
                          SELECT FROM market.instrument_role_mapping_versions AS other
                          WHERE other.primary_instrument_id=:primary AND other.role=:role
                            AND other.id<>mapping.id AND other.known_at<=:known_at
                            AND other.effective_from<=:known_at
                            AND (other.effective_to IS NULL OR other.effective_to>:known_at)
                      )
                    """
                ),
                {**params, "known_at": _utc(known_at)},
            )
        if mapping_id is None:
            raise ValueError("market_instrument_mapping_missing_or_changed")
        return mapping_id

    def commit_archive(
        self,
        claim: StreamClaim,
        *,
        encoded: EncodedRawArchive,
        acknowledgement: ArchiveObjectAcknowledgement,
        records: Sequence[RawStreamRecord],
        uploaded_at: Optional[datetime] = None,
        compaction_source_manifest_ids: Sequence[str] = (),
        _lifecycle_compaction: bool = False,
    ) -> ArchiveCommitResult:
        if not records or encoded.record_count != len(records):
            raise ValueError("market_archive_commit_invalid: record count mismatch")
        if encoded.sha256 != acknowledgement.sha256 or encoded.byte_count != acknowledgement.byte_count:
            raise ValueError("market_archive_commit_invalid: object acknowledgement mismatch")
        source_manifest_ids = tuple(
            dict.fromkeys(str(value) for value in compaction_source_manifest_ids)
        )
        if _lifecycle_compaction and not source_manifest_ids:
            raise ValueError(
                "market_archive_compaction_commit_invalid: lifecycle source set required"
            )
        if source_manifest_ids and len(source_manifest_ids) < 2:
            raise ValueError(
                "market_archive_compaction_commit_invalid: at least two source manifests required"
            )
        if not source_manifest_ids and any(
            record.spool_segment_id != encoded.spool_segment_id for record in records
        ):
            raise ValueError("market_archive_commit_invalid: segment mismatch")
        if any(
            record.definition_id != claim.definition_id
            or record.session_id != records[0].session_id
            or record.connection_epoch != records[0].connection_epoch
            for record in records
        ):
            raise ValueError("market_archive_commit_invalid: record scope mismatch")
        if not source_manifest_ids and records[0].session_id != claim.session_id:
            raise ValueError("market_archive_commit_invalid: claim session mismatch")
        manifest_material = {
            "schema_version": RAW_ARCHIVE_SCHEMA_VERSION,
            "object_uri": acknowledgement.object_uri,
            "object_sha256": acknowledgement.sha256,
            "content_fingerprint": encoded.content_fingerprint,
        }
        manifest_id = _version_id("ram", manifest_material)
        uploaded = _utc(uploaded_at or acknowledgement.acknowledged_at)
        grouped: dict[str, list[RawStreamRecord]] = defaultdict(list)
        for record in records:
            grouped[record.observed_channel].append(record)
        with db.session() as session:
            if _lifecycle_compaction:
                session.execute(
                    text(
                        "SELECT pg_advisory_xact_lock(hashtextextended(:scope, 0))"
                    ),
                    {"scope": f"market-archive-compaction:{claim.definition_id}"},
                )
            else:
                self._require_fence(session, claim, raw_mapping_access=True)
            ordered_sources: list[Mapping[str, Any]] = []
            if source_manifest_ids:
                ordered_sources = list(
                    session.execute(
                        text(
                            """
                            SELECT manifests.id, manifests.definition_id,
                                   manifests.session_id, manifests.connection_epoch,
                                   manifests.first_receive_ordinal,
                                   manifests.last_receive_ordinal,
                                   replacements.replacement_manifest_id
                            FROM market.raw_archive_manifests AS manifests
                            LEFT JOIN market.raw_archive_compaction_sources AS replacements
                              ON replacements.source_manifest_id = manifests.id
                            WHERE manifests.id = ANY(:manifest_ids)
                            ORDER BY manifests.first_receive_ordinal, manifests.id
                            """
                        ),
                        {"manifest_ids": list(source_manifest_ids)},
                    ).mappings()
                )
                if len(ordered_sources) != len(source_manifest_ids):
                    raise ValueError(
                        "market_archive_compaction_commit_invalid: source manifest missing"
                    )
                for index, source in enumerate(ordered_sources):
                    if (
                        str(source["definition_id"]) != claim.definition_id
                        or str(source["session_id"]) != records[0].session_id
                        or int(source["connection_epoch"])
                        != records[0].connection_epoch
                    ):
                        raise ValueError(
                            "market_archive_compaction_commit_invalid: source scope mismatch"
                        )
                    prior_replacement = source["replacement_manifest_id"]
                    if prior_replacement is not None and str(prior_replacement) != manifest_id:
                        raise ValueError(
                            "market_archive_compaction_commit_invalid: source already replaced"
                        )
                    if index and (
                        int(ordered_sources[index - 1]["last_receive_ordinal"]) + 1
                        != int(source["first_receive_ordinal"])
                    ):
                        raise ValueError(
                            "market_archive_compaction_commit_invalid: source ranges are not contiguous"
                        )
                source_mappings = session.execute(
                    text(
                        """
                        SELECT mappings.raw_record_id,
                               mappings.raw_frame_sha256,
                               mappings.receive_ordinal
                        FROM market.raw_archive_record_mappings AS mappings
                        WHERE mappings.manifest_id = ANY(:manifest_ids)
                        ORDER BY mappings.receive_ordinal
                        """
                    ),
                    {"manifest_ids": [str(row["id"]) for row in ordered_sources]},
                ).mappings().all()
                expected_source = [
                    (
                        str(row["raw_record_id"]),
                        str(row["raw_frame_sha256"]),
                        int(row["receive_ordinal"]),
                    )
                    for row in source_mappings
                ]
                replacement = [
                    (
                        row.raw_record_id,
                        row.raw_frame_sha256,
                        row.receive_ordinal,
                    )
                    for row in records
                ]
                if expected_source != replacement:
                    raise ValueError(
                        "market_archive_compaction_commit_invalid: replacement evidence differs"
                    )
            inserted_manifest = bool(
                session.execute(
                    text(
                        """
                        INSERT INTO market.raw_archive_manifests (
                            id, definition_id, session_id, connection_epoch,
                            spool_segment_id, object_uri, object_key, format,
                            schema_version, compression, byte_count, record_count,
                            first_receive_ordinal, last_receive_ordinal,
                            first_received_at, last_received_at, uploaded_at,
                            acknowledged_at, object_sha256, content_fingerprint
                        ) VALUES (
                            :id, :definition_id, :session_id, :epoch,
                            :segment_id, :object_uri, :object_key, :format,
                            :schema_version, :compression, :byte_count,
                            :record_count, :first_ordinal, :last_ordinal,
                            :first_received, :last_received, :uploaded,
                            :acknowledged, :sha256, :fingerprint
                        ) ON CONFLICT (id) DO NOTHING
                        RETURNING id
                        """
                    ),
                    {
                        "id": manifest_id,
                        "definition_id": claim.definition_id,
                        "session_id": records[0].session_id,
                        "epoch": records[0].connection_epoch,
                        "segment_id": encoded.spool_segment_id,
                        "object_uri": acknowledgement.object_uri,
                        "object_key": acknowledgement.object_key,
                        "format": RAW_ARCHIVE_FORMAT,
                        "schema_version": RAW_ARCHIVE_SCHEMA_VERSION,
                        "compression": RAW_ARCHIVE_COMPRESSION,
                        "byte_count": encoded.byte_count,
                        "record_count": encoded.record_count,
                        "first_ordinal": encoded.first_receive_ordinal,
                        "last_ordinal": encoded.last_receive_ordinal,
                        "first_received": encoded.first_received_at,
                        "last_received": encoded.last_received_at,
                        "uploaded": uploaded,
                        "acknowledged": acknowledgement.acknowledged_at,
                        "sha256": acknowledgement.sha256,
                        "fingerprint": encoded.content_fingerprint,
                    },
                ).first()
            )
            stored = session.execute(
                text(
                    """
                    SELECT object_sha256, content_fingerprint, record_count
                    FROM market.raw_archive_manifests WHERE id = :id
                    """
                ),
                {"id": manifest_id},
            ).mappings().one()
            if (
                stored["object_sha256"] != acknowledgement.sha256
                or stored["content_fingerprint"] != encoded.content_fingerprint
                or int(stored["record_count"]) != len(records)
            ):
                raise RuntimeError("market_archive_manifest_conflict")
            for channel, channel_records in sorted(grouped.items()):
                sequences: list[int] = []
                message_times: list[datetime] = []
                for record in channel_records:
                    try:
                        payload = json.loads(record.raw_frame)
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        continue
                    sequence = payload.get("sequence_num") if isinstance(payload, Mapping) else None
                    if claim.segmented_book:
                        # Coinbase also accepts numeric strings. Unparsed source
                        # sequences here would permit false negatives on retries.
                        from data_providers.streams.coinbase import _coerce_int
                        sequence = _coerce_int(sequence)
                    if isinstance(sequence, int):
                        sequences.append(sequence)
                    raw_time = payload.get("timestamp") if isinstance(payload, Mapping) else None
                    if raw_time:
                        try:
                            normalized = str(raw_time).replace("Z", "+00:00")
                            message_times.append(_utc(datetime.fromisoformat(normalized)))
                        except ValueError:
                            pass
                session.execute(
                    text(
                        """
                        INSERT INTO market.raw_archive_ranges (
                            manifest_id, provider_product_id, channel,
                            first_provider_sequence_num, last_provider_sequence_num,
                            min_provider_message_at, max_provider_message_at,
                            min_received_at, max_received_at, record_count, gap_count
                        ) VALUES (
                            :manifest_id, :product_id, :channel, :first_sequence,
                            :last_sequence, :min_message, :max_message,
                            :min_received, :max_received, :record_count, 0
                        ) ON CONFLICT (manifest_id, provider_product_id, channel) DO NOTHING
                        """
                    ),
                    {
                        "manifest_id": manifest_id,
                        "product_id": claim.provider_product_id,
                        "channel": channel,
                        "first_sequence": min(sequences) if sequences else None,
                        "last_sequence": max(sequences) if sequences else None,
                        "min_message": min(message_times) if message_times else None,
                        "max_message": max(message_times) if message_times else None,
                        "min_received": min(item.received_at for item in channel_records),
                        "max_received": max(item.received_at for item in channel_records),
                        "record_count": len(channel_records),
                    },
                )
                if claim.segmented_book and not inserted_manifest:
                    prior = session.execute(text("""
                        SELECT first_provider_sequence_num,last_provider_sequence_num,record_count
                        FROM market.raw_archive_ranges
                        WHERE manifest_id=:id AND provider_product_id=:product AND channel=:channel
                    """), {"id": manifest_id, "product": claim.provider_product_id, "channel": channel}).one()
                    if tuple(prior) != (min(sequences, default=None), max(sequences, default=None),
                                        len(channel_records)):
                        raise RuntimeError("market_book_retried_raw_range_mismatch")
            inserted_mappings = 0
            for index, record in enumerate(records):
                inserted_mappings += int(
                    session.execute(
                        text(
                            """
                            INSERT INTO market.raw_archive_record_mappings (
                                raw_record_id, manifest_id, spool_segment_id,
                                session_id, connection_epoch, receive_ordinal,
                                object_row_group, object_row_index,
                                raw_frame_sha256, mapped_at, known_at
                            ) VALUES (
                                :raw_record_id, :manifest_id, :segment_id,
                                :session_id, :epoch, :receive_ordinal, 0,
                                :row_index, :sha256, :mapped_at, :known_at
                            ) ON CONFLICT (raw_record_id, manifest_id) DO NOTHING
                            RETURNING raw_record_id
                            """
                        ),
                        {
                            "raw_record_id": record.raw_record_id,
                            "manifest_id": manifest_id,
                            "segment_id": record.spool_segment_id,
                            "session_id": record.session_id,
                            "epoch": record.connection_epoch,
                            "receive_ordinal": record.receive_ordinal,
                            "row_index": index,
                            "sha256": record.raw_frame_sha256,
                            "mapped_at": acknowledgement.acknowledged_at,
                            "known_at": acknowledgement.acknowledged_at,
                        },
                    ).first()
                    is not None
                )
            mapping_rows = session.execute(
                text(
                    """
                    SELECT raw_record_id, raw_frame_sha256
                    FROM market.raw_archive_record_mappings
                    WHERE manifest_id = :manifest_id
                    """
                ),
                {"manifest_id": manifest_id},
            ).mappings().all()
            expected = {record.raw_record_id: record.raw_frame_sha256 for record in records}
            observed = {str(row["raw_record_id"]): str(row["raw_frame_sha256"]) for row in mapping_rows}
            if observed != expected:
                raise RuntimeError("market_archive_mapping_conflict")
            for source_ordinal, source in enumerate(ordered_sources):
                session.execute(
                    text(
                        """
                        INSERT INTO market.raw_archive_compaction_sources (
                            replacement_manifest_id, source_manifest_id,
                            source_ordinal, replacement_content_fingerprint,
                            compacted_at, known_at
                        ) VALUES (
                            :replacement_id, :source_id, :source_ordinal,
                            :fingerprint, :compacted_at, :known_at
                        ) ON CONFLICT (
                            replacement_manifest_id, source_manifest_id
                        ) DO NOTHING
                        """
                    ),
                    {
                        "replacement_id": manifest_id,
                        "source_id": str(source["id"]),
                        "source_ordinal": source_ordinal,
                        "fingerprint": encoded.content_fingerprint,
                        "compacted_at": acknowledgement.acknowledged_at,
                        "known_at": acknowledgement.acknowledged_at,
                    },
                )
        return ArchiveCommitResult(
            manifest_id=manifest_id,
            inserted_manifest=inserted_manifest,
            inserted_mapping_count=inserted_mappings,
            mapped_record_count=len(records),
        )

    def commit_compacted_archive(
        self,
        *,
        definition_id: str,
        encoded: EncodedRawArchive,
        acknowledgement: ArchiveObjectAcknowledgement,
        records: Sequence[RawStreamRecord],
        source_manifest_ids: Sequence[str],
    ) -> ArchiveCommitResult:
        """Commit verified replacement lineage without taking the live stream lease."""

        definitions = self.list_stream_definitions(definition_id=definition_id)
        if len(definitions) != 1:
            raise ValueError(
                "market_archive_compaction_commit_invalid: "
                f"definition_id={definition_id} is unavailable"
            )
        if not records:
            raise ValueError(
                "market_archive_compaction_commit_invalid: replacement is empty"
            )
        definition = definitions[0]
        now = datetime.now(UTC)
        scope = StreamClaim(
            definition_id=str(definition["id"]),
            definition_generation=int(definition["generation"]),
            source_id=int(definition["source_id"]),
            series_id=int(definition["series_id"]),
            provider=str(definition["provider"]),
            venue=str(definition["venue"]),
            provider_product_id=str(definition["provider_product_id"]),
            channels=tuple(definition["channels"]),
            auth_mode=str(definition["auth_mode"]),
            contract_version=str(definition["contract_version"]),
            max_spool_bytes=int(definition["max_spool_bytes"]),
            max_segment_bytes=int(definition["max_segment_bytes"]),
            config=dict(definition.get("config") or {}),
            owner_id="market-storage-lifecycle",
            lease_token="not-a-stream-lease",
            lease_generation=0,
            lease_expires_at=now,
            session_id=records[0].session_id,
        )
        return self.commit_archive(
            scope,
            encoded=encoded,
            acknowledgement=acknowledgement,
            records=records,
            compaction_source_manifest_ids=source_manifest_ids,
            _lifecycle_compaction=True,
        )

    def append_coverage_version(
        self,
        claim: StreamClaim,
        *,
        coverage: TradeCoverageIntervalVersion,
        opening_session_event_id: str,
        closing_session_event_id: Optional[str] = None,
    ) -> str:
        if (
            coverage.definition_id != claim.definition_id
            or coverage.session_id != claim.session_id
            or coverage.provider_product_id != claim.provider_product_id
        ):
            raise ValueError("market_stream_coverage_invalid: claim scope mismatch")
        version_id = _version_id(
            "mscv",
            {"interval_id": coverage.interval_id, "revision": coverage.revision, "material_hash": coverage.material_hash},
        )
        with db.session() as session:
            self._require_fence(session, claim)
            session.execute(
                text(
                    """
                    INSERT INTO market.stream_coverage_interval_versions (
                        id, interval_id, revision, definition_id, session_id,
                        connection_epoch, provider_product_id, channel, status,
                        ordering_assurance, archive_status,
                        opening_session_event_id, opening_raw_record_id,
                        opening_receive_ordinal, opening_effective_at,
                        last_raw_record_id, last_receive_ordinal, last_effective_at,
                        closing_session_event_id, closing_raw_record_id,
                        closing_receive_ordinal, closing_effective_at,
                        first_provider_sequence_num, last_provider_sequence_num,
                        canonicalization_watermark_ordinal,
                        archive_complete_through_ordinal, gap_quality_event_ids,
                        opening_evidence, closing_evidence, material_hash, known_at
                    ) VALUES (
                        :id, :interval_id, :revision, :definition_id, :session_id,
                        :epoch, :product_id, :channel, :status, :assurance,
                        :archive_status, :opening_event, :opening_raw,
                        :opening_ordinal, :opening_effective, :last_raw,
                        :last_ordinal, :last_effective, :closing_event,
                        :closing_raw, :closing_ordinal, :closing_effective,
                        :first_sequence, :last_sequence, :canonical_watermark,
                        :archive_watermark, CAST(:gaps AS jsonb),
                        CAST(:opening_evidence AS jsonb),
                        CAST(:closing_evidence AS jsonb), :material_hash, :known_at
                    ) ON CONFLICT (interval_id, revision) DO NOTHING
                    """
                ),
                {
                    "id": version_id,
                    "interval_id": coverage.interval_id,
                    "revision": coverage.revision,
                    "definition_id": coverage.definition_id,
                    "session_id": coverage.session_id,
                    "epoch": coverage.connection_epoch,
                    "product_id": coverage.provider_product_id,
                    "channel": coverage.channel,
                    "status": coverage.status.value,
                    "assurance": coverage.ordering_assurance.value,
                    "archive_status": coverage.archive_status.value,
                    "opening_event": opening_session_event_id,
                    "opening_raw": coverage.opening_raw_record_id,
                    "opening_ordinal": coverage.opening_receive_ordinal,
                    "opening_effective": coverage.opening_effective_at,
                    "last_raw": coverage.last_raw_record_id,
                    "last_ordinal": coverage.last_receive_ordinal,
                    "last_effective": coverage.last_effective_at,
                    "closing_event": closing_session_event_id,
                    "closing_raw": coverage.closing_raw_record_id,
                    "closing_ordinal": coverage.closing_receive_ordinal,
                    "closing_effective": coverage.closing_effective_at,
                    "first_sequence": coverage.first_provider_sequence_num,
                    "last_sequence": coverage.last_provider_sequence_num,
                    "canonical_watermark": coverage.canonicalization_watermark_ordinal,
                    "archive_watermark": coverage.archive_complete_through_ordinal,
                    "gaps": _json(list(coverage.gap_quality_event_ids)),
                    "opening_evidence": _json(coverage.opening_evidence),
                    "closing_evidence": _json(coverage.closing_evidence),
                    "material_hash": coverage.material_hash,
                    "known_at": coverage.known_at,
                },
            )
            stored = session.execute(
                text(
                    """
                    SELECT id, material_hash FROM market.stream_coverage_interval_versions
                    WHERE interval_id = :interval_id AND revision = :revision
                    """
                ),
                {"interval_id": coverage.interval_id, "revision": coverage.revision},
            ).mappings().one()
            if stored["material_hash"] != coverage.material_hash:
                raise RuntimeError("market_stream_coverage_conflict")
        return str(stored["id"])

    def get_coverage_version(
        self,
        *,
        interval_id: str,
        revision: int,
    ) -> TradeCoverageIntervalVersion:
        """Read one exact immutable coverage revision for frozen replay binding."""

        normalized_id = str(interval_id or "").strip()
        normalized_revision = int(revision)
        if not normalized_id or normalized_revision <= 0:
            raise ValueError("market_stream_coverage_invalid: exact identity is required")
        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT *
                    FROM market.stream_coverage_interval_versions
                    WHERE interval_id = :interval_id
                      AND revision = :revision
                    """
                ),
                {
                    "interval_id": normalized_id,
                    "revision": normalized_revision,
                },
            ).mappings().first()
        if row is None:
            raise ValueError(
                "market_stream_coverage_unknown: "
                f"interval_id={normalized_id} revision={normalized_revision}"
            )
        return _coverage_version(row)

    def close_open_session_coverages(
        self,
        claim: StreamClaim,
        *,
        closing_session_event_id: str,
        reason: str,
    ) -> int:
        """Conservatively close coverage left open by an interrupted worker.

        Recovery never extends the proven interval across collector downtime.  It
        closes each latest open revision at its last already-canonicalized event;
        a later connection must establish a new coverage interval.
        """

        with db.session() as session:
            self._require_fence(session, claim)
            rows = session.execute(
                text(
                    """
                    SELECT DISTINCT ON (interval_id) *
                    FROM market.stream_coverage_interval_versions
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    ORDER BY interval_id, revision DESC
                    """
                ),
                {
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                },
            ).mappings().all()
        closed = 0
        for row in rows:
            if str(row["status"]) != "open_valid":
                continue
            coverage = TradeCoverageIntervalVersion(
                interval_id=str(row["interval_id"]),
                revision=int(row["revision"]) + 1,
                definition_id=str(row["definition_id"]),
                session_id=str(row["session_id"]),
                connection_epoch=int(row["connection_epoch"]),
                provider_product_id=str(row["provider_product_id"]),
                channel=str(row["channel"]),
                status="closed_valid",
                ordering_assurance=str(row["ordering_assurance"]),
                archive_status=str(row["archive_status"]),
                opening_raw_record_id=str(row["opening_raw_record_id"]),
                opening_receive_ordinal=int(row["opening_receive_ordinal"]),
                opening_effective_at=_utc(row["opening_effective_at"]),
                last_raw_record_id=str(row["last_raw_record_id"]),
                last_receive_ordinal=int(row["last_receive_ordinal"]),
                last_effective_at=_utc(row["last_effective_at"]),
                closing_raw_record_id=str(row["last_raw_record_id"]),
                closing_receive_ordinal=int(row["last_receive_ordinal"]),
                closing_effective_at=_utc(row["last_effective_at"]),
                canonicalization_watermark_ordinal=int(
                    row["canonicalization_watermark_ordinal"]
                ),
                archive_complete_through_ordinal=int(
                    row["archive_complete_through_ordinal"]
                ),
                known_at=datetime.now(UTC),
                first_provider_sequence_num=row["first_provider_sequence_num"],
                last_provider_sequence_num=row["last_provider_sequence_num"],
                gap_quality_event_ids=tuple(row["gap_quality_event_ids"] or ()),
                opening_evidence=dict(row["opening_evidence"] or {}),
                closing_evidence={
                    "reason": str(reason),
                    "collector_restart_recovery": True,
                    "closed_at_last_proven_event": True,
                },
            )
            self.append_coverage_version(
                claim,
                coverage=coverage,
                opening_session_event_id=str(row["opening_session_event_id"]),
                closing_session_event_id=str(closing_session_event_id),
            )
            closed += 1
        return closed

    def record_quality_event(
        self,
        claim: StreamClaim,
        *,
        connection_epoch: int,
        receive_ordinal: int,
        channel: str,
        classification: str,
        reason: str,
        detected_at: datetime,
        raw_record_id: Optional[str] = None,
        coverage_interval_id: Optional[str] = None,
        sequence_before: Optional[int] = None,
        sequence_after: Optional[int] = None,
        evidence: Optional[Mapping[str, Any]] = None,
        _session=None,
    ) -> str:
        normalized = normalize_stream_quality_classification(classification)
        detected = _utc(detected_at)
        evidence_hash = stream_quality_event_hash(
            session_id=claim.session_id, product_id=claim.provider_product_id,
            channel=channel, receive_ordinal=receive_ordinal, classification=normalized,
            reason=reason, sequence_before=sequence_before, sequence_after=sequence_after,
            raw_record_id=raw_record_id, evidence=evidence,
        )
        event_id = f"msq_{evidence_hash}"
        with (db.session() if _session is None else nullcontext(_session)) as session:
            self._require_fence(session, claim)
            session.execute(
                text(
                    """
                    INSERT INTO market.stream_quality_events (
                        id, definition_id, session_id, connection_epoch,
                        provider_product_id, channel, receive_ordinal,
                        classification, sequence_before, sequence_after,
                        reason, detected_at, known_at, raw_record_id,
                        coverage_interval_id, series_id, evidence_hash, evidence
                    ) VALUES (
                        :id, :definition_id, :session_id, :epoch, :product_id,
                        :channel, :receive_ordinal, :classification,
                        :sequence_before, :sequence_after, :reason, :detected_at,
                        :known_at, :raw_record_id, :coverage_interval_id,
                        :series_id, :evidence_hash, CAST(:evidence AS jsonb)
                    ) ON CONFLICT (
                        session_id, provider_product_id, channel,
                        receive_ordinal, classification, evidence_hash
                    ) DO NOTHING
                    """
                ),
                {
                    "id": event_id,
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                    "epoch": int(connection_epoch),
                    "product_id": claim.provider_product_id,
                    "channel": str(channel),
                    "receive_ordinal": int(receive_ordinal),
                    "classification": normalized,
                    "sequence_before": sequence_before,
                    "sequence_after": sequence_after,
                    "reason": str(reason),
                    "detected_at": detected,
                    "known_at": detected,
                    "raw_record_id": raw_record_id,
                    "coverage_interval_id": coverage_interval_id,
                    "series_id": claim.series_id,
                    "evidence_hash": evidence_hash,
                    "evidence": _json(evidence),
                },
            )
        return event_id

    def book_segment_publication(
        self, *, definition_id: str, session_id: str, connection_epoch: int, spool_segment_id: str,
    ) -> Optional[Mapping[str, Any]]:
        """Read one unambiguous, content-checked capture receipt for replay."""
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT e.*, m.id AS original_id, m.record_count AS original_count,
                           m.content_fingerprint AS original_hash
                    FROM market.stream_session_events e
                    LEFT JOIN market.raw_archive_manifests m
                      ON m.id = (e.evidence ->> 'manifest_id')
                     AND m.definition_id = e.definition_id AND m.session_id = e.session_id
                     AND m.connection_epoch = e.connection_epoch
                     AND m.spool_segment_id = :spool_segment_id
                    WHERE e.definition_id = :definition_id AND e.session_id = :session_id
                      AND e.connection_epoch = :connection_epoch
                      AND e.event_type = 'book_segment_canonicalized'
                      AND e.evidence ->> 'spool_segment_id' = :spool_segment_id
                    LIMIT 2
                    """
                ),
                dict(definition_id=definition_id, session_id=session_id,
                     connection_epoch=connection_epoch, spool_segment_id=spool_segment_id),
            ).mappings().all()
        if len(rows) > 1:
            raise RuntimeError("market_book_replay_invalid: ambiguous publication receipt")
        if not rows:
            return None
        row = rows[0]
        verify_session_event_identity(row)
        return dict(row)

    def list_session_quality_events(
        self, *, definition_id: str, session_id: str
    ) -> list[dict[str, Any]]:
        """Return the immutable quality timeline used by deterministic replay."""

        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT *
                    FROM market.stream_quality_events
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    ORDER BY connection_epoch, receive_ordinal,
                             detected_at, classification, id
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                },
            ).mappings().all()
        return [dict(row) for row in rows]

    @staticmethod
    def _collection_fence(claim: StreamClaim) -> dict[str, Any]:
        return {
            "fence_kind": "stream",
            "definition_id": claim.definition_id,
            "definition_generation": claim.definition_generation,
            "source_id": claim.source_id,
            "owner_id": claim.owner_id,
            "lease_token": claim.lease_token,
            "lease_generation": claim.lease_generation,
        }

    @staticmethod
    def _canonical_heads(
        *,
        series_id: int,
        observation_keys: Sequence[str],
    ) -> dict[str, Mapping[str, Any]]:
        if not observation_keys:
            return {}
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT DISTINCT ON (observation_key)
                           observation_key, material_hash, row_hash,
                           market_commit_seq
                    FROM market.fact_versions
                    WHERE series_id = :series_id
                      AND observation_key = ANY(:observation_keys)
                    ORDER BY observation_key, revision DESC
                    """
                ),
                {
                    "series_id": int(series_id),
                    "observation_keys": list(observation_keys),
                },
            ).mappings().all()
            heads = {str(row["observation_key"]): dict(row) for row in rows}
            missing = sorted(set(observation_keys) - heads.keys())
            if missing and _cold_enabled(session):
                cold = canonical_fact_storage_repository.cold_history(session)
                for key, row in cold.latest_for_keys(session, series_id=int(series_id), keys=missing).items():
                    heads[key] = {name: row[name] for name in (
                        "observation_key", "material_hash", "row_hash", "market_commit_seq",
                    )}
        return heads

    @staticmethod
    def _resolve_derived_source_id(series_id: int) -> int:
        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT min(source_bounds.min_source_id) AS min_source_id,
                           max(source_bounds.max_source_id) AS max_source_id
                    FROM market.series AS derived_series
                    JOIN market.series AS trade_series
                      ON trade_series.instrument_id = derived_series.instrument_id
                     AND trade_series.fact_type = 'market.trade'
                    JOIN LATERAL (
                        SELECT min(facts.source_id) AS min_source_id,
                               max(facts.source_id) AS max_source_id
                        FROM market.fact_versions AS facts
                        WHERE facts.series_id = trade_series.id
                    ) AS source_bounds
                      ON source_bounds.min_source_id IS NOT NULL
                    WHERE derived_series.id = :series_id
                    """
                ),
                {"series_id": int(series_id)},
            ).mappings().one()
            source_ids = {value for value in (row["min_source_id"], row["max_source_id"]) if value is not None}
            if _cold_enabled(session) and len(source_ids) < 2:
                cold = canonical_fact_storage_repository.cold_history(session)
                source_ids.update(cold.trade_source_ids(session, derived_series_id=int(series_id)))
        min_source_id = min(source_ids, default=None)
        max_source_id = max(source_ids, default=None)
        if min_source_id is None or min_source_id != max_source_id:
            source_count = "0" if min_source_id is None else ">1"
            raise RuntimeError(
                "market_trade_flow_source_invalid: expected exactly one canonical "
                f"upstream trade source series_id={int(series_id)} "
                f"source_count={source_count}"
            )
        return int(min_source_id)

    def ingest_trades(
        self,
        claim: StreamClaim,
        *,
        facts: Iterable[MarketTradeFact],
        require_archive_mapping: bool = True,
    ) -> TradeIngestionOutcome:
        """Publish immutable trades with live acknowledged raw references.

        require_archive_mapping selects the early, stream-specific diagnostic.
        It cannot bypass the shared canonical writer's lifetime admission.
        """
        rows = sorted(
            facts,
            key=lambda item: (
                item.provider_event_time,
                item.provider_sequence_num
                if item.provider_sequence_num is not None
                else 2**63,
                item.receive_ordinal,
                item.event_ordinal,
                item.trade_ordinal,
                item.provider_trade_id,
            ),
        )
        if not rows:
            return TradeIngestionOutcome(
                requested_count=0,
                inserted_count=0,
                noop_count=0,
                max_commit_seq=0,
                records=(),
            )

        with db.session() as session:
            # Admission precedes both source-holder reads and the lease lock.
            from .market_lifecycle import market_storage_lifecycle_repository
            market_storage_lifecycle_repository.acquire_publication_lock(session)
            self._require_fence(session, claim, raw_mapping_access=require_archive_mapping)
            for fact in rows:
                if fact.provider_product_id != claim.provider_product_id:
                    raise ValueError(
                        "market_trade_ingest_invalid: product scope mismatch"
                    )
                if require_archive_mapping:
                    mapped = session.execute(
                        text(
                            """
                            SELECT 1
                            FROM market.raw_archive_record_mappings
                            WHERE raw_record_id = :raw_record_id
                            LIMIT 1
                            """
                        ),
                        {"raw_record_id": fact.raw_record_id},
                    ).first()
                    if mapped is None:
                        raise ValueError(
                            "market_trade_archive_pending: canonical publication "
                            "requires acknowledged mapping"
                        )

        source = market_data_repo.get_source_identity(claim.source_id)
        canonical = [
            canonicalize_market_trade(
                fact,
                source=source,
                provenance={
                    "stream_definition_id": claim.definition_id,
                    "stream_session_id": claim.session_id,
                },
            )
            for fact in rows
        ]
        canonical_by_key: dict[str, Any] = {}
        batch_noop_count = 0
        for fact in canonical:
            prior = canonical_by_key.get(fact.observation_key)
            if prior is None:
                canonical_by_key[fact.observation_key] = fact
                continue
            if prior.material_hash != fact.material_hash:
                raise MarketTradeConflictError(
                    "market_trade_conflict: same provider trade ID has divergent "
                    f"material product_id={fact.external_event_group_key} "
                    f"trade_id={fact.external_event_key}"
                )
            batch_noop_count += 1
        canonical = list(canonical_by_key.values())
        keys = [fact.observation_key for fact in canonical]
        heads = self._canonical_heads(
            series_id=claim.series_id,
            observation_keys=keys,
        )
        pending = []
        noop_count = batch_noop_count
        for fact in canonical:
            head = heads.get(fact.observation_key)
            if head is None:
                pending.append(fact)
                continue
            if str(head["material_hash"]) != fact.material_hash:
                raise MarketTradeConflictError(
                    "market_trade_conflict: same provider trade ID has divergent "
                    f"material product_id={fact.external_event_group_key} "
                    f"trade_id={fact.external_event_key}"
                )
            noop_count += 1

        if not pending:
            return TradeIngestionOutcome(
                requested_count=len(rows),
                inserted_count=0,
                noop_count=noop_count,
                max_commit_seq=max(
                    (int(row["market_commit_seq"]) for row in heads.values()),
                    default=0,
                ),
                records=(),
            )

        outcome = market_data_repo.ingest_facts(
            series_id=claim.series_id,
            source_id=claim.source_id,
            facts=pending,
            request={
                "operation": "market_trade_stream_canonicalization",
                "definition_id": claim.definition_id,
                "session_id": claim.session_id,
            },
            source_revision=claim.contract_version,
            allow_corrections=False,
            collection_fence=self._collection_fence(claim),
        )
        pending_keys = {fact.observation_key for fact in pending}
        stored = market_data_repo.read_facts(
            series_id=claim.series_id,
            start=min(fact.observation_time for fact in pending),
            end=max(fact.observation_time for fact in pending)
            + timedelta(microseconds=1),
            as_of_commit_seq=outcome.max_commit_seq,
        )
        records = tuple(
            decode_market_trade_record(record)
            for record in stored
            if record.fact.observation_key in pending_keys
        )
        if len(records) != outcome.inserted_count:
            raise RuntimeError(
                "market_trade_ingest_corrupt: canonical write/read count mismatch "
                f"expected={outcome.inserted_count} actual={len(records)}"
            )
        return TradeIngestionOutcome(
            requested_count=len(rows),
            inserted_count=outcome.inserted_count,
            noop_count=noop_count + outcome.noop_count,
            max_commit_seq=outcome.max_commit_seq,
            records=records,
        )

    def read_trades(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[MarketTradeRecord]:
        records = [
            decode_market_trade_record(record)
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        ]
        return sorted(
            records,
            key=lambda record: (
                record.fact.provider_event_time,
                record.fact.provider_sequence_num
                if record.fact.provider_sequence_num is not None
                else 2**63,
                record.fact.receive_ordinal,
                record.fact.event_ordinal,
                record.fact.trade_ordinal,
                record.fact.provider_trade_id,
            ),
        )

    def ingest_aggregates(
        self,
        *,
        series_id: int,
        facts: Iterable[TradeFlowAggregateFact],
        aggregation_version: str = "market.trade_flow.v1",
    ) -> AggregateIngestionOutcome:
        ordered = sorted(
            facts,
            key=lambda fact: (
                fact.bucket_start,
                fact.interval_seconds,
                fact.known_at,
            ),
        )
        if not ordered:
            return AggregateIngestionOutcome(
                inserted_count=0,
                noop_count=0,
                max_commit_seq=0,
                records=(),
            )
        source_id = self._resolve_derived_source_id(int(series_id))
        source = market_data_repo.get_source_identity(source_id)
        canonical = [
            canonicalize_trade_flow(
                fact,
                source=source,
                aggregation_version=aggregation_version,
                provenance={"source_kind": "canonical_market_trade_aggregation"},
            )
            for fact in ordered
        ]
        keys = [fact.observation_key for fact in canonical]
        if len(keys) != len(set(keys)):
            raise ValueError(
                "market_trade_flow_ingest_invalid: duplicate canonical "
                "observation key"
            )
        heads = self._canonical_heads(
            series_id=int(series_id),
            observation_keys=keys,
        )
        pending = [
            fact
            for fact in canonical
            if (
                fact.observation_key not in heads
                or str(heads[fact.observation_key]["material_hash"])
                != fact.material_hash
            )
        ]
        noop_count = len(canonical) - len(pending)
        if not pending:
            return AggregateIngestionOutcome(
                inserted_count=0,
                noop_count=noop_count,
                max_commit_seq=max(
                    (int(row["market_commit_seq"]) for row in heads.values()),
                    default=0,
                ),
                records=(),
            )

        outcome = market_data_repo.ingest_facts(
            series_id=int(series_id),
            source_id=source_id,
            facts=pending,
            request={
                "operation": "market_trade_flow_materialization",
                "aggregation_version": str(aggregation_version),
            },
            source_revision=str(aggregation_version),
            allow_corrections=True,
        )
        pending_keys = {fact.observation_key for fact in pending}
        stored = market_data_repo.read_facts(
            series_id=int(series_id),
            start=min(fact.observation_time for fact in pending),
            end=max(fact.observation_time for fact in pending)
            + timedelta(microseconds=1),
            as_of_commit_seq=outcome.max_commit_seq,
        )
        records = tuple(
            decode_trade_flow_record(record)
            for record in stored
            if record.fact.observation_key in pending_keys
        )
        written_count = outcome.inserted_count + outcome.corrected_count
        if len(records) != written_count:
            raise RuntimeError(
                "market_trade_flow_ingest_corrupt: canonical write/read count "
                f"mismatch expected={written_count} actual={len(records)}"
            )
        return AggregateIngestionOutcome(
            inserted_count=written_count,
            noop_count=noop_count + outcome.noop_count,
            max_commit_seq=outcome.max_commit_seq,
            records=records,
        )

    def read_aggregates(
        self,
        *,
        series_id: int,
        interval_seconds: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[TradeFlowAggregateRecord]:
        records = [
            decode_trade_flow_record(record)
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        ]
        invalid = [
            record.fact.interval_seconds
            for record in records
            if record.fact.interval_seconds != int(interval_seconds)
        ]
        if invalid:
            raise RuntimeError(
                "market_trade_flow_read_corrupt: interval disagrees with series "
                f"series_id={int(series_id)} requested={int(interval_seconds)} "
                f"actual={invalid[0]}"
            )
        return sorted(records, key=lambda record: record.fact.bucket_start)

    def prepare_level2_raw_prefix(self, claim, *, prefix, object_store, temporary_directory, check_budget):
        """Verify and commit one raw prefix interval under the current stream claim."""
        from market_data.archive import RawArchiveReadLimits
        from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
        from . import fact_references
        from .fact_book_prefix import prepare_next_book_prefix_range
        from .market_lifecycle import market_storage_lifecycle_repository

        if ("level2" not in claim.channels or any(prefix.get(name) != getattr(claim, name)
                for name in ("definition_id", "session_id", "provider_product_id"))):
            raise ValueError("market_l2_prefix_claim_mismatch")
        limits = ArchiveVerificationLimits(max_objects=5_000, max_bytes=1024**3)
        with db.session() as session:
            session.execute(text("SET LOCAL statement_timeout = '5s'"))
            market_storage_lifecycle_repository.acquire_publication_lock(session)
            check_budget()
            progress = prepare_next_book_prefix_range(
                session, prefix=prefix, object_store=object_store,
                byte_verifier=ArchiveVerificationBatch(object_store, limits=limits, check_budget=check_budget),
                limits=RawArchiveReadLimits(), max_mapping_rows=fact_references.RAW_REFERENCE_MAPPING_LIMIT,
                max_objects=limits.max_objects, check_budget=check_budget, identity_spool_directory=temporary_directory,
            )
            # A stale worker may read and verify bytes but cannot persist a
            # hold. Take the lease row for the final commit only, so this
            # archive work does not prevent heartbeats.
            self._require_fence(session, claim)
            check_budget()
        return progress

    def ingest_book_facts(
        self,
        claim: StreamClaim,
        *,
        snapshots: Iterable[L2SnapshotFact],
        batches: Iterable[L2MutationBatchFact],
        validity_versions: Iterable[BookValidityIntervalVersion],
        lifecycle: BookLifecycle,
        final_validity_interval_id: Optional[str],
        checkpoint_id: Optional[str],
        final_state_hash: Optional[str],
        final_connection_epoch: int,
        final_receive_ordinal: int,
        final_event_ordinal: int,
        final_sequence_num: Optional[int],
        source_segment: dict | None = None,
    ) -> BookIngestionOutcome:
        """Persist canonical book Facts and operational state atomically."""

        snapshot_rows = sorted(
            snapshots,
            key=lambda row: (
                row.event.position.receive_ordinal,
                row.event.position.event_ordinal,
            ),
        )
        batch_rows = sorted(
            batches,
            key=lambda row: (
                row.event.position.receive_ordinal,
                row.event.position.event_ordinal,
            ),
        )
        validity_rows = sorted(
            validity_versions, key=lambda row: (row.interval_id, row.revision)
        )
        source = market_data_repo.get_source_identity(claim.source_id)
        canonical_provenance = {
            "stream_definition_id": claim.definition_id,
            "stream_session_id": claim.session_id,
        }
        canonical_snapshots = [
            canonicalize_l2_snapshot(
                fact,
                source=source,
                provenance=canonical_provenance,
            )
            for fact in snapshot_rows
        ]
        canonical_batches = [
            canonicalize_l2_mutation_batch(
                fact,
                source=source,
                provenance=canonical_provenance,
            )
            for fact in batch_rows
        ]
        observation_keys = [
            fact.observation_key
            for fact in (*canonical_snapshots, *canonical_batches)
        ]
        if len(observation_keys) != len(set(observation_keys)):
            raise ValueError(
                "market_l2_ingest_invalid: duplicate canonical observation key"
            )

        inserted_snapshots = 0
        noop_snapshots = 0
        inserted_batches = 0
        noop_batches = 0
        inserted_validity = 0
        max_commit_seq = 0
        with db.session() as session:
            from .market_lifecycle import market_storage_lifecycle_repository
            market_storage_lifecycle_repository.acquire_publication_lock(session)
            self._require_fence(session, claim, raw_mapping_access=True)
            from .book_segments import admit_segment, is_segment_session
            segmented = is_segment_session(session, session_id=claim.session_id)
            if segmented != claim.segmented_book or segmented != (source_segment is not None):
                raise MarketStructureOwnershipError("market_book_segment_policy_changed")
            if segmented:
                from market_data.book_certification import book_contract
                evidence = source_segment["evidence"]
                if evidence["contract"] != book_contract(claim):
                    raise MarketStructureOwnershipError("market_book_source_contract_changed")
                facts = sorted((*canonical_snapshots, *canonical_batches), key=lambda fact: (
                    fact.provenance["_qt_l2_evidence"]["receive_ordinal"],
                    fact.provenance["_qt_l2_evidence"]["event_ordinal"],
                ))
                if (any(row.series_id != claim.series_id for row in (*snapshot_rows, *batch_rows))
                        or evidence["state_hash"] != final_state_hash
                        or evidence["lifecycle"] != lifecycle.value
                        or evidence["checkpoint_ids"] != [item["checkpoint"].checkpoint_id
                                                          for item in source_segment["checkpoints"]]
                        or sorted(evidence["validity_ids"]) != sorted(row.version_id for row in validity_rows)):
                    raise ValueError("market_book_segment_evidence_conflict")
                for item in source_segment["checkpoints"]:
                    self.commit_book_checkpoint(claim, **item, _session=session)
                inserted, max_commit_seq = admit_segment(
                    session, claim=claim, manifest_id=source_segment["manifest_id"],
                    facts=tuple(facts), evidence=evidence,
                )
                if not inserted:
                    return BookIngestionOutcome(0, len(snapshot_rows), 0, len(batch_rows), 0, max_commit_seq)
                inserted_snapshots, inserted_batches = len(snapshot_rows), len(batch_rows)
            else:
                for fact in (*snapshot_rows, *batch_rows):
                    if fact.series_id != claim.series_id:
                        raise ValueError(
                            "market_l2_ingest_invalid: canonical Fact series mismatch"
                        )
                    mapped = session.execute(
                        text(
                            "SELECT 1 FROM market.raw_archive_record_mappings "
                            "WHERE raw_record_id = :raw_record_id LIMIT 1"
                        ),
                        {"raw_record_id": fact.event.raw_record_id},
                    ).scalar_one_or_none()
                    if mapped is None:
                        raise ValueError(
                            "market_l2_archive_incomplete: raw record is not acknowledged"
                        )

                if canonical_snapshots:
                    outcome = market_data_repo.ingest_l2_book_facts_in_session(
                        session,
                        series_id=claim.series_id,
                        source_id=claim.source_id,
                        facts=canonical_snapshots,
                        request={
                            "operation": "market_l2_snapshot_stream_canonicalization",
                            "definition_id": claim.definition_id,
                            "session_id": claim.session_id,
                        },
                        source_revision=claim.contract_version,
                        allow_corrections=False,
                        collection_fence=self._collection_fence(claim),
                    )
                    if (
                        outcome.corrected_count != 0
                        or outcome.inserted_count + outcome.noop_count
                        != len(canonical_snapshots)
                    ):
                        raise RuntimeError(
                            "market_l2_ingest_corrupt: canonical snapshot outcome mismatch"
                        )
                    inserted_snapshots = outcome.inserted_count
                    noop_snapshots = outcome.noop_count
                    max_commit_seq = max(max_commit_seq, outcome.max_commit_seq)

                if canonical_batches:
                    batch_outcome = market_data_repo.ingest_l2_book_facts_in_session(
                        session,
                        series_id=claim.series_id,
                        source_id=claim.source_id,
                        facts=canonical_batches,
                        request={
                            "operation": "market_l2_mutation_stream_canonicalization",
                            "definition_id": claim.definition_id,
                            "session_id": claim.session_id,
                        },
                        source_revision=claim.contract_version,
                        allow_corrections=False,
                        collection_fence=self._collection_fence(claim),
                    )
                    if (
                        batch_outcome.corrected_count != 0
                        or batch_outcome.inserted_count + batch_outcome.noop_count
                        != len(canonical_batches)
                    ):
                        raise RuntimeError(
                            "market_l2_ingest_corrupt: canonical mutation outcome mismatch"
                        )
                    inserted_batches = batch_outcome.inserted_count
                    noop_batches = batch_outcome.noop_count
                    max_commit_seq = max(
                        max_commit_seq,
                        batch_outcome.max_commit_seq,
                    )

            for validity in validity_rows:
                inserted_validity += _insert_book_validity(session, validity)

            if segmented:
                _increment_book_operational_rollup(
                    session, series_id=claim.series_id, snapshot_delta=inserted_snapshots,
                    batch_delta=inserted_batches,
                    mutation_delta=sum(len(row.event.mutations) for row in batch_rows),
                    fact_high_water_commit_seq=max_commit_seq,
                )
                for quality, link in source_segment["quality"]:
                    quality_id = self.record_quality_event(claim, **quality, _session=session)
                    if link:
                        self.link_book_quality_event(
                            claim, quality_event_id=quality_id, **link, _session=session)
                self.append_session_event(
                    claim, event_ordinal=source_segment["event_ordinal"],
                    connection_epoch=final_connection_epoch, event_type="book_segment_canonicalized",
                    occurred_at=datetime.fromisoformat(evidence["known_at"]),
                    evidence={**source_segment["completion"], "book_ingest_commit_seq": max_commit_seq},
                    _session=session,
                )
            else:
                _advance_book_fact_rollup(
                    session, series_id=claim.series_id,
                    expected_new_fact_count=inserted_snapshots + inserted_batches,
                )

            session.execute(
                text(
                    """
                    INSERT INTO market.book_reconstruction_state (
                        series_id, definition_id, session_id, connection_epoch,
                        lifecycle, validity_interval_id, checkpoint_id,
                        provider_sequence_num, receive_ordinal, event_ordinal,
                        state_hash, lease_generation, updated_at
                    ) VALUES (
                        :series_id, :definition_id, :session_id, :connection_epoch,
                        :lifecycle, :validity_interval_id, :checkpoint_id,
                        :sequence_num, :receive_ordinal, :event_ordinal,
                        :state_hash, :lease_generation, now()
                    ) ON CONFLICT (series_id) DO UPDATE SET
                        definition_id = EXCLUDED.definition_id,
                        session_id = EXCLUDED.session_id,
                        connection_epoch = EXCLUDED.connection_epoch,
                        lifecycle = EXCLUDED.lifecycle,
                        validity_interval_id = EXCLUDED.validity_interval_id,
                        checkpoint_id = EXCLUDED.checkpoint_id,
                        provider_sequence_num = EXCLUDED.provider_sequence_num,
                        receive_ordinal = EXCLUDED.receive_ordinal,
                        event_ordinal = EXCLUDED.event_ordinal,
                        state_hash = EXCLUDED.state_hash,
                        lease_generation = EXCLUDED.lease_generation,
                        updated_at = EXCLUDED.updated_at
                    """
                ),
                {
                    "series_id": claim.series_id,
                    "definition_id": claim.definition_id,
                    "session_id": claim.session_id,
                    "connection_epoch": int(final_connection_epoch),
                    "lifecycle": lifecycle.value,
                    "validity_interval_id": final_validity_interval_id,
                    "checkpoint_id": checkpoint_id,
                    "sequence_num": final_sequence_num,
                    "receive_ordinal": int(final_receive_ordinal),
                    "event_ordinal": int(final_event_ordinal),
                    "state_hash": final_state_hash,
                    "lease_generation": claim.lease_generation,
                },
            )
        return BookIngestionOutcome(
            inserted_snapshot_count=inserted_snapshots,
            noop_snapshot_count=noop_snapshots,
            inserted_batch_count=inserted_batches,
            noop_batch_count=noop_batches,
            inserted_validity_count=inserted_validity,
            max_commit_seq=max_commit_seq,
        )

    def commit_book_checkpoint(
        self,
        claim: StreamClaim,
        *,
        checkpoint: BookCheckpointFact,
        encoded: EncodedBookCheckpoint,
        acknowledgement: ArchiveObjectAcknowledgement,
        source_manifest_ids: Sequence[str],
        _session=None,
    ) -> bool:
        if (
            claim.contract_version != L2_BOOK_FACT_VERSION
            or int(checkpoint.series_id) != int(claim.series_id)
            or checkpoint.source_position.definition_id != claim.definition_id
            or checkpoint.source_position.session_id != claim.session_id
            or checkpoint.source_position.provider_product_id
            != claim.provider_product_id
        ):
            raise ValueError(
                "market_book_checkpoint_commit_invalid: checkpoint scope "
                "disagrees with stream claim"
            )
        if (
            checkpoint.checkpoint_id != encoded.checkpoint_id
            or encoded.sha256 != acknowledgement.sha256
            or encoded.byte_count != acknowledgement.byte_count
            or encoded.content_fingerprint != checkpoint.content_fingerprint
        ):
            raise ValueError("market_book_checkpoint_commit_invalid: acknowledgement mismatch")
        manifests = tuple(dict.fromkeys(str(value) for value in source_manifest_ids))
        if not manifests:
            raise ValueError("market_book_checkpoint_commit_invalid: source manifests required")
        with (db.session() if _session is None else nullcontext(_session)) as session:
            self._require_fence(session, claim)
            _require_book_operational_rollup(
                session,
                series_id=checkpoint.series_id,
                phase="checkpoint_commit",
            )
            source_count = int(
                session.execute(
                    text(
                        """
                        SELECT count(*)
                        FROM market.raw_archive_manifests AS manifests
                        WHERE manifests.definition_id = :definition_id
                          AND manifests.session_id = :session_id
                          AND manifests.connection_epoch = :connection_epoch
                          AND manifests.first_receive_ordinal <= :receive_ordinal
                          AND manifests.last_receive_ordinal >= :receive_ordinal
                          AND manifests.id = ANY(:manifest_ids)
                          AND EXISTS (
                              SELECT 1
                              FROM market.raw_archive_ranges AS ranges
                              WHERE ranges.manifest_id = manifests.id
                                AND ranges.provider_product_id =
                                    :provider_product_id
                          )
                        """
                    ),
                    {
                        "definition_id": claim.definition_id,
                        "session_id": claim.session_id,
                        "connection_epoch": (
                            checkpoint.source_position.connection_epoch
                        ),
                        "receive_ordinal": (
                            checkpoint.source_position.receive_ordinal
                        ),
                        "provider_product_id": claim.provider_product_id,
                        "manifest_ids": list(manifests),
                    },
                ).scalar_one()
            )
            if source_count != len(manifests):
                raise ValueError(
                    "market_book_checkpoint_archive_incomplete: source manifest is not acknowledged"
                )
            inserted = session.execute(
                text(
                    """
                    INSERT INTO market.book_checkpoint_manifests (
                        id, series_id, validity_interval_id,
                        reconstruction_version, product_definition_version_id,
                        provider_size_unit, session_id, connection_epoch,
                        provider_sequence_num, receive_ordinal, event_ordinal,
                        effective_at, known_at, state_hash, object_uri,
                        object_key, object_sha256, content_fingerprint, format,
                        compression, schema_version, byte_count, level_count,
                        bid_level_count, ask_level_count,
                        mutation_count_since_prior, source_manifest_ids,
                        acknowledged_at
                    ) VALUES (
                        :id, :series_id, :validity_interval_id,
                        :reconstruction_version, :product_definition_id,
                        :size_unit, :session_id, :epoch, :sequence_num,
                        :receive_ordinal, :event_ordinal, :effective_at,
                        :known_at, :state_hash, :object_uri, :object_key,
                        :object_sha256, :content_fingerprint, :format,
                        :compression, :schema_version, :byte_count,
                        :level_count, :bid_count, :ask_count, :mutation_count,
                        CAST(:manifest_ids AS jsonb), :acknowledged_at
                    ) ON CONFLICT (id) DO NOTHING RETURNING id
                    """
                ),
                {
                    "id": checkpoint.checkpoint_id,
                    "series_id": checkpoint.series_id,
                    "validity_interval_id": checkpoint.validity_interval_id,
                    "reconstruction_version": BOOK_RECONSTRUCTION_VERSION,
                    "product_definition_id": checkpoint.product_definition_version_id,
                    "size_unit": checkpoint.provider_size_unit.value,
                    "session_id": checkpoint.source_position.session_id,
                    "epoch": checkpoint.source_position.connection_epoch,
                    "sequence_num": checkpoint.source_position.provider_sequence_num,
                    "receive_ordinal": checkpoint.source_position.receive_ordinal,
                    "event_ordinal": checkpoint.source_position.event_ordinal,
                    "effective_at": checkpoint.effective_at,
                    "known_at": checkpoint.known_at,
                    "state_hash": checkpoint.state_hash,
                    "object_uri": acknowledgement.object_uri,
                    "object_key": acknowledgement.object_key,
                    "object_sha256": acknowledgement.sha256,
                    "content_fingerprint": encoded.content_fingerprint,
                    "format": BOOK_CHECKPOINT_FORMAT,
                    "compression": BOOK_CHECKPOINT_COMPRESSION,
                    "schema_version": BOOK_CHECKPOINT_SCHEMA_VERSION,
                    "byte_count": encoded.byte_count,
                    "level_count": encoded.level_count,
                    "bid_count": len(checkpoint.bids),
                    "ask_count": len(checkpoint.asks),
                    "mutation_count": checkpoint.mutation_count_since_prior,
                    "manifest_ids": _json(list(manifests)),
                    "acknowledged_at": acknowledgement.acknowledged_at,
                },
            ).scalar_one_or_none()
        return inserted is not None

    def link_book_quality_event(
        self,
        claim: StreamClaim,
        *,
        quality_event_id: str,
        validity_interval_id: str,
        link_role: str,
        known_at: datetime,
        _session=None,
    ) -> None:
        with (db.session() if _session is None else nullcontext(_session)) as session:
            self._require_fence(session, claim)
            session.execute(
                text(
                    """
                    INSERT INTO market.book_quality_event_links (
                        quality_event_id, validity_interval_id, link_role,
                        known_at
                    ) VALUES (
                        :quality_event_id, :interval_id, :link_role, :known_at
                    ) ON CONFLICT DO NOTHING
                    """
                ),
                {
                    "quality_event_id": quality_event_id,
                    "interval_id": validity_interval_id,
                    "link_role": str(link_role),
                    "known_at": _utc(known_at),
                },
            )

    def reconcile_book_replay(
        self,
        *,
        definition_id: str,
        session_id: str,
        snapshot_ids: Sequence[str],
        batch_ids: Sequence[str],
        final_state_hash: Optional[str],
        restart_closures: Sequence[BookValidityIntervalVersion] = (),
    ) -> dict[str, Any]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            # Neither v1 quality identity includes time. A retry after the
            # validity commit must not shift a previously recorded closure.
            if restart_closures:
                expected = {
                    v.version_id: (v.interval_id, v.closing_quality_hash, v.known_at,
                                   v.closing_effective_at, v.closing_position.connection_epoch,
                                   v.closing_position.receive_ordinal, v.closing_position.event_ordinal,
                                   v.closing_position.provider_sequence_num, v.last_state_hash)
                    for v in restart_closures
                }
                stored = session.execute(text("""
                    SELECT id, interval_id, closing_quality_hash, known_at, closing_effective_at,
                           closing_connection_epoch, closing_receive_ordinal, closing_event_ordinal,
                           closing_sequence_num, last_state_hash
                    FROM market.book_validity_interval_versions
                    WHERE id = ANY(:ids) AND status = 'closed_invalidated'
                      AND opening_session_id = :session_id AND closing_session_id = :session_id
                """), {"ids": list(expected), "session_id": session_id})
                if {row[0]: tuple(row[1:]) for row in stored} != expected:
                    raise RuntimeError("market_book_replay_reconciliation_failed: restart closure mismatch")
            ordered = {"snapshot": [], "update": []}
            terminal = None
            claimed = {}

            def add(row, *, from_cold=False):
                nonlocal terminal
                evidence = row["provenance"].get("_qt_l2_evidence", {})
                if evidence.get("definition_id") != definition_id or evidence.get("session_id") != session_id:
                    if from_cold:
                        raise RuntimeError(f"market_book_cold_session_mismatch: fact_version_id={row['id']}")
                    return
                if row["id"] in claimed:
                    if claimed[row["id"]] != row["row_hash"]:
                        raise RuntimeError(f"market_book_replay_overlap_mismatch: fact_version_id={row['id']}")
                    return
                claimed[row["id"]] = row["row_hash"]
                if len(claimed) > len(snapshot_ids) + len(batch_ids):
                    raise RuntimeError("market_book_replay_reconciliation_failed: extra canonical event")
                event_type = row["payload"]["event_type"]
                if event_type in ordered:
                    position = tuple(int(evidence[key]) for key in ("connection_epoch", "receive_ordinal", "event_ordinal"))
                    ordered[event_type].append((position, str(row["external_event_component_key"])))
                    if terminal is None or position > terminal["position"]:
                        terminal = {
                            "position": position, "series_id": row["series_id"],
                            "interval_id": row["payload"]["validity_interval_id"],
                            "state_hash": row["payload"]["after_state_hash"],
                        }

            # Canonical L2 observation keys carry this exact source prefix.
            # Check the hydrated provenance too; the key is a lookup bound,
            # never substitute evidence for another definition/session.
            with canonical_fact_storage_repository.stream_rows_by_ids(session, text("""
                SELECT id FROM market.fact_versions
                WHERE payload_schema_id='market.l2_book.v1' AND starts_with(observation_key,:prefix)
                ORDER BY market_commit_seq,id
            """), {"prefix": f"{definition_id}:{session_id}:"}) as rows:
                for row in rows:
                    add(row)
            if _cold_enabled(session):
                cold = canonical_fact_storage_repository.cold_history(session)
                ids = cold.book_session_ids(session, definition_id=definition_id, session_id=session_id)
                try:
                    while batch := list(islice(ids, 128)):
                        for row in cold.read_by_ids(session, batch).values():
                            add(row, from_cold=True)
                finally:
                    ids.close()
            stored_snapshots = tuple(identity for _position, identity in sorted(ordered["snapshot"], key=lambda item: item[0]))
            stored_batches = tuple(identity for _position, identity in sorted(ordered["update"], key=lambda item: item[0]))
            # The current projection is disposable and may belong to a later
            # session. Retained canonical state and terminal validity are the
            # authority for this session, including after hot payload reclaim.
            stored_final_hash = terminal["state_hash"] if terminal is not None else None
            if terminal is not None:
                validity = session.execute(text("""
                    SELECT status,last_session_id,last_connection_epoch,last_receive_ordinal,
                           last_event_ordinal,last_state_hash,closing_session_id,
                           closing_connection_epoch,closing_receive_ordinal,closing_event_ordinal
                    FROM market.book_validity_interval_versions
                    WHERE series_id=:series_id AND interval_id=:interval_id
                      AND opening_session_id=:session_id
                    ORDER BY revision DESC LIMIT 1
                """), {**terminal, "session_id": session_id}).mappings().one_or_none()
                if validity is not None and validity["status"] != "open_valid":
                    last = tuple(validity["last_"+key] for key in
                                 ("connection_epoch", "receive_ordinal", "event_ordinal"))
                    closing = tuple(validity["closing_"+key] for key in
                                    ("connection_epoch", "receive_ordinal", "event_ordinal"))
                    if (validity["last_session_id"] != session_id
                            or validity["closing_session_id"] != session_id
                            or last != terminal["position"]
                            or validity["last_state_hash"] != terminal["state_hash"]
                            or any(value is None for value in closing)
                            or closing < last):
                        raise RuntimeError("market_book_replay_reconciliation_failed: terminal validity mismatch")
                    if validity["status"] == "closed_invalidated":
                        stored_final_hash = None
        requested_snapshots = tuple(snapshot_ids)
        requested_batches = tuple(batch_ids)
        equal = (
            requested_snapshots == stored_snapshots
            and requested_batches == stored_batches
            and final_state_hash == stored_final_hash
        )
        if not equal:
            raise RuntimeError("market_book_replay_reconciliation_failed")
        return {
            "schema_version": "market.book_replay_reconciliation.v1",
            "snapshot_count": len(stored_snapshots),
            "batch_count": len(stored_batches),
            "final_state_hash": stored_final_hash,
            "equal": True,
        }

    def list_sessions(
        self, *, definition_id: Optional[str] = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        predicate = "WHERE definition_id = :definition_id" if definition_id else ""
        params = {"definition_id": definition_id, "limit": max(1, min(int(limit), 1000))}
        with db.session() as session:
            rows = session.execute(
                text(
                    f"""
                    SELECT * FROM market.stream_session_events
                    {predicate}
                    ORDER BY occurred_at DESC, session_id, event_ordinal DESC
                    LIMIT :limit
                    """
                ),
                params,
            ).mappings().all()
        return [dict(row) for row in rows]

    def continuous_validation_evidence(
        self, *, definition_id: str, session_id: str
    ) -> dict[str, Any]:
        """Derive admission evidence from canonical session/archive state."""

        with db.session() as session:
            lifecycle = session.execute(
                text(
                    """
                    SELECT
                        min(occurred_at) FILTER (
                            WHERE event_type IN ('connected', 'reconnected')
                        ) AS started_at,
                        max(occurred_at) FILTER (
                            WHERE event_type = 'continuous_capture_stopped'
                        ) AS stopped_at,
                        count(*) FILTER (
                            WHERE event_type = 'continuous_capture_stopped'
                        ) AS stopped_count,
                        count(*) FILTER (
                            WHERE event_type IN ('failed', 'interrupted')
                        ) AS failure_count,
                        count(*) FILTER (
                            WHERE event_type = 'provider_disconnected'
                        ) AS disconnect_count,
                        count(*) FILTER (
                            WHERE event_type = 'reconnected'
                        ) AS reconnect_count,
                        count(*) FILTER (
                            WHERE event_type = 'segment_canonicalized'
                        ) AS canonicalized_segment_count,
                        count(*) FILTER (
                            WHERE event_type = 'collector_restart_recovery_completed'
                        ) AS recovery_count
                    FROM market.stream_session_events
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                },
            ).mappings().one()
            archive = session.execute(
                text(
                    """
                    SELECT count(*) AS manifest_count,
                           COALESCE(sum(byte_count), 0) AS archive_bytes,
                           COALESCE(sum(record_count), 0) AS archived_records,
                           COALESCE(sum(
                               record_count - (
                                   SELECT count(*)
                                   FROM market.raw_archive_record_mappings mappings
                                   WHERE mappings.manifest_id = manifests.id
                               )
                           ), 0) AS mapping_lag_records
                    FROM market.raw_archive_manifests manifests
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                },
            ).mappings().one()
            coverage = session.execute(
                text(
                    """
                    SELECT count(*) AS interval_count,
                           count(*) FILTER (WHERE status = 'open_valid') AS open_count,
                           count(*) FILTER (WHERE status = 'invalid') AS invalid_count
                    FROM (
                        SELECT DISTINCT ON (interval_id) interval_id, status
                        FROM market.stream_coverage_interval_versions
                        WHERE definition_id = :definition_id
                          AND session_id = :session_id
                        ORDER BY interval_id, revision DESC
                    ) latest
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                },
            ).mappings().one()
            quality_rows = session.execute(
                text(
                    """
                    SELECT classification, count(*) AS count
                    FROM market.stream_quality_events
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                    GROUP BY classification
                    ORDER BY classification
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                },
            ).mappings().all()
        started_at = lifecycle["started_at"]
        stopped_at = lifecycle["stopped_at"]
        derived_at = datetime.now(UTC)
        session_active = started_at is not None and stopped_at is None
        duration_end = stopped_at or (derived_at if session_active else None)
        duration_seconds = (
            max(0.0, (_utc(duration_end) - _utc(started_at)).total_seconds())
            if started_at is not None and duration_end is not None
            else 0.0
        )
        blockers: list[str] = []
        if duration_seconds < 24 * 3600:
            blockers.append("continuous_duration_below_24_hours")
        if session_active:
            blockers.append("validation_session_still_active")
        elif int(lifecycle["stopped_count"] or 0) != 1:
            blockers.append("graceful_terminal_event_missing_or_duplicated")
        if int(lifecycle["failure_count"] or 0):
            blockers.append("failed_or_interrupted_event_present")
        if int(lifecycle["disconnect_count"] or 0) > int(
            lifecycle["reconnect_count"] or 0
        ):
            blockers.append("disconnect_without_reconnect")
        if int(archive["manifest_count"] or 0) <= 0:
            blockers.append("archive_manifest_missing")
        if int(archive["mapping_lag_records"] or 0):
            blockers.append("archive_mapping_lag_present")
        if int(coverage["interval_count"] or 0) <= 0:
            blockers.append("coverage_evidence_missing")
        if not session_active and int(coverage["open_count"] or 0):
            blockers.append("coverage_interval_still_open")
        if int(coverage["invalid_count"] or 0):
            blockers.append("invalid_coverage_interval_present")
        return {
            "schema_version": "market.continuous_validation_evidence.v1",
            "definition_id": str(definition_id),
            "validation_session_id": str(session_id),
            "started_at": _utc(started_at).isoformat() if started_at else None,
            "stopped_at": _utc(stopped_at).isoformat() if stopped_at else None,
            "session_active": session_active,
            "duration_seconds": duration_seconds,
            "continuous_capture_completed": not blockers,
            "blockers": blockers,
            "disconnect_count": int(lifecycle["disconnect_count"] or 0),
            "reconnect_count": int(lifecycle["reconnect_count"] or 0),
            "canonicalized_segment_count": int(
                lifecycle["canonicalized_segment_count"] or 0
            ),
            "recovery_count": int(lifecycle["recovery_count"] or 0),
            "manifest_count": int(archive["manifest_count"] or 0),
            "archive_bytes": int(archive["archive_bytes"] or 0),
            "archived_records": int(archive["archived_records"] or 0),
            "mapping_lag_records": int(archive["mapping_lag_records"] or 0),
            "coverage_interval_count": int(coverage["interval_count"] or 0),
            "quality_counts": {
                str(row["classification"]): int(row["count"])
                for row in quality_rows
            },
            "derived_at": derived_at.isoformat(),
        }

    def list_archive_status_summaries(self) -> dict[str, dict[str, Any]]:
        """Return operator-list status for every definition in one DB round trip."""

        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT definitions.id AS definition_id,
                           COALESCE(manifests.manifest_count, 0) AS manifest_count,
                           COALESCE(manifests.archive_bytes, 0) AS archive_bytes,
                           COALESCE(manifests.archived_records, 0) AS archived_records,
                           COALESCE(manifests.mapping_lag_records, 0) AS archive_mapping_lag_records,
                           manifests.last_acknowledged_at,
                           COALESCE(quality.counts, '{}'::jsonb) AS quality_counts,
                           COALESCE(coverage.intervals, '[]'::jsonb) AS coverage_intervals,
                           COALESCE(book.intervals, '[]'::jsonb) AS book_validity_intervals,
                           COALESCE(datasets.coverage, '[]'::jsonb) AS dataset_coverage
                    FROM market.stream_definitions AS definitions
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS manifest_count,
                               COALESCE(sum(manifest.byte_count), 0) AS archive_bytes,
                               COALESCE(sum(manifest.record_count), 0) AS archived_records,
                               max(manifest.acknowledged_at) AS last_acknowledged_at,
                               COALESCE(sum(
                                   manifest.record_count - (
                                       SELECT count(*)
                                       FROM market.raw_archive_record_mappings AS mapping
                                       WHERE mapping.manifest_id = manifest.id
                                   )
                               ), 0) AS mapping_lag_records
                        FROM market.raw_archive_manifests AS manifest
                        WHERE manifest.definition_id = definitions.id
                    ) AS manifests ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT jsonb_object_agg(grouped.classification, grouped.count) AS counts
                        FROM (
                            SELECT classification, count(*) AS count
                            FROM market.stream_quality_events
                            WHERE definition_id = definitions.id
                            GROUP BY classification
                        ) AS grouped
                    ) AS quality ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT jsonb_agg(to_jsonb(selected) ORDER BY selected.known_at DESC) AS intervals
                        FROM (
                            SELECT DISTINCT ON (interval_id)
                                   interval_id, revision, status, ordering_assurance,
                                   archive_status, opening_effective_at,
                                   closing_effective_at, known_at
                            FROM market.stream_coverage_interval_versions
                            WHERE definition_id = definitions.id
                            ORDER BY interval_id, revision DESC
                        ) AS selected
                    ) AS coverage ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT jsonb_agg(to_jsonb(selected) ORDER BY selected.known_at DESC) AS intervals
                        FROM (
                            SELECT DISTINCT ON (interval_id)
                                   interval_id, revision, status, ordering_assurance,
                                   opening_effective_at, last_valid_effective_at,
                                   closing_effective_at, last_state_hash, known_at
                            FROM market.book_validity_interval_versions
                            WHERE series_id = definitions.series_id
                            ORDER BY interval_id, revision DESC
                        ) AS selected
                    ) AS book ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT jsonb_agg(to_jsonb(scoped) ORDER BY scoped.range_end DESC) AS coverage
                        FROM (
                            SELECT dataset_series.dataset_id, dataset_series.series_id,
                                   dataset_series.range_start, dataset_series.range_end,
                                   dataset_series.row_count, dataset_series.material_hash,
                                   dataset_series.quality_summary
                            FROM market.dataset_series AS dataset_series
                            WHERE dataset_series.series_id = definitions.series_id
                            ORDER BY dataset_series.range_end DESC
                            LIMIT 25
                        ) AS scoped
                    ) AS datasets ON TRUE
                    ORDER BY definitions.id
                    """
                )
            ).mappings().all()
        return {
            str(row["definition_id"]): {
                "schema_version": "market.stream_archive_status_summary.v1",
                **dict(row),
            }
            for row in rows
        }

    def archive_status(self, *, definition_id: str) -> dict[str, Any]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            definition = session.execute(
                text(
                    """
                    SELECT id, series_id, provider_product_id, contract_version,
                           enabled,
                           max_spool_bytes,
                           max_segment_bytes, config
                    FROM market.stream_definitions
                    WHERE id = :definition_id
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().first()
            if definition is None:
                raise ValueError(
                    f"market_stream_definition_unknown: definition_id={definition_id}"
                )
            aggregate_series_ids = sorted(
                int(value)
                for value in dict(
                    (definition["config"] or {}).get("aggregate_series_ids") or {}
                ).values()
            )
            scoped_series_ids = [int(definition["series_id"]), *aggregate_series_ids]
            manifest = session.execute(
                text(
                    """
                    SELECT count(*) AS manifest_count,
                           COALESCE(sum(byte_count), 0) AS archive_bytes,
                           COALESCE(sum(record_count), 0) AS archived_records,
                           max(acknowledged_at) AS last_acknowledged_at,
                           COALESCE(sum(record_count), 0) - COALESCE(sum(mapped_count), 0)
                             AS mapping_lag_records
                    FROM market.raw_archive_manifests
                    LEFT JOIN LATERAL (
                        SELECT count(*) AS mapped_count
                        FROM market.raw_archive_record_mappings
                        WHERE manifest_id = raw_archive_manifests.id
                    ) AS mappings ON TRUE
                    WHERE definition_id = :definition_id
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().one()
            quality = session.execute(
                text(
                    """
                    SELECT classification, count(*) AS count
                    FROM market.stream_quality_events
                    WHERE definition_id = :definition_id
                    GROUP BY classification ORDER BY classification
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().all()
            coverage = session.execute(
                text(
                    """
                    SELECT DISTINCT ON (interval_id)
                           interval_id, revision, status, ordering_assurance,
                           archive_status, opening_effective_at,
                           closing_effective_at, known_at
                    FROM market.stream_coverage_interval_versions
                    WHERE definition_id = :definition_id
                    ORDER BY interval_id, revision DESC
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().all()
            trade_count_status = {"state": "not_applicable"}
            if definition["contract_version"] == MARKET_TRADE_FACT_VERSION:
                trade_count_status = {
                    "state": "unavailable",
                    "reason": "exact_lifetime_count_requires_history_scan",
                    "recent_reconciliation": {
                        "method": "POST",
                        "path": "/api/market-data/market-structure/definitions/"
                                f"{quote(definition_id, safe='')}/reconcile-recent",
                        "max_trades": 1000,
                    },
                }
            aggregates, aggregate_status = _trade_flow_archive_status(session, aggregate_series_ids)
            book_state = session.execute(
                text(
                    """
                    SELECT state.*,
                           rollup.series_id AS rollup_series_id,
                           COALESCE(rollup.snapshot_count, 0) AS snapshot_count,
                           COALESCE(rollup.batch_count, 0) AS batch_count,
                           COALESCE(rollup.mutation_count, 0) AS mutation_count,
                           COALESCE(rollup.checkpoint_count, 0) AS checkpoint_count,
                           rollup.checkpoint_high_water_acknowledged_at,
                           rollup.checkpoint_high_water_id,
                           COALESCE(
                               rollup.fact_high_water_commit_seq,
                               0
                           ) AS counter_fact_high_water_commit_seq,
                           rollup.updated_at AS counter_updated_at,
                           latest_fact.market_commit_seq AS latest_fact_commit_seq,
                           latest_checkpoint.id AS latest_checkpoint_id,
                           latest_checkpoint.acknowledged_at
                               AS latest_checkpoint_acknowledged_at
                    FROM (SELECT CAST(:series_id AS bigint) AS requested_series_id) AS scope
                    LEFT JOIN market.book_reconstruction_state AS state
                      ON state.series_id = scope.requested_series_id
                    LEFT JOIN market.book_operational_rollups AS rollup
                      ON rollup.series_id = scope.requested_series_id
                    LEFT JOIN LATERAL (
                        SELECT facts.market_commit_seq
                        FROM market.fact_versions AS facts
                        WHERE CAST(:is_l2 AS boolean)
                          AND facts.series_id = scope.requested_series_id
                          AND facts.payload_schema_id = 'market.l2_book.v1'
                        ORDER BY facts.market_commit_seq DESC
                        LIMIT 1
                    ) AS latest_fact ON TRUE
                    LEFT JOIN LATERAL (
                        SELECT checkpoints.id, checkpoints.acknowledged_at
                        FROM market.book_checkpoint_manifests AS checkpoints
                        WHERE CAST(:is_l2 AS boolean)
                          AND checkpoints.series_id = scope.requested_series_id
                        ORDER BY checkpoints.acknowledged_at DESC,
                                 checkpoints.id DESC
                        LIMIT 1
                    ) AS latest_checkpoint ON TRUE
                    """
                ),
                {
                    "series_id": int(definition["series_id"]),
                    "is_l2": (
                        str(definition["contract_version"])
                        == L2_BOOK_FACT_VERSION
                    ),
                },
            ).mappings().one()
            book_reconstruction = dict(book_state)
            rollup_series_id = book_reconstruction.pop("rollup_series_id")
            latest_fact_commit_seq = int(
                book_reconstruction.pop("latest_fact_commit_seq") or 0
            )
            if str(definition["contract_version"]) == L2_BOOK_FACT_VERSION and _cold_enabled(session):
                latest_fact_commit_seq = market_data_repo._series_commit_seq_with_session(
                    session, int(definition["series_id"]),
                )
            latest_checkpoint_id = book_reconstruction.pop("latest_checkpoint_id")
            latest_checkpoint_acknowledged_at = book_reconstruction.pop(
                "latest_checkpoint_acknowledged_at"
            )
            if (
                str(definition["contract_version"]) == L2_BOOK_FACT_VERSION
                and rollup_series_id is None
            ):
                raise RuntimeError(
                    "market_book_operational_rollup_missing: Level 2 definition "
                    f"has no seeded counters series_id={int(definition['series_id'])}; "
                    "run scripts/db/manual_migration_book_operational_rollups_v1.sql "
                    "with writers stopped"
                )
            counter_high_water = int(
                book_reconstruction["counter_fact_high_water_commit_seq"]
            )
            if (
                str(definition["contract_version"]) == L2_BOOK_FACT_VERSION
                and latest_fact_commit_seq != counter_high_water
            ):
                raise RuntimeError(
                    "market_book_operational_rollup_stale: latest canonical "
                    "Level 2 Fact is not represented by the bounded status "
                    f"projection series_id={int(definition['series_id'])} "
                    f"latest_fact_commit_seq={latest_fact_commit_seq} "
                    f"counter_fact_high_water_commit_seq={counter_high_water}; "
                    "stop writers and rerun "
                    "scripts/db/manual_migration_book_operational_rollups_v1.sql"
                )
            if str(definition["contract_version"]) == L2_BOOK_FACT_VERSION and (
                latest_checkpoint_id
                != book_reconstruction["checkpoint_high_water_id"]
                or latest_checkpoint_acknowledged_at
                != book_reconstruction[
                    "checkpoint_high_water_acknowledged_at"
                ]
            ):
                raise RuntimeError(
                    "market_book_operational_rollup_stale: latest book "
                    "checkpoint is not represented by the bounded status "
                    f"projection series_id={int(definition['series_id'])} "
                    f"latest_checkpoint_id={latest_checkpoint_id} "
                    "counter_checkpoint_high_water_id="
                    f"{book_reconstruction['checkpoint_high_water_id']}; "
                    "stop writers and rerun "
                    "scripts/db/manual_migration_book_operational_rollups_v1.sql"
                )
            book_validity = session.execute(
                text(
                    """
                    SELECT DISTINCT ON (interval_id)
                           interval_id, revision, status, ordering_assurance,
                           opening_effective_at, last_valid_effective_at,
                           closing_effective_at, last_state_hash, known_at
                    FROM market.book_validity_interval_versions
                    WHERE series_id = :series_id
                    ORDER BY interval_id, revision DESC
                    """
                ),
                {"series_id": int(definition["series_id"])},
            ).mappings().all()
            datasets = session.execute(
                text(
                    """
                    SELECT dataset_series.dataset_id, dataset_series.series_id,
                           dataset_series.range_start, dataset_series.range_end,
                           dataset_series.row_count, dataset_series.material_hash,
                           dataset_series.quality_summary,
                           datasets.dataset_hash, datasets.purpose
                    FROM market.dataset_series AS dataset_series
                    JOIN market.datasets AS datasets
                      ON datasets.id = dataset_series.dataset_id
                    WHERE dataset_series.series_id = ANY(:series_ids)
                    ORDER BY dataset_series.range_end DESC,
                             dataset_series.dataset_id, dataset_series.series_id
                    LIMIT 100
                    """
                ),
                {"series_ids": scoped_series_ids},
            ).mappings().all()
        return {
            "schema_version": "market.stream_archive_status.v1",
            "definition_id": definition_id,
            "manifest_count": int(manifest["manifest_count"]),
            "archive_bytes": int(manifest["archive_bytes"]),
            "archived_records": int(manifest["archived_records"]),
            "archive_mapping_lag_records": int(manifest["mapping_lag_records"]),
            "last_acknowledged_at": manifest["last_acknowledged_at"],
            "canonical_trade_count": None,
            "canonical_trade_count_status": trade_count_status,
            "trade_flow_aggregates": [dict(row) for row in aggregates],
            "trade_flow_aggregate_status": aggregate_status,
            "book_reconstruction": book_reconstruction,
            "book_validity_intervals": [dict(row) for row in book_validity],
            "quality_counts": {str(row["classification"]): int(row["count"]) for row in quality},
            "coverage_intervals": [dict(row) for row in coverage],
            "dataset_coverage": [dict(row) for row in datasets],
            "capacity": {
                "max_spool_bytes": int(definition["max_spool_bytes"]),
                "max_segment_bytes": int(definition["max_segment_bytes"]),
            },
            "continuous_enabled": bool(definition["enabled"]),
        }

    def get_manifest(self, manifest_id: str) -> dict[str, Any]:
        with db.session() as session:
            row = session.execute(
                text("SELECT * FROM market.raw_archive_manifests WHERE id = :id"),
                {"id": manifest_id},
            ).mappings().first()
        if row is None:
            raise ValueError(f"market_archive_manifest_unknown: manifest_id={manifest_id}")
        return dict(row)

    def list_session_manifests(
        self, *, definition_id: str, session_id: str
    ) -> list[dict[str, Any]]:
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT * FROM market.raw_archive_manifests
                    WHERE definition_id = :definition_id
                      AND session_id = :session_id
                      AND NOT EXISTS (
                          SELECT 1
                          FROM market.raw_archive_compaction_sources AS compacted
                          WHERE compacted.source_manifest_id = raw_archive_manifests.id
                      )
                      AND NOT EXISTS (
                          SELECT 1
                          FROM market.storage_lifecycle_events AS lifecycle
                          WHERE lifecycle.action = 'archive_expire'
                            AND lifecycle.target_kind = 'raw_manifest'
                            AND lifecycle.target_id = raw_archive_manifests.id
                            AND lifecycle.event_type = 'completed'
                      )
                    ORDER BY connection_epoch, first_receive_ordinal, id
                    """
                ),
                {"definition_id": definition_id, "session_id": session_id},
            ).mappings().all()
        return [dict(row) for row in rows]

    def append_archive_retention_pin_version(
        self,
        *,
        target_kind: str,
        target_id: str,
        owner_kind: str,
        owner_id: str,
        active: bool,
        reason: str,
        effective_at: Optional[datetime] = None,
    ) -> str:
        """Append one explicit pin/release revision; never mutate retention history."""

        normalized_target = str(target_kind or "").strip().lower()
        normalized_target_id = str(target_id or "").strip()
        normalized_owner_kind = str(owner_kind or "").strip().lower()
        normalized_owner_id = str(owner_id or "").strip()
        normalized_reason = str(reason or "").strip()
        if normalized_target not in {"raw_manifest", "book_checkpoint"}:
            raise ValueError("market_archive_retention_pin_invalid: unsupported target")
        if not all(
            (normalized_target_id, normalized_owner_kind, normalized_owner_id, normalized_reason)
        ):
            raise ValueError("market_archive_retention_pin_invalid: identity and reason required")
        pin_id = _version_id(
            "arp",
            {
                "schema_version": "market.archive_retention_pin_identity.v1",
                "target_kind": normalized_target,
                "target_id": normalized_target_id,
                "owner_kind": normalized_owner_kind,
                "owner_id": normalized_owner_id,
            },
        )
        status = "active" if active else "released"
        effective = _utc(effective_at or datetime.now(UTC))
        with db.session() as session:
            market_storage_lifecycle_repository.acquire_dataset_pin_lock(session)
            session.execute(
                text("SELECT pg_advisory_xact_lock(hashtextextended(:pin_id, 0))"),
                {"pin_id": pin_id},
            )
            target_table = (
                "market.raw_archive_manifests"
                if normalized_target == "raw_manifest"
                else "market.book_checkpoint_manifests"
            )
            target_exists = session.execute(
                text(f"SELECT 1 FROM {target_table} WHERE id = :target_id"),
                {"target_id": normalized_target_id},
            ).scalar_one_or_none()
            if target_exists is None:
                raise ValueError("market_archive_retention_pin_invalid: target missing")
            expired = bool(
                session.execute(
                    text(
                        "SELECT EXISTS (SELECT 1 "
                        "FROM market.storage_lifecycle_events "
                        "WHERE action = 'archive_expire' "
                        "AND target_kind = :target_kind "
                        "AND target_id = :target_id "
                        "AND event_type = 'completed')"
                    ),
                    {"target_kind": normalized_target, "target_id": normalized_target_id},
                ).scalar_one()
            )
            if active and expired:
                raise ValueError(
                    "market_archive_retention_pin_invalid: target already expired"
                )
            prior = session.execute(
                text(
                    """
                    SELECT id, revision, status, reason
                    FROM market.archive_retention_pin_versions
                    WHERE pin_id = :pin_id
                    ORDER BY revision DESC LIMIT 1
                    """
                ),
                {"pin_id": pin_id},
            ).mappings().first()
            if (
                prior is not None
                and str(prior["status"]) == status
                and str(prior["reason"]) == normalized_reason
            ):
                return str(prior["id"])
            revision = int(prior["revision"] if prior else 0) + 1
            version_id = _version_id(
                "arpv",
                {
                    "pin_id": pin_id,
                    "revision": revision,
                    "status": status,
                    "reason": normalized_reason,
                    "effective_at": effective.isoformat(),
                },
            )
            session.execute(
                text(
                    """
                    INSERT INTO market.archive_retention_pin_versions (
                        id, pin_id, revision, target_kind, target_id,
                        owner_kind, owner_id, status, reason, effective_at,
                        known_at
                    ) VALUES (
                        :id, :pin_id, :revision, :target_kind, :target_id,
                        :owner_kind, :owner_id, :status, :reason,
                        :effective_at, :known_at
                    )
                    """
                ),
                {
                    "id": version_id,
                    "pin_id": pin_id,
                    "revision": revision,
                    "target_kind": normalized_target,
                    "target_id": normalized_target_id,
                    "owner_kind": normalized_owner_kind,
                    "owner_id": normalized_owner_id,
                    "status": status,
                    "reason": normalized_reason,
                    "effective_at": effective,
                    "known_at": datetime.now(UTC),
                },
            )
        return version_id

    def archive_retention_status(
        self, *, target_kind: str, target_id: str
    ) -> dict[str, Any]:
        normalized_target = str(target_kind or "").strip().lower()
        normalized_target_id = str(target_id or "").strip()
        if normalized_target not in {"raw_manifest", "book_checkpoint"}:
            raise ValueError("market_archive_retention_status_invalid: unsupported target")
        target_table = (
            "market.raw_archive_manifests"
            if normalized_target == "raw_manifest"
            else "market.book_checkpoint_manifests"
        )
        with db.session() as session:
            target = session.execute(
                text(
                    f"SELECT id, object_uri, object_sha256, content_fingerprint "
                    f"FROM {target_table} WHERE id = :target_id"
                ),
                {"target_id": normalized_target_id},
            ).mappings().first()
            if target is None:
                raise ValueError("market_archive_retention_status_invalid: target missing")
            active_pins = session.execute(
                text(
                    """
                    SELECT latest.pin_id, latest.owner_kind, latest.owner_id,
                           latest.reason, latest.effective_at, latest.known_at
                    FROM (
                        SELECT versions.*,
                               row_number() OVER (
                                   PARTITION BY pin_id ORDER BY revision DESC
                               ) AS selected_revision
                        FROM market.archive_retention_pin_versions AS versions
                        WHERE target_kind = :target_kind
                          AND target_id = :target_id
                    ) AS latest
                    WHERE latest.selected_revision = 1
                      AND latest.status = 'active'
                    ORDER BY latest.pin_id
                    """
                ),
                {
                    "target_kind": normalized_target,
                    "target_id": normalized_target_id,
                },
            ).mappings().all()
            dataset_pin_count = 0
            replacement_ids: list[str] = []
            source_ids: list[str] = []
            if normalized_target == "raw_manifest":
                dataset_pin_count = int(
                    session.execute(
                        text(
                            "SELECT count(*) FROM market.dataset_archive_refs "
                            "WHERE raw_archive_manifest_id = :target_id"
                        ),
                        {"target_id": normalized_target_id},
                    ).scalar_one()
                )
                replacement_ids = [
                    str(value)
                    for value in session.execute(
                        text(
                            "SELECT replacement_manifest_id "
                            "FROM market.raw_archive_compaction_sources "
                            "WHERE source_manifest_id = :target_id "
                            "ORDER BY replacement_manifest_id"
                        ),
                        {"target_id": normalized_target_id},
                    ).scalars()
                ]
                source_ids = [
                    str(value)
                    for value in session.execute(
                        text(
                            "SELECT source_manifest_id "
                            "FROM market.raw_archive_compaction_sources "
                            "WHERE replacement_manifest_id = :target_id "
                            "ORDER BY source_ordinal"
                        ),
                        {"target_id": normalized_target_id},
                    ).scalars()
                ]
            canonical_dependency_count = market_storage_lifecycle_repository.canonical_dependency_count(
                session, target_kind=normalized_target, target_id=normalized_target_id,
            )
            canonical_backlog_present = market_storage_lifecycle_repository.canonical_backlog_present(
                session, target_kind=normalized_target, target_id=normalized_target_id,
            )
            expired_event = session.execute(
                text(
                    """
                    SELECT occurred_at, reason, evidence
                    FROM market.storage_lifecycle_events
                    WHERE action = 'archive_expire'
                      AND target_kind = :target_kind
                      AND target_id = :target_id
                      AND event_type = 'completed'
                    ORDER BY occurred_at DESC, event_ordinal DESC
                    LIMIT 1
                    """
                ),
                {
                    "target_kind": normalized_target,
                    "target_id": normalized_target_id,
                },
            ).mappings().first()
        explicit_pin_count = len(active_pins)
        pinned = bool(dataset_pin_count or explicit_pin_count or canonical_dependency_count or canonical_backlog_present)
        expired = expired_event is not None
        return {
            "schema_version": "market.archive_retention_status.v2",
            "target_kind": normalized_target,
            "target_id": normalized_target_id,
            "object_uri": str(target["object_uri"]),
            "object_sha256": str(target["object_sha256"]),
            "content_fingerprint": str(target["content_fingerprint"]),
            "expired": expired,
            "expiration": dict(expired_event) if expired_event is not None else None,
            "dataset_pin_count": dataset_pin_count,
            "canonical_dependency_count": canonical_dependency_count,
            "canonical_backlog_present": canonical_backlog_present,
            "explicit_active_pins": [dict(row) for row in active_pins],
            "replacement_manifest_ids": replacement_ids,
            "source_manifest_ids": source_ids,
            "pinned": pinned,
            "ordinary_retention_eligible": not pinned and not expired,
            "object_retention_state": (
                "expired" if expired else "pinned" if pinned else "active_unpinned"
            ),
        }

    def list_book_checkpoints(
        self, *, definition_id: str, session_id: str
    ) -> list[dict[str, Any]]:
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT checkpoints.*, definitions.provider_product_id
                    FROM market.book_checkpoint_manifests AS checkpoints
                    JOIN market.stream_definitions AS definitions
                      ON definitions.series_id = checkpoints.series_id
                     AND definitions.id = :definition_id
                    WHERE checkpoints.session_id = :session_id
                    ORDER BY checkpoints.connection_epoch,
                             checkpoints.receive_ordinal,
                             checkpoints.event_ordinal
                    """
                ),
                {"definition_id": definition_id, "session_id": session_id},
            ).mappings().all()
        return [dict(row) for row in rows]

    def get_book_reconstruction_state(
        self,
        *,
        definition_id: str,
        session_id: str,
        connection_epoch: Optional[int] = None,
    ) -> Optional[dict[str, Any]]:
        """Return the disposable book watermark for one resumable epoch."""

        epoch_filter = (
            "AND state.connection_epoch = :connection_epoch"
            if connection_epoch is not None
            else ""
        )
        with db.session() as session:
            row = session.execute(
                text(
                    f"""
                    SELECT state.*
                    FROM market.book_reconstruction_state AS state
                    JOIN market.stream_definitions AS definitions
                      ON definitions.series_id = state.series_id
                     AND definitions.id = :definition_id
                    WHERE state.definition_id = :definition_id
                      AND state.session_id = :session_id
                      {epoch_filter}
                    LIMIT 1
                    """
                ),
                {
                    "definition_id": str(definition_id),
                    "session_id": str(session_id),
                    "connection_epoch": (
                        int(connection_epoch)
                        if connection_epoch is not None
                        else None
                    ),
                },
            ).mappings().first()
        return dict(row) if row is not None else None

    def get_book_fact_accepted_at(
        self,
        *,
        series_id: int,
        position: Mapping[str, Any],
    ) -> Optional[datetime]:
        """Return the immutable acceptance clock for an already-persisted event."""

        with db.session() as session:
            observation_key = _book_observation_key(position)
            value = session.execute(
                text(
                    """
                    SELECT accepted_at
                    FROM market.fact_versions
                    WHERE series_id = :series_id
                      AND observation_key = :observation_key
                      AND payload_schema_id = 'market.l2_book.v1'
                    ORDER BY revision DESC
                    LIMIT 1
                    """
                ),
                {
                    "series_id": int(series_id),
                    "observation_key": observation_key,
                },
            ).scalar_one_or_none()
            if value is None and _cold_enabled(session):
                cold = canonical_fact_storage_repository.cold_history(session)
                row = cold.latest_for_keys(session, series_id=int(series_id), keys=[observation_key]).get(observation_key)
                if row is not None:
                    if row["payload_schema_id"] != "market.l2_book.v1":
                        raise RuntimeError(f"market_book_cold_source_mismatch: fact_version_id={row['id']}")
                    value = row["accepted_at"]
        return _utc(value) if value is not None else None

    def get_book_validity_opening(
        self, *, series_id: int, interval_id: str
    ) -> Optional[dict[str, Any]]:
        """Load the immutable opening revision needed for checkpoint restore."""

        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT *
                    FROM market.book_validity_interval_versions
                    WHERE series_id = :series_id
                      AND interval_id = :interval_id
                      AND revision = 1
                    LIMIT 1
                    """
                ),
                {
                    "series_id": int(series_id),
                    "interval_id": str(interval_id),
                },
            ).mappings().first()
        return dict(row) if row is not None else None

    def reconcile_manifest_trade_ids(
        self,
        *,
        manifest_id: str,
        provider_product_id: str,
        provider_trade_ids: Sequence[str],
    ) -> dict[str, Any]:
        """Compare replayed provider identities with mappings and canonical facts."""

        trade_ids = sorted(
            {str(value).strip() for value in provider_trade_ids if str(value).strip()}
        )
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            manifest = session.execute(
                text(
                    """
                    SELECT manifests.record_count, definitions.source_id,
                           definitions.provider_product_id, definitions.series_id
                    FROM market.raw_archive_manifests AS manifests
                    JOIN market.stream_definitions AS definitions
                      ON definitions.id = manifests.definition_id
                    WHERE manifests.id = :manifest_id
                    """
                ),
                {"manifest_id": manifest_id},
            ).mappings().first()
            if manifest is None:
                raise ValueError(
                    f"market_archive_manifest_unknown: manifest_id={manifest_id}"
                )
            if str(manifest["provider_product_id"]) != str(provider_product_id):
                raise ValueError(
                    "market_archive_reconciliation_invalid: product scope mismatch"
                )
            mapped_count = int(
                session.execute(
                    text(
                        """
                        SELECT count(*) FROM market.raw_archive_record_mappings
                        WHERE manifest_id = :manifest_id
                        """
                    ),
                    {"manifest_id": manifest_id},
                ).scalar_one()
            )
            found = _matched_provider_trade_ids(session, manifest, trade_ids)
        missing = sorted(set(trade_ids) - found)
        return {
            "schema_version": "market.archive_trade_reconciliation.v1",
            "manifest_id": manifest_id,
            "raw_record_count": int(manifest["record_count"]),
            "mapped_raw_record_count": mapped_count,
            "raw_mapping_complete": mapped_count == int(manifest["record_count"]),
            "replayed_unique_trade_count": len(trade_ids),
            "canonical_trade_count": len(found),
            "missing_provider_trade_ids": missing,
            "canonical_reconciliation_complete": not missing,
        }

    def recent_trade_id_overlap(
        self, *, definition_id: str, provider_trade_ids: Sequence[str]
    ) -> dict[str, Any]:
        """Return bounded canonical overlap without asserting REST completeness."""

        trade_ids = sorted(
            {str(value).strip() for value in provider_trade_ids if str(value).strip()}
        )
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            definition = session.execute(
                text(
                    """
                    SELECT source_id, series_id, provider_product_id
                    FROM market.stream_definitions
                    WHERE id = :definition_id
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().first()
            if definition is None:
                raise ValueError(
                    f"market_stream_definition_unknown: definition_id={definition_id}"
                )
            found = sorted(_matched_provider_trade_ids(session, definition, trade_ids))
        return {
            "provider_product_id": str(definition["provider_product_id"]),
            "requested_trade_ids": trade_ids,
            "canonical_overlap_trade_ids": found,
            "rest_only_trade_ids": sorted(set(trade_ids) - set(found)),
        }



    def cross_stream_input_commit_seq(
        self,
        *,
        futures_bbo_series_id: int,
        spot_bbo_series_id: int,
        oi_series_id: Optional[int],
        funding_series_id: Optional[int],
        start: datetime,
        end: datetime,
        known_at: datetime,
    ) -> int:
        """Return a bounded watermark from inputs only, never derived outputs."""

        start_at = _utc(start)
        end_at = _utc(end)
        decision_time = _utc(known_at)
        if end_at <= start_at:
            raise ValueError("market_feature_watermark_invalid: end must follow start")
        futures_bbo = int(futures_bbo_series_id)
        spot_bbo = int(spot_bbo_series_id)
        if futures_bbo <= 0 or spot_bbo <= 0:
            raise ValueError(
                "market_feature_watermark_invalid: BBO series identities are required"
            )
        oi_series = int(oi_series_id) if oi_series_id is not None else -1
        funding_series = (
            int(funding_series_id) if funding_series_id is not None else -1
        )
        with db.session() as session:
            value = session.execute(
                text(
                    """
                    SELECT GREATEST(
                        COALESCE((
                            SELECT MAX(market_commit_seq)
                            FROM market.fact_versions
                            WHERE series_id IN (:futures_bbo, :spot_bbo)
                              AND payload_schema_id = 'market.bbo.v1'
                              AND observation_time >= :start
                              AND observation_time < :end
                              AND known_at <= :known_at
                        ), 0),
                        COALESCE((
                            SELECT MAX(market_commit_seq)
                            FROM market.fact_versions
                            WHERE series_id = :oi_series
                              AND fact_type = 'derivatives.open_interest'
                              AND observation_time >= :start
                              AND observation_time < :end
                              AND known_at <= :known_at
                        ), 0),
                        COALESCE((
                            SELECT MAX(market_commit_seq)
                            FROM market.fact_versions
                            WHERE series_id = :funding_series
                              AND fact_type = 'derivatives.funding_rate'
                              AND observation_time >= :start
                              AND observation_time < :end
                              AND known_at <= :known_at
                        ), 0),
                        COALESCE((
                            SELECT MAX(detected_as_of_commit_seq)
                            FROM market.gap_evidence
                            WHERE series_id IN (:oi_series, :funding_series)
                              AND end_time > :start
                              AND start_time < :end
                        ), 0)
                    )
                    """
                ),
                {
                    "futures_bbo": futures_bbo,
                    "spot_bbo": spot_bbo,
                    "oi_series": oi_series,
                    "funding_series": funding_series,
                    "start": start_at,
                    "end": end_at,
                    "known_at": decision_time,
                },
            ).scalar_one()
            if _cold_enabled(session):
                cold = canonical_fact_storage_repository.cold_history(session)
                scopes = ((futures_bbo, "payload_schema_id", "market.bbo.v1"),
                          (spot_bbo, "payload_schema_id", "market.bbo.v1"),
                          (oi_series, "fact_type", "derivatives.open_interest"),
                          (funding_series, "fact_type", "derivatives.funding_rate"))
                for series_id, field, expected in scopes:
                    if series_id <= 0:
                        continue
                    window = dict(series_id=series_id, start=start_at, end=end_at)
                    rows = cold.iter_range(session, **window, known_at_lte=decision_time)
                    value = max(value, max((row["market_commit_seq"] for row in rows if row[field] == expected), default=0))
        return int(value)

    def publish_book_quote_source(self, *, session_id, storage_root, day, manifest_id, storage_policy_witness=None):
        """Certify an explicit retained input without sealing or transferring authority."""
        from ...market.book_projection import BookPublication
        from .book_segment_retention import publish_book_input

        target = BookPublication(session_id, manifest_id, "retained")
        publish_book_input(db, storage_root=storage_root, day=day, publication=target,
                           storage_policy_witness=storage_policy_witness)
        return target

    def publish_book_calculation_inputs(self, *, definition_id, session_id, storage_root,
                                        cutoff, as_of_commit_seq, max_segments):
        """Explicit source-only preparation. Return work committed, never a completeness claim."""
        from core.execution_control import execution_checkpoint
        from ...market.book_projection import BookPublication, VERIFIER_VERSION, past_book_cut
        from .book_segment_retention import publish_book_input

        if (type(max_segments) is not int or not 1 <= max_segments <= 256
                or type(as_of_commit_seq) is not int or as_of_commit_seq < 0
                or not isinstance(cutoff, datetime) or cutoff.utcoffset() is None or cutoff > datetime.now(UTC)):
            raise ValueError("market_book_publication_cut_invalid")
        cut = dict(cutoff=cutoff, commit=as_of_commit_seq)
        pending = []
        with db.session() as session:
            if not session.scalar(text("""
                SELECT 1 FROM market.book_segment_sessions
                WHERE definition_id=:definition AND session_id=:sid AND contract->>'delivery'='source_only'
            """), {"definition": definition_id, "sid": session_id}):
                raise ValueError("market_book_source_only_required")
            # Snapshot only a bounded list of immutable targets. Never chase live arrivals.
            scope = BookCertificationScope(session, day=None, store=None, version=VERIFIER_VERSION)
            for manifest, _, receipt in scope.ordered_receipts(session_id=session_id):
                execution_checkpoint()
                if receipt:
                    if past_book_cut(receipt, **cut):
                        break
                else:
                    pending.append(manifest)
                    if len(pending) == max_segments:
                        break
            if not pending:
                return 0
            days = dict(session.execute(text("""
                SELECT manifest_id,storage_day FROM market.book_segments
                WHERE session_id=:sid AND manifest_id=ANY(:ids)
            """), {"sid": session_id, "ids": pending}).all())

        committed = 0
        continuation = None
        for manifest in pending:
            execution_checkpoint()
            continuation = publish_book_input(
                db, storage_root=storage_root, day=days[manifest], continuation=continuation,
                publication=BookPublication(session_id, manifest, "source_only"),
            )
            if continuation is None:
                break  # Another publisher won. Re-read its receipt before crossing that edge.
            committed += 1
            if past_book_cut(continuation[0], **cut):
                break
        return committed

    def retained_book_definitions(self) -> tuple[str, ...]:
        """Recover reviewed delivery scope once at dedicated worker startup."""
        from market_data.book_certification import book_contract

        with db.session() as session:
            # Older layouts may predate both handoff and receipt storage.
            if not session.scalar(text("SELECT to_regclass('market.book_quote_decisions') IS NOT NULL")):
                if session.scalar(text("""
                    SELECT 1 FROM market.stream_definitions
                    WHERE config->'book_delivery_release'->>'delivery'='retained' LIMIT 1
                """)):
                    raise ValueError("market_book_retained_receipts_missing")
                return ()
            # Only the first binding owns the reviewed legacy boundary. A
            # later lease or collector pause cannot undo a delivery promise.
            roots = session.execute(text("""
                SELECT d.id AS definition_id,d.generation AS definition_generation,
                       d.provider_product_id,d.series_id,d.contract_version,d.config,d.control_generation,
                       b.contract,e.session_id AS prior_session,e.lease_generation AS prior_lease,
                       b.source_id=d.source_id AND b.series_id=d.series_id AND b.session_id<>e.session_id
                           AND upper(d.provider)='COINBASE' AND d.channels ? 'level2'
                           AND e.definition_id=d.id AND e.event_type='book_segment_canonicalized'
                           AND e.evidence @> '{"terminal": true}'::jsonb
                           AND e.evidence ? 'book_ingest_commit_seq' AS fenced
                FROM market.stream_definitions d
                LEFT JOIN market.book_segment_sessions b ON b.definition_id=d.id AND b.predecessor IS NULL
                LEFT JOIN market.stream_session_events e ON e.id=b.legacy_completion_id
                WHERE d.config->'book_delivery_release'->>'delivery'='retained'
                   OR b.contract->>'delivery'='retained'
                ORDER BY d.id
            """)).all()
        for row in roots:
            review = BookDeliveryRelease.active_for(row.config)
            if (review.delivery != "retained" or not row.fenced or row.contract_version != L2_BOOK_FACT_VERSION
                    or row.definition_generation != review.definition_generation + 1
                    or row.control_generation < review.control_generation
                    or (row.prior_session, row.prior_lease) != (review.session_id, review.lease_generation)
                    or _json(row.contract) != _json(book_contract(row))):
                raise ValueError("market_book_retained_handoff_mismatch")
        return tuple(row.definition_id for row in roots)

    def next_book_quote_head(self, *, definition_id, verifier):
        """Find the oldest outstanding source since the last admitted handoff."""
        latest = self.latest_book_session(definition_id=definition_id)
        if latest is None:
            raise ValueError("market_book_retained_contract_required")
        current = selected = self.book_quote_head(session_id=latest["session_id"], verifier=verifier)
        # A first pin already required the preceding source and delivery to finish.
        # Only an unstarted suffix can still have work behind it.
        visited = set()
        while current.ordinal is None and current.predecessor is not None:
            visited.add(current.session_id)
            if current.predecessor in visited:
                raise RuntimeError("market_book_quote_binding_changed")
            prior = self.book_quote_head(session_id=current.predecessor, verifier=verifier)
            if (prior.definition_id != definition_id or prior.source_id != current.source_id
                    or prior.series_id != current.series_id or prior.contract != current.contract):
                raise RuntimeError("market_book_quote_binding_changed")
            if not prior.manifest_id:
                if not prior.interruption:
                    raise RuntimeError("market_book_quote_predecessor_open")
            elif (not prior.completed or prior.unfinished is not None or prior.anchor != prior.manifest_id
                  or prior.previous["interruption_hash"] != prior.interruption):
                selected = prior
            elif not (prior.terminal or prior.interruption):
                raise RuntimeError("market_book_quote_predecessor_open")
            elif prior.previous["through_prefix_hash"] != prior.prefix:
                raise RuntimeError("market_book_quote_predecessor_unresolved")
            current = prior
        return selected

    def book_quote_head(self, *, session_id, verifier):
        """One statement snapshot. Never hold it during verification or feature writes."""
        with db.session() as session:
            head = session.execute(text("""
                SELECT b.session_id,b.definition_id,b.source_id,b.series_id,b.contract,b.predecessor,
                       s.manifest_id,s.storage_day,s.digest,s.terminal,c.receipt->>'prefix_hash' AS prefix,
                       CAST(c.receipt->>'known_at' AS timestamptz) AS source_at,
                       (SELECT max(high.max_commit_seq) FROM market.book_segments high
                        WHERE high.series_id=b.series_id) AS ceiling,
                       e.evidence_hash AS interruption,e.evidence->>'digest' AS interrupted_digest,
                       e.known_at AS interrupted_at,
                       e.definition_id=b.definition_id AND e.evidence ? 'digest' AS marker_bound,
                       latest.ordinal,p.evidence AS pin,p.evidence->'decision' AS previous,
                       p.evidence->'unfinished' AS unfinished,anchor.manifest_id AS anchor,
                       r.completed,r.evidence->>'input_hash' AS input_hash,r.manifest_id AS result_manifest,
                       statement_timestamp() AS cutoff,clock_timestamp() AS computed
                FROM market.book_segment_sessions b
                LEFT JOIN LATERAL (
                    SELECT ordinal FROM market.book_quote_decisions
                    WHERE session_id=b.session_id ORDER BY ordinal DESC LIMIT 1
                ) latest ON true
                LEFT JOIN market.book_quote_decisions p ON p.session_id=b.session_id
                    AND p.ordinal=latest.ordinal AND NOT p.completed
                LEFT JOIN market.book_quote_decisions r ON r.session_id=b.session_id
                    AND r.ordinal=latest.ordinal AND r.completed
                LEFT JOIN market.book_segments anchor ON anchor.manifest_id=p.manifest_id
                    AND anchor.session_id=b.session_id
                LEFT JOIN LATERAL (
                    -- Select the next original spool before consulting its
                    -- certificate. Never skip a missing receipt or batch tails.
                    SELECT manifest_id FROM market.book_segments WHERE session_id=b.session_id
                      AND (connection_epoch,first_receive_ordinal) >
                          (coalesce(anchor.connection_epoch,-1),coalesce(anchor.first_receive_ordinal,0))
                    ORDER BY connection_epoch,first_receive_ordinal LIMIT 1
                ) fresh ON true
                LEFT JOIN market.book_segments s ON s.manifest_id=coalesce(fresh.manifest_id,anchor.manifest_id)
                LEFT JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id
                    AND c.verifier_version=:v AND c.digest=s.digest
                LEFT JOIN market.stream_session_events e ON e.session_id=b.session_id AND e.event_type=:event
                    AND NOT EXISTS (
                        SELECT FROM market.book_segments later WHERE later.session_id=b.session_id
                        AND (later.connection_epoch,later.first_receive_ordinal) >
                            (s.connection_epoch,s.first_receive_ordinal))
                WHERE b.session_id=:sid AND b.contract->>'delivery'='retained'
            """), {"sid": session_id, "v": verifier, "event": _BOOK_INTERRUPTION}).one_or_none()
        if head is None:
            raise ValueError("market_book_retained_contract_required")
        if (head.contract.get("definition_id") != head.definition_id
                or head.contract.get("series_id") != head.series_id):
            raise RuntimeError("market_book_quote_binding_changed")
        if head.interruption is not None and (not head.marker_bound or head.interrupted_digest != head.digest
                                              or head.interrupted_at > head.cutoff):
            raise RuntimeError("market_book_quote_interruption_changed")
        if head.ordinal is not None:
            pin = head.pin
            if (not pin or pin.get("version") != "market.book.quotes.v2"
                    or pin.get("session") != session_id or pin.get("ordinal") != head.ordinal
                    or pin.get("contract") != _stable_hash(head.contract) or pin.get("verifier") != verifier
                    or "unfinished" not in pin or not head.anchor or not isinstance(head.previous, dict)
                    or head.previous.get("through_manifest_id") != head.anchor
                    or head.unfinished is not None and (not isinstance(head.unfinished, dict)
                                                        or set(head.unfinished) != {"after", "prefix", "due"})
                    or head.completed and (head.result_manifest != head.anchor or head.input_hash != _stable_hash(pin))):
                raise RuntimeError("market_book_quote_receipt_changed")
        return head

    def book_quote_context(self, *, session_id, ordinal):
        """Fetch just this retained decision and its immediate predecessor."""
        from portal.backend.db.cold_history_models import _assert_hdd_placement
        from .cold_history import cold_layout_active

        if ordinal is not None and (type(ordinal) is not int or not 1 <= ordinal < 2**63):
            raise ValueError("market_book_quote_ordinal_invalid")
        with db.session() as session:
            if not cold_layout_active(session):
                raise RuntimeError("market_book_quote_cold_required")
            _assert_hdd_placement(session, ("book_quote_decisions",), "market_book_quote_placement_required")
            owner = session.execute(text("""
                SELECT contract FROM market.book_segment_sessions WHERE session_id=:sid
            """), {"sid": session_id}).mappings().one_or_none()
            if not owner or owner["contract"].get("delivery") != "retained":
                raise ValueError("market_book_retained_contract_required")
            if ordinal is None:
                ordinal = session.scalar(text("""
                    SELECT ordinal FROM market.book_quote_decisions WHERE session_id=:sid
                    ORDER BY ordinal DESC LIMIT 1
                """), {"sid": session_id}) or 1
            rows = session.execute(text("""
                SELECT ordinal,completed,evidence FROM market.book_quote_decisions
                WHERE session_id=:sid AND ordinal BETWEEN :n-1 AND :n
            """), {"sid": session_id, "n": ordinal})
            records = {(n, completed): evidence for n, completed, evidence in rows}
        if ordinal > 1 and (ordinal - 1, True) not in records:
            raise RuntimeError("market_book_quote_predecessor_incomplete")
        return ordinal, owner["contract"], records

    def _retained_book_responses(self, states, *, contract, saved):
        """Use one short repeatable-read cut for both series. Retry at the original ceilings."""
        from core.execution_control import ExecutionControl, controlled_execution, current_execution_control
        from core.settings import get_settings
        from market_data.book_calculation import RESPONSE_MAX_ROWS, check_response_inputs
        from market_data.book_certification import unpack_book_contract
        from market_data.market_state import derive_response_features

        _, valuation = unpack_book_contract(contract)
        config = contract["config"]
        release = BookDeliveryRelease(**config["book_delivery_release"])
        if release.delivery != "retained":
            raise ValueError("market_book_retained_contract_required")
        first, last, quote_rows = _retained_response_bounds(states)
        start, end = first - timedelta(seconds=2), last + timedelta(seconds=2)
        # Reuse a bounded caller without changing its deadline or resetting its clock.
        control = current_execution_control()
        attempt = nullcontext()
        if control is None:
            control = ExecutionControl()
            policy = get_settings().market_data_lifecycle.canonical_retention
            control.limit(seconds=policy.execution_statement_timeout_ms / 1000)
            attempt = controlled_execution(control)
        elif control.remaining_seconds() is None:
            raise RuntimeError("market_book_response_attempt_deadline_required")
        with attempt, market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            now = _retained_series_clock(session, release, config)
            clock = datetime.fromisoformat(saved["computed_at"]) if saved else now
            if clock > now:
                raise RuntimeError("market_book_quote_uncertified_or_future")
            inputs = dict(computed_at=clock.isoformat(), start=start.isoformat(), end=end.isoformat(),
                          response_series_id=release.response_feature_series_id)

            def read(name, series, decode):
                ceiling = (saved[name]["commit"] if saved else
                           market_data_repo._series_commit_seq_with_session(session, series))
                rows = market_data_repo._iter_canonical_rows_with_session(
                    session, series_id=series, start=start, end=end, as_of_commit_seq=ceiling,
                    known_at_lte=clock, storage_repository=canonical_fact_storage_repository,
                    max_revisions=RESPONSE_MAX_ROWS,
                )
                facts, revisions = [], []
                for row in rows:
                    if len(facts) >= RESPONSE_MAX_ROWS:
                        raise ValueError("book_response_limit: reduce selected range")
                    record = record_from_storage_row(row)
                    if (record.series_id != series or record.market_commit_seq > ceiling
                            or record.fact.known_at > clock or not start <= record.fact.observation_time < end):
                        raise ValueError("book_response_invalid: dependency outside requested position")
                    revisions.append((record.fact_version_id, record.revision, record.market_commit_seq, record.row_hash))
                    facts.append(decode(record).fact)
                inputs[name] = dict(series=series, commit=ceiling, rows=len(revisions),
                                    revision_hash=_stable_hash({"rows": revisions}))
                return facts

            trades = read("trades", config["trade_series_id"], decode_market_trade_record)
            flows = read("flow", config["flow_feature_series_ids"]["1"], decode_trade_flow_feature_record)

        control.check()  # Include a final empty read and snapshot release.
        if saved is not None and inputs != saved:
            raise RuntimeError("market_book_response_inputs_changed")
        # The original two-second margins can clip irrelevant edge buckets.
        # A response needs a pre-state and a post-state at least one second later.
        eligible = _retained_response_flows(flows, first, last)
        check_response_inputs(
            states, trades, eligible, contract=valuation, require_complete=False,
            max_response_rows=_MAX_FRESH_ROWS - quote_rows,
        )
        responses = derive_response_features(
            states, trades, eligible, contract=valuation, series_id=release.response_feature_series_id,
            computed_at=clock,
        )
        if any(row.effective_at > clock or row.known_at > clock for row in responses):
            raise ValueError("book_response_invalid: horizon beyond cutoff")
        return inputs, responses

    def _commit_book_quote(self, *, pin, bbo, depth, responses=()):
        """Durably reserve this verified cut, then commit the exact outputs and receipt together."""
        pin = {**pin, "candidates": _quote_candidate_hash(bbo, depth, responses)}
        params = dict(sid=pin["session"], n=pin["ordinal"], mid=pin["decision"]["through_manifest_id"])
        with db.session() as session:
            if pin["ordinal"] == 1:
                _bind_quote_predecessor(session, pin)
            # The source is immutable. Its verifier is independent of this decision.
            session.execute(text("""
                INSERT INTO market.book_quote_decisions(session_id,ordinal,completed,manifest_id,evidence)
                SELECT :sid,:n,false,:mid,CAST(:pin AS jsonb) FROM market.book_segment_sessions owner
                JOIN market.book_segments s USING (session_id)
                JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id AND c.digest=s.digest
                WHERE owner.session_id=:sid AND owner.contract->>'delivery'='retained'
                  AND s.manifest_id=:mid AND c.verifier_version=:verifier
                  AND c.receipt->>'prefix_hash'=:prefix AND CAST(:computed AS timestamptz)<=clock_timestamp()
                ON CONFLICT DO NOTHING
            """), {**params, "pin": _json(pin), "verifier": pin["verifier"],
                   "prefix": pin["decision"]["through_prefix_hash"], "computed": pin["decision"]["computed_at"]})
        with db.session() as session:
            # This lock covers only publishers of the same decision. Ordinary
            # feature writes still take the existing lifecycle and series locks.
            saved = session.scalar(text("""
                SELECT evidence FROM market.book_quote_decisions
                WHERE session_id=:sid AND ordinal=:n AND NOT completed FOR UPDATE
            """), params)
            if saved is None:
                raise RuntimeError("market_book_quote_uncertified_or_future")
            if saved != pin:
                raise RuntimeError("market_book_quote_claim_changed")
            existing = session.scalar(text("""
                SELECT evidence FROM market.book_quote_decisions
                WHERE session_id=:sid AND ordinal=:n AND completed
            """), params)
            if existing is not None:
                return existing
            versions = []
            outcome = self.ingest_market_state_features(
                bbo_facts=bbo, depth_facts=depth, response_facts=responses, _session=session, _resolved_ids=versions)
            result = dict(input_hash=_stable_hash(pin), max_commit_seq=outcome.max_commit_seq,
                          inserted=outcome.inserted_count, unchanged=outcome.noop_count,
                          order="family.series.observation_time.key.v1", versions=versions)
            if "response" in pin:
                result["response_count"] = len(responses)
            session.execute(text("""
                INSERT INTO market.book_quote_decisions(session_id,ordinal,completed,manifest_id,evidence)
                VALUES(:sid,:n,true,:mid,CAST(:result AS jsonb))
            """), {**params, "result": _json(result)})
        return result

    def ingest_market_state_features(
        self,
        *,
        bbo_facts: Iterable[BboFeatureFact] = (),
        depth_facts: Iterable[DepthFeatureFact] = (),
        flow_facts: Iterable[TradeFlowFeatureFact] = (),
        basis_facts: Iterable[BasisFeatureFact] = (),
        derivative_facts: Iterable[DerivativeStateFeatureFact] = (),
        response_facts: Iterable[ResponseFeatureFact] = (),
        _session=None,
        _resolved_ids: list[str] | None = None,
    ) -> FeatureIngestionOutcome:
        """Persist one deterministic canonical market-state feature batch.

        A caller owning the transaction can collect the exact output IDs
        and commit its receipt atomically. Never reuse them on rollback.
        """
        if _resolved_ids is not None and (_session is None or _resolved_ids):
            raise ValueError("market_feature_receipt_requires_fresh_transaction_output")
        resolved = [] if _resolved_ids is not None else None

        typed_families = (
            (
                "market_bbo_feature_canonicalization",
                tuple(bbo_facts),
                canonicalize_bbo_feature,
            ),
            (
                "market_depth_feature_canonicalization",
                tuple(depth_facts),
                canonicalize_depth_feature,
            ),
            (
                "market_trade_flow_feature_canonicalization",
                tuple(flow_facts),
                canonicalize_trade_flow_feature,
            ),
            (
                "market_futures_spot_basis_canonicalization",
                tuple(basis_facts),
                canonicalize_basis_feature,
            ),
            (
                "market_derivative_state_canonicalization",
                tuple(derivative_facts),
                canonicalize_derivative_state_feature,
            ),
            (
                "market_response_feature_canonicalization",
                tuple(response_facts),
                canonicalize_response_feature,
            ),
        )
        requested_count = sum(
            len(rows) for _operation, rows, _adapter in typed_families
        )
        if requested_count == 0:
            return FeatureIngestionOutcome(
                inserted_count=0,
                noop_count=0,
                max_commit_seq=0,
                material_hashes=(),
            )
        derived_source_id = market_data_repo.register_source(
            DERIVED_MARKET_STATE_SOURCE,
            _session=_session,
            lineage={
                "schema_version": "market.derived_source_lineage.v1",
                "authority": "QT deterministic market-state transforms",
            },
        )
        canonical_families = tuple(
            (
                operation,
                tuple(
                    (fact, adapter(fact, source=DERIVED_MARKET_STATE_SOURCE))
                    for fact in rows
                ),
            )
            for operation, rows, adapter in typed_families
        )
        material_hashes = tuple(
            fact.material_hash
            for _operation, rows, _adapter in typed_families
            for fact in rows
        )
        inserted = 0
        noop = 0
        max_commit_seq = 0

        with (db.session() if _session is None else nullcontext(_session)) as session:
            from .market_lifecycle import market_storage_lifecycle_repository
            market_storage_lifecycle_repository.acquire_publication_lock(session)
            bbo_rows = typed_families[0][1]
            depth_rows = typed_families[1][1]
            flow_rows = typed_families[2][1]
            basis_rows = typed_families[3][1]
            derivative_rows = typed_families[4][1]
            response_rows = typed_families[5][1]

            book_rows = (*bbo_rows, *depth_rows)
            positions = [f.source_position.material() for f in book_rows]
            positions.extend(position.material() for f in response_rows for position in (
                f.pre_book_source_position, f.trough_book_source_position, f.post_book_source_position))
            managed_sources = _managed_book_sources(session, positions)
            for fact in book_rows:
                _require_book_state_source(
                    session, feature=fact, managed_sources=managed_sources,
                    series_id=fact.source_l2_series_id,
                    position=fact.source_position.material(),
                    validity_interval_id=fact.validity_interval_id,
                    state_hash=fact.source_state_hash,
                )
            for fact in flow_rows:
                _require_material_source(
                    session,
                    series_id=fact.source_trade_flow_series_id,
                    material_hash=fact.aggregate_material_hash,
                )
            for fact in basis_rows:
                _require_canonical_typed_material_source(
                    session,
                    series_id=fact.futures_series_id,
                    evidence_key="_qt_bbo_evidence",
                    material_hash=fact.futures_bbo_material_hash,
                )
                _require_canonical_typed_material_source(
                    session,
                    series_id=fact.spot_series_id,
                    evidence_key="_qt_bbo_evidence",
                    material_hash=fact.spot_bbo_material_hash,
                )
            for fact in derivative_rows:
                for series_id, commit_seq in (
                    (fact.oi_series_id, fact.oi_market_commit_seq),
                    (fact.funding_series_id, fact.funding_market_commit_seq),
                ):
                    if series_id is None:
                        continue
                    found = session.execute(
                        text(
                            "SELECT 1 FROM market.fact_versions "
                            "WHERE series_id = :series_id "
                            "AND market_commit_seq = :commit_seq LIMIT 1"
                        ),
                        {
                            "series_id": int(series_id),
                            "commit_seq": int(commit_seq),
                        },
                    ).scalar_one_or_none()
                    if found is None and _cold_enabled(session):
                        cold = canonical_fact_storage_repository.cold_history(session)
                        fact_id = cold.commit_candidate_id(session, series_id=int(series_id), commit_seq=int(commit_seq))
                        if fact_id is not None:
                            source = cold.read_by_ids(session, [fact_id])[fact_id]
                            if source["series_id"] != int(series_id) or source["market_commit_seq"] != int(commit_seq):
                                raise RuntimeError(f"market_derivative_cold_source_mismatch: fact_version_id={fact_id}")
                            found = 1
                    if found is None:
                        raise ValueError(
                            "market_feature_source_incomplete: canonical "
                            "derivative source is missing"
                        )
            for fact in response_rows:
                _require_canonical_typed_material_source(
                    session,
                    series_id=fact.source_flow_feature_series_id,
                    evidence_key="_qt_trade_flow_feature_evidence",
                    material_hash=fact.source_flow_material_hash,
                )
                for position, state_hash in (
                    (fact.pre_book_source_position, fact.pre_state_hash),
                    (fact.trough_book_source_position, fact.trough_state_hash),
                    (fact.post_book_source_position, fact.post_state_hash),
                ):
                    _require_book_state_source(
                        session, feature=fact, managed_sources=managed_sources,
                        series_id=fact.source_l2_series_id,
                        position=position.material(),
                        validity_interval_id=fact.validity_interval_id,
                        state_hash=state_hash,
                    )

            for operation, paired_rows in canonical_families:
                by_series: dict[int, list[Any]] = defaultdict(list)
                for typed, canonical in paired_rows:
                    by_series[typed.series_id].append(canonical)
                for feature_series_id, facts_for_series in sorted(by_series.items()):
                    outcome = market_data_repo.ingest_facts_in_session(
                        session,
                        series_id=feature_series_id,
                        source_id=derived_source_id,
                        facts=facts_for_series,
                        request={
                            "operation": operation,
                            "source_series_kind": "canonical_market_state",
                        },
                        source_revision=DERIVED_MARKET_STATE_SOURCE.adapter_version,
                        allow_corrections=True,
                        _resolved_ids=resolved,
                    )
                    if (
                        outcome.inserted_count
                        + outcome.corrected_count
                        + outcome.noop_count
                        != len(facts_for_series)
                    ):
                        raise RuntimeError(
                            "market_feature_ingest_corrupt: canonical writer "
                            "outcome mismatch"
                        )
                    inserted += outcome.inserted_count + outcome.corrected_count
                    noop += outcome.noop_count
                    max_commit_seq = max(max_commit_seq, outcome.max_commit_seq)

        if resolved is not None:
            if len(resolved) != requested_count:
                raise RuntimeError("market_feature_receipt_coverage_incomplete")
            _resolved_ids.extend(resolved)
        return FeatureIngestionOutcome(
            inserted_count=inserted,
            noop_count=noop,
            max_commit_seq=max_commit_seq,
            material_hashes=material_hashes,
        )

    def read_bbo_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[BboFeatureFact, ...]:
        records = market_data_repo.read_facts(
            series_id=int(series_id),
            start=_utc(start),
            end=_utc(end),
            known_at_lte=_utc(known_at),
            as_of_commit_seq=as_of_commit_seq,
        )
        return tuple(
            decode_bbo_feature_record(record).fact for record in records
        )

    def read_depth_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[DepthFeatureFact, ...]:
        records = market_data_repo.read_facts(
            series_id=int(series_id),
            start=_utc(start),
            end=_utc(end),
            known_at_lte=_utc(known_at),
            as_of_commit_seq=as_of_commit_seq,
        )
        return tuple(
            decode_depth_feature_record(record).fact for record in records
        )

    def read_trade_flow_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[TradeFlowFeatureFact, ...]:
        return tuple(
            decode_trade_flow_feature_record(record).fact
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                known_at_lte=_utc(known_at),
                as_of_commit_seq=as_of_commit_seq,
            )
        )

    def read_basis_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[BasisFeatureFact, ...]:
        return tuple(
            decode_basis_feature_record(record).fact
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                known_at_lte=_utc(known_at),
                as_of_commit_seq=as_of_commit_seq,
            )
        )

    def read_derivative_state_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[DerivativeStateFeatureFact, ...]:
        return tuple(
            decode_derivative_state_feature_record(record).fact
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                known_at_lte=_utc(known_at),
                as_of_commit_seq=as_of_commit_seq,
            )
        )

    def read_response_features(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: datetime,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[ResponseFeatureFact, ...]:
        return tuple(
            decode_response_feature_record(record).fact
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                known_at_lte=_utc(known_at),
                as_of_commit_seq=as_of_commit_seq,
            )
        )

    def read_feature_records(
        self,
        *,
        fact_type: str,
        series_id: int,
        start: datetime,
        end: datetime,
        known_at: Optional[datetime] = None,
        as_of_commit_seq: Optional[int] = None,
    ) -> tuple[TypedFeatureRecord, ...]:
        """Read a canonical market-state family as typed projections."""

        normalized_type = str(fact_type or "").strip().lower()
        decoders = {
            "market.bbo": decode_bbo_feature_record,
            "market.depth_observation": decode_depth_feature_record,
            "market.trade_flow_feature": decode_trade_flow_feature_record,
            "market.futures_spot_relationship": decode_basis_feature_record,
            "market.derivative_state": decode_derivative_state_feature_record,
            "market.market_response": decode_response_feature_record,
        }
        decoder = decoders.get(normalized_type)
        if decoder is None:
            raise ValueError(
                f"market_feature_read_unsupported: fact_type={normalized_type or '<missing>'}"
            )
        decision_time = known_at or datetime.max.replace(tzinfo=UTC)
        return tuple(
            decoder(record)
            for record in market_data_repo.read_facts(
                series_id=int(series_id),
                start=_utc(start),
                end=_utc(end),
                known_at_lte=_utc(decision_time),
                as_of_commit_seq=as_of_commit_seq,
            )
        )


def _coverage_version(row: Mapping[str, Any]) -> TradeCoverageIntervalVersion:
    coverage = TradeCoverageIntervalVersion(
        interval_id=str(row["interval_id"]),
        revision=int(row["revision"]),
        definition_id=str(row["definition_id"]),
        session_id=str(row["session_id"]),
        connection_epoch=int(row["connection_epoch"]),
        provider_product_id=str(row["provider_product_id"]),
        channel=str(row["channel"]),
        status=str(row["status"]),
        ordering_assurance=str(row["ordering_assurance"]),
        archive_status=str(row["archive_status"]),
        opening_raw_record_id=str(row["opening_raw_record_id"]),
        opening_receive_ordinal=int(row["opening_receive_ordinal"]),
        opening_effective_at=row["opening_effective_at"],
        last_raw_record_id=str(row["last_raw_record_id"]),
        last_receive_ordinal=int(row["last_receive_ordinal"]),
        last_effective_at=row["last_effective_at"],
        canonicalization_watermark_ordinal=int(
            row["canonicalization_watermark_ordinal"]
        ),
        archive_complete_through_ordinal=int(
            row["archive_complete_through_ordinal"]
        ),
        known_at=row["known_at"],
        closing_raw_record_id=row["closing_raw_record_id"],
        closing_receive_ordinal=(
            int(row["closing_receive_ordinal"])
            if row["closing_receive_ordinal"] is not None
            else None
        ),
        closing_effective_at=row["closing_effective_at"],
        first_provider_sequence_num=row["first_provider_sequence_num"],
        last_provider_sequence_num=row["last_provider_sequence_num"],
        gap_quality_event_ids=tuple(row["gap_quality_event_ids"] or ()),
        opening_evidence=dict(row["opening_evidence"] or {}),
        closing_evidence=dict(row["closing_evidence"] or {}),
    )
    if coverage.material_hash != str(row["material_hash"]):
        raise RuntimeError("market_stream_coverage_storage_corrupt: hash mismatch")
    return coverage


def _trade_record(row: Mapping[str, Any]) -> MarketTradeRecord:
    fact = MarketTradeFact(
        provider_product_id=row["provider_product_id"],
        provider_trade_id=row["provider_trade_id"],
        delivery_kind=TradeDeliveryKind(row["delivery_kind"]),
        price=Decimal(row["price"]),
        provider_size=Decimal(row["provider_size"]),
        provider_size_unit=row["provider_size_unit"],
        maker_side=MarketSide(row["maker_side"]),
        aggressor_side=MarketSide(row["aggressor_side"]) if row["aggressor_side"] else None,
        aggressor_transform_version=row["aggressor_transform_version"],
        contract_quantity=Decimal(row["contract_quantity"]) if row["contract_quantity"] is not None else None,
        base_quantity=Decimal(row["base_quantity"]) if row["base_quantity"] is not None else None,
        quote_notional=Decimal(row["quote_notional"]) if row["quote_notional"] is not None else None,
        base_currency=row["base_currency"],
        quote_currency=row["quote_currency"],
        product_definition_version_id=row["product_definition_version_id"],
        provider_event_time=row["provider_event_time"],
        provider_message_time=row["provider_message_time"],
        received_at=row["received_at"],
        accepted_at=row["accepted_at"],
        known_at=row["known_at"],
        provider_sequence_num=row["provider_sequence_num"],
        connection_epoch=row["connection_epoch"],
        receive_ordinal=row["receive_ordinal"],
        event_ordinal=row["event_ordinal"],
        trade_ordinal=row["trade_ordinal"],
        raw_record_id=row["raw_record_id"],
        coverage_interval_id=row["coverage_interval_id"],
    )
    if fact.material_hash != row["material_hash"] or fact.row_hash != row["row_hash"]:
        raise RuntimeError("market_trade_storage_corrupt: hash mismatch")
    return MarketTradeRecord(
        version_id=str(row["id"]),
        series_id=int(row["series_id"]),
        source_id=int(row["source_id"]),
        revision=int(row["revision"]),
        market_commit_seq=int(row["market_commit_seq"]),
        provenance_hash=str(row["provenance_hash"]),
        quality=dict(row["quality"] or {}),
        fact=fact,
    )


def _aggregate_record(row: Mapping[str, Any]) -> TradeFlowAggregateRecord:
    fact = TradeFlowAggregateFact(
        interval_seconds=int(row["interval_seconds"]),
        bucket_start=row["bucket_start"],
        bucket_end=row["bucket_end"],
        trade_count=int(row["trade_count"]),
        maker_buy_count=int(row["maker_buy_count"]),
        maker_sell_count=int(row["maker_sell_count"]),
        aggressor_buy_count=int(row["aggressor_buy_count"]) if row["aggressor_buy_count"] is not None else None,
        aggressor_sell_count=int(row["aggressor_sell_count"]) if row["aggressor_sell_count"] is not None else None,
        contract_volume=Decimal(row["contract_volume"]) if row["contract_volume"] is not None else None,
        base_volume=Decimal(row["base_volume"]) if row["base_volume"] is not None else None,
        quote_notional=Decimal(row["quote_notional"]) if row["quote_notional"] is not None else None,
        maker_buy_base_volume=Decimal(row["maker_buy_base_volume"]) if row["maker_buy_base_volume"] is not None else None,
        maker_sell_base_volume=Decimal(row["maker_sell_base_volume"]) if row["maker_sell_base_volume"] is not None else None,
        aggressor_buy_base_volume=Decimal(row["aggressor_buy_base_volume"]) if row["aggressor_buy_base_volume"] is not None else None,
        aggressor_sell_base_volume=Decimal(row["aggressor_sell_base_volume"]) if row["aggressor_sell_base_volume"] is not None else None,
        cvd_delta=Decimal(row["cvd_delta"]) if row["cvd_delta"] is not None else None,
        cvd_unit=row["cvd_unit"],
        open_price=Decimal(row["open_price"]) if row["open_price"] is not None else None,
        high_price=Decimal(row["high_price"]) if row["high_price"] is not None else None,
        low_price=Decimal(row["low_price"]) if row["low_price"] is not None else None,
        close_price=Decimal(row["close_price"]) if row["close_price"] is not None else None,
        first_trade_id=row["first_trade_id"],
        last_trade_id=row["last_trade_id"],
        first_receive_ordinal=int(row["first_receive_ordinal"]) if row["first_receive_ordinal"] is not None else None,
        last_receive_ordinal=int(row["last_receive_ordinal"]) if row["last_receive_ordinal"] is not None else None,
        coverage_interval_id=row["coverage_interval_id"],
        coverage_revision=int(row["coverage_revision"]) if row["coverage_revision"] is not None else None,
        aggregate_complete=bool(row["aggregate_complete"]),
        archive_complete=bool(row["archive_complete"]),
        canonicalization_complete=bool(row["canonicalization_complete"]),
        late_trade_count=int(row["late_trade_count"]),
        known_at=row["known_at"],
        input_fingerprint=row["input_fingerprint"],
    )
    if fact.material_hash != row["material_hash"]:
        raise RuntimeError("market_trade_flow_storage_corrupt: hash mismatch")
    return TradeFlowAggregateRecord(
        version_id=str(row["id"]),
        series_id=int(row["series_id"]),
        revision=int(row["revision"]),
        market_commit_seq=int(row["market_commit_seq"]),
        aggregation_version=str(row["aggregation_version"]),
        provenance_hash=str(row["provenance_hash"]),
        quality=dict(row["quality"] or {}),
        fact=fact,
    )


market_structure_repository = PostgresMarketStructureRepository()


__all__ = [
    "AggregateIngestionOutcome",
    "ArchiveCommitResult",
    "BookIngestionOutcome",
    "FeatureIngestionOutcome",
    "MarketStructureOwnershipError",
    "MarketTradeConflictError",
    "PostgresMarketStructureRepository",
    "StreamClaim",
    "TradeIngestionOutcome",
    "market_structure_repository",
]
