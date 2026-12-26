"""Canonical PostgreSQL repository for market-data facts and datasets."""

from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from contextlib import nullcontext
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Optional
from portal.backend.db.execution_control import owned_connection_cancel
from .fact_archive_generation import material_alias_projection
from core.execution_control import (
    consume_execution_json, consume_execution_resource, current_execution_control,
    execution_checkpoint, measure_execution_stage,
)

from market_data.canonical import (
    CanonicalFact,
    CanonicalFactRecord,
    build_canonical_fact_provenance_hash,
    build_canonical_fact_series_material_hash,
    build_fact_version_id,
)
from market_data.canonical_storage import (
    LEGACY_MATERIAL_EVIDENCE_KEYS,
    record_from_storage_row as _canonical_row_to_record,
    record_to_storage_row,
    source_from_storage_row as _canonical_source,
)
from market_data.cold_history import select_fact_rows
from ..canonical_read_metrics import observe_read_iterator
from market_data.contracts import (
    CANDLE_FACT_TYPE,
    FUNDING_RATE_FACT_TYPE,
    FUNDING_RATE_FACT_VERSION,
    OPEN_INTEREST_FACT_TYPE,
    OPEN_INTEREST_FACT_VERSION,
    CandleFact,
    CandleRecord,
    DatasetSeriesRequest,
    FundingRateFact,
    FundingRateRecord,
    MarketDataRecord,
    NumericFact,
    NumericFactRecord,
    TypedFeatureRecord,
    OpenInterestFact,
    OpenInterestRecord,
    SourceIdentity,
    build_candle_material_hash,
    build_dataset_identity_hash,
    dataset_series_identity_payload,
    build_funding_rate_material_hash,
    build_open_interest_material_hash,
    build_numeric_fact_material_hash,
    build_provenance_hash,
    build_quality_hash,
    build_typed_feature_material_hash,
    record_effective_time,
)
from market_data.fact_registry import (
    NORMALIZED_FACT_VERSION,
    get_fact_contract,
    get_fact_payload_schema,
    supported_fact_contracts,
)
from market_data.store import FrozenDataset, IngestionOutcome
from market_data.structure import (
    MARKET_TRADE_FACT_TYPE,
    TRADE_FLOW_FACT_TYPE,
    build_market_trade_material_hash,
    build_trade_flow_material_hash,
)
from sqlalchemy import text

from ....db import db
from ....db.fact_storage_schema import current_fact_storage_day

from .market_lifecycle import market_storage_lifecycle_repository
from .cold_history import cold_layout_active, cold_page_is_visible, publish_cold_candle_rows
from .fact_storage import (
    CANONICAL_ROW_COLUMNS, CANONICAL_ROW_FROM,
    CANONICAL_RANGE_ROW_FROM, CANONICAL_RANGE_HEADER_FROM,
    canonical_fact_storage_repository,
)


_SERIES_IDENTITY_VERSION = "market_series.v1"
_DIMENSIONAL_SERIES_IDENTITY_VERSION = "market_series.v2"
_MANAGED_L2_BOOK_CONTRACT_VERSION = "market.l2_book.v1"


def _observation_runs(rows, step_seconds):
    runs = {}
    sources = {}
    counts = Counter()
    step = timedelta(seconds=step_seconds)
    for row in rows:
        key = row["source_identity_key"]
        sources[key] = {
            "provider": row["source_provider"], "venue": row["source_venue"],
            "source_kind": row["source_kind"], "adapter_version": row["source_adapter_version"],
        }
        counts[key] += 1
        timestamp = row["observation_time"]
        source_runs = runs.setdefault(row["source_id"], [])
        if source_runs and timestamp <= source_runs[-1]["last"]:
            continue
        if source_runs and timestamp == source_runs[-1]["last"] + step:
            source_runs[-1]["last"] = timestamp
        else:
            source_runs.append({"first": timestamp, "last": timestamp})
    ordered = sorted(
        ((run["first"], source_id, run) for source_id, values in runs.items() for run in values),
        key=lambda item: (item[0], item[1]),
    )
    intervals = [run for _, _, run in ordered]
    return {
        "row_count": sum(counts.values()), "timeframe_seconds": step_seconds,
        "first_observation_at": intervals[0]["first"] if intervals else None,
        "source_summary": {"sources": sources, "counts": dict(counts)},
        "observation_intervals": intervals,
    }


def _json_text(value: Mapping[str, Any] | None) -> str:
    return json.dumps(dict(value or {}), sort_keys=True, separators=(",", ":"), default=str)


def _json_mapping_array_text(
    value: Sequence[Mapping[str, Any]] | None,
) -> str:
    return json.dumps(
        [dict(item) for item in value or ()],
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _stable_hash(value: Mapping[str, Any]) -> str:
    return hashlib.sha256(_json_text(value).encode("utf-8")).hexdigest()


def _iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _observation_key(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _source_provenance(fact: CanonicalFact) -> dict[str, Any]:
    provenance = dict(fact.provenance)
    provenance.pop("_qt_migration", None)
    provenance.pop("_qt_numeric_evidence", None)
    return provenance


def _canonical_to_candle_record(row: Mapping[str, Any]) -> CandleRecord:
    record = _canonical_row_to_record(row)
    payload = record.fact.payload
    fact = CandleFact(
        open_time=record.fact.observation_time,
        close_time=payload["close_time"],
        open=payload["open"],
        high=payload["high"],
        low=payload["low"],
        close=payload["close"],
        volume=payload.get("volume"),
        trade_count=payload.get("trade_count"),
        source_published_at=record.fact.source_published_at,
        received_at=record.fact.received_at,
        accepted_at=record.fact.accepted_at,
        known_at=record.fact.known_at,
        known_at_method=record.fact.known_at_method,
    )
    return CandleRecord(
        series_id=record.series_id,
        revision=record.revision,
        market_commit_seq=record.market_commit_seq,
        ingestion_run_id=str(record.ingestion_run_id or ""),
        source_identity_key=record.fact.source.identity_key,
        source=record.fact.source,
        provenance=_source_provenance(record.fact),
        fact=fact,
        canonical_material_hash=record.fact.material_hash,
    )


def _canonical_to_open_interest_record(
    row: Mapping[str, Any],
) -> OpenInterestRecord:
    record = _canonical_row_to_record(row)
    payload = record.fact.payload
    fact = OpenInterestFact(
        sample_time=record.fact.observation_time,
        sample_time_method=record.fact.observation_time_method,
        value=payload["value"],
        unit=payload["unit"],
        source_published_at=record.fact.source_published_at,
        received_at=record.fact.received_at,
        accepted_at=record.fact.accepted_at,
        known_at=record.fact.known_at,
        known_at_method=record.fact.known_at_method,
    )
    return OpenInterestRecord(
        series_id=record.series_id,
        revision=record.revision,
        market_commit_seq=record.market_commit_seq,
        ingestion_run_id=str(record.ingestion_run_id or ""),
        source_identity_key=record.fact.source.identity_key,
        source=record.fact.source,
        provenance=_source_provenance(record.fact),
        fact=fact,
        canonical_material_hash=record.fact.material_hash,
    )


def _canonical_to_funding_rate_record(
    row: Mapping[str, Any],
) -> FundingRateRecord:
    record = _canonical_row_to_record(row)
    payload = record.fact.payload
    fact = FundingRateFact(
        sample_time=record.fact.observation_time,
        sample_time_method=record.fact.observation_time_method,
        rate=payload["rate"],
        funding_time=payload["funding_time"],
        interval_seconds=payload["interval_seconds"],
        unit=payload["unit"],
        source_published_at=record.fact.source_published_at,
        received_at=record.fact.received_at,
        accepted_at=record.fact.accepted_at,
        known_at=record.fact.known_at,
        known_at_method=record.fact.known_at_method,
    )
    return FundingRateRecord(
        series_id=record.series_id,
        revision=record.revision,
        market_commit_seq=record.market_commit_seq,
        ingestion_run_id=str(record.ingestion_run_id or ""),
        source_identity_key=record.fact.source.identity_key,
        source=record.fact.source,
        provenance=_source_provenance(record.fact),
        fact=fact,
        canonical_material_hash=record.fact.material_hash,
    )


def _canonical_to_numeric_record(row: Mapping[str, Any]) -> NumericFactRecord:
    record = _canonical_row_to_record(row)
    payload = record.fact.payload
    evidence = record.fact.provenance.get("_qt_numeric_evidence")
    if not isinstance(evidence, Mapping):
        migration = record.fact.provenance.get("_qt_migration")
        evidence = migration if isinstance(migration, Mapping) else None
    if evidence is None or not evidence.get("source_event_material_hash"):
        raise RuntimeError(
            "market_data_corrupt: numeric canonical Fact lacks source-event evidence "
            f"fact_version_id={record.fact_version_id}"
        )
    dimensions = dict(row.get("series_dimensions") or {})
    if dict(evidence.get("series_dimensions") or {}) != dimensions:
        raise RuntimeError(
            "market_data_corrupt: numeric canonical Fact dimensions disagree with series "
            f"fact_version_id={record.fact_version_id}"
        )
    fact = NumericFact(
        fact_type=record.fact.fact_type,
        contract_version=record.fact.payload_schema_id,
        value=payload["value"],
        raw_value=str(payload["raw_value"]),
        unit=str(payload["unit"]),
        dimensions=dimensions,
        effective_at=record.fact.observation_time,
        effective_at_method=record.fact.observation_time_method,
        source_published_at=record.fact.source_published_at,
        received_at=record.fact.received_at,
        accepted_at=record.fact.accepted_at,
        known_at=record.fact.known_at,
        known_at_method=record.fact.known_at_method,
        source_event_key=record.fact.external_event_key
        or record.fact.observation_key,
        source_event_group_key=record.fact.external_event_group_key,
        source_event_component_key=record.fact.external_event_component_key,
        source_event_material_hash=str(evidence["source_event_material_hash"]),
        state=record.fact.state.value,
    )
    return NumericFactRecord(
        series_id=record.series_id,
        revision=record.revision,
        market_commit_seq=record.market_commit_seq,
        ingestion_run_id=str(record.ingestion_run_id or ""),
        source_identity_key=record.fact.source.identity_key,
        source=record.fact.source,
        provenance=_source_provenance(record.fact),
        fact=fact,
        canonical_material_hash=record.fact.material_hash,
    )


def _candle_to_canonical(
    fact: CandleFact, *, source: SourceIdentity, provenance: Mapping[str, Any]
) -> CanonicalFact:
    return CanonicalFact(
        fact_type=CANDLE_FACT_TYPE,
        payload_schema_id="candle.ohlcv.v1",
        observation_key=_observation_key(fact.open_time),
        observation_time=fact.open_time,
        observation_time_method="interval_open",
        source_published_at=fact.source_published_at,
        received_at=fact.received_at,
        accepted_at=fact.accepted_at,
        known_at=fact.known_at,
        known_at_method=fact.known_at_method,
        source=source,
        transformation_id="candle_fact_to_canonical.v1",
        payload={
            "close_time": fact.close_time,
            "open": fact.open,
            "high": fact.high,
            "low": fact.low,
            "close": fact.close,
            "volume": fact.volume,
            "trade_count": fact.trade_count,
        },
        provenance=dict(provenance),
    )


def _open_interest_to_canonical(
    fact: OpenInterestFact, *, source: SourceIdentity, provenance: Mapping[str, Any]
) -> CanonicalFact:
    return CanonicalFact(
        fact_type=OPEN_INTEREST_FACT_TYPE,
        payload_schema_id=OPEN_INTEREST_FACT_VERSION,
        observation_key=_observation_key(fact.sample_time),
        observation_time=fact.sample_time,
        observation_time_method=fact.sample_time_method,
        source_published_at=fact.source_published_at,
        received_at=fact.received_at,
        accepted_at=fact.accepted_at,
        known_at=fact.known_at,
        known_at_method=fact.known_at_method,
        source=source,
        transformation_id="open_interest_fact_to_canonical.v1",
        payload={"value": fact.value, "unit": fact.unit},
        provenance=dict(provenance),
    )


def _funding_rate_to_canonical(
    fact: FundingRateFact, *, source: SourceIdentity, provenance: Mapping[str, Any]
) -> CanonicalFact:
    return CanonicalFact(
        fact_type=FUNDING_RATE_FACT_TYPE,
        payload_schema_id=FUNDING_RATE_FACT_VERSION,
        observation_key=_observation_key(fact.sample_time),
        observation_time=fact.sample_time,
        observation_time_method=fact.sample_time_method,
        source_published_at=fact.source_published_at,
        received_at=fact.received_at,
        accepted_at=fact.accepted_at,
        known_at=fact.known_at,
        known_at_method=fact.known_at_method,
        source=source,
        transformation_id="funding_rate_fact_to_canonical.v1",
        payload={
            "rate": fact.rate,
            "funding_time": fact.funding_time,
            "interval_seconds": fact.interval_seconds,
            "unit": fact.unit,
        },
        provenance=dict(provenance),
    )


def _numeric_to_canonical(
    fact: NumericFact, *, source: SourceIdentity, provenance: Mapping[str, Any]
) -> CanonicalFact:
    canonical_provenance = dict(provenance)
    if "_qt_numeric_evidence" in canonical_provenance:
        raise ValueError(
            "market_data_ingest_invalid: provenance uses reserved _qt_numeric_evidence"
        )
    canonical_provenance["_qt_numeric_evidence"] = {
        "source_event_material_hash": fact.source_event_material_hash,
        "series_dimensions": dict(fact.dimensions),
    }
    return CanonicalFact(
        fact_type=fact.fact_type,
        payload_schema_id=fact.contract_version,
        observation_key=fact.source_event_key,
        observation_time=fact.effective_at,
        observation_time_method=fact.effective_at_method,
        source_published_at=fact.source_published_at,
        received_at=fact.received_at,
        accepted_at=fact.accepted_at,
        known_at=fact.known_at,
        known_at_method=fact.known_at_method,
        source=source,
        transformation_id="numeric_fact_to_canonical.v1",
        external_event_key=fact.source_event_key,
        external_event_group_key=fact.source_event_group_key,
        external_event_component_key=fact.source_event_component_key,
        state=fact.state.value,
        payload={
            "value": fact.value,
            "raw_value": fact.raw_value,
            "unit": fact.unit,
        },
        provenance=canonical_provenance,
    )


def _decode_core_canonical_rows(
    fact_type: str, rows: Sequence[Mapping[str, Any]]
) -> list[MarketDataRecord]:
    if fact_type == CANDLE_FACT_TYPE:
        return [_canonical_to_candle_record(row) for row in rows]
    if fact_type == OPEN_INTEREST_FACT_TYPE:
        return [_canonical_to_open_interest_record(row) for row in rows]
    if fact_type == FUNDING_RATE_FACT_TYPE:
        return [_canonical_to_funding_rate_record(row) for row in rows]
    if get_fact_contract(fact_type).uses_exact_numeric_storage:
        return [_canonical_to_numeric_record(row) for row in rows]
    raise RuntimeError(
        f"market_dataset_unsupported_canonical_fact: fact_type={fact_type}"
    )


def _build_material_hash(
    *,
    fact_type: str,
    series_identity: Mapping[str, Any],
    records: Sequence[Any],
) -> str:
    if records and all(isinstance(record, CanonicalFactRecord) for record in records):
        return build_canonical_fact_series_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if fact_type == CANDLE_FACT_TYPE:
        return build_candle_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if fact_type == OPEN_INTEREST_FACT_TYPE:
        return build_open_interest_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if fact_type == FUNDING_RATE_FACT_TYPE:
        return build_funding_rate_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if get_fact_contract(fact_type).uses_exact_numeric_storage:
        return build_numeric_fact_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if fact_type == MARKET_TRADE_FACT_TYPE:
        return build_market_trade_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if fact_type == TRADE_FLOW_FACT_TYPE:
        return build_trade_flow_material_hash(
            series_identity=series_identity,
            records=records,
        )
    if records and all(
        isinstance(record, TypedFeatureRecord) for record in records
    ):
        return build_typed_feature_material_hash(
            series_identity=series_identity,
            records=records,
        )
    raise RuntimeError(
        f"market_dataset_unsupported_fact: fact_type={fact_type}"
    )


_TYPED_RECORD_DECODER_PAYLOAD_SCHEMAS = frozenset(
    {
        "candle.ohlcv.v1",
        "derivatives.open_interest.v1",
        "derivatives.funding_rate.v1",
        "market.reference_price.v1",
        "market.reserve_balance.v1",
        "derivatives.liquidation_volume.v1",
        "market.trade.v1",
        "market.trade_flow.v1",
        "market.trade_flow_feature.v1",
        "market.futures_spot_basis.v1",
        "market.derivative_state.v1",
        "market.market_response.v1",
    }
)
_ALL_CANONICAL_REVISIONS_SELECTION = "all_canonical_revisions.v1"
_REVISION_PRESERVING_TYPED_SCHEMAS = frozenset({
    "market.futures_spot_basis.v1", "market.derivative_state.v1", "market.trade.v1", "market.trade_flow.v1",
    "market.trade_flow_feature.v1", "market.market_response.v1",
})


def _preserves_canonical_revision_history(contract_version: str) -> bool:
    normalized = str(contract_version or "").strip().lower()
    if normalized.startswith(f"{NORMALIZED_FACT_VERSION}/"):
        # Dynamic schemas can be loaded by the canonical reader after this
        # selection decision. Never silently take a latest-only first freeze
        # just because this process has not hydrated that registered spec yet.
        return re.fullmatch(r"market\.normalized_feature\.v1/nsp_[0-9a-f]{31}", normalized) is not None
    try:
        get_fact_payload_schema(normalized)
    except ValueError:
        return False
    return (
        (normalized not in _TYPED_RECORD_DECODER_PAYLOAD_SCHEMAS
         or normalized in _REVISION_PRESERVING_TYPED_SCHEMAS)
    )


# Lineage rows include payload, provenance, and quality JSONB. Bound each query
# even when a frozen series contains hundreds of thousands of witnesses.
_LINEAGE_QUERY_BATCH_SIZE = 256


def _lineage_query_chunks(values: Sequence[Any]) -> Iterable[tuple[Any, ...]]:
    for start in range(0, len(values), _LINEAGE_QUERY_BATCH_SIZE):
        yield tuple(values[start : start + _LINEAGE_QUERY_BATCH_SIZE])


def _lineage_values_context(
    values: Sequence[Any],
    *,
    field: str,
) -> str:
    normalized = tuple(sorted({str(value) for value in values}))
    preview = ",".join(normalized[:3])
    suffix = ",..." if len(normalized) > 3 else ""
    return f"count={len(normalized)} {field}=[{preview}{suffix}]"


def _lineage_hashes_context(material_hashes: Sequence[str]) -> str:
    return _lineage_values_context(
        material_hashes,
        field="material_hashes",
    )


def _load_lineage_series_fact_types(
    session,
    *,
    series_ids: Sequence[int],
) -> dict[int, str]:
    """Load one exact fact type for every requested lineage series."""

    requested = tuple(sorted({int(series_id) for series_id in series_ids}))
    if not requested:
        return {}
    rows = session.execute(
        text(
            """
            SELECT id AS series_id, fact_type
            FROM market.series
            WHERE id = ANY(:series_ids)
            ORDER BY id
            """
        ),
        {"series_ids": list(requested)},
    ).mappings().all()
    requested_set = set(requested)
    fact_types: dict[int, str] = {}
    for row in rows:
        actual_series_id = int(row["series_id"])
        if actual_series_id not in requested_set:
            raise RuntimeError(
                "market_dataset_provenance_mismatch: lineage series lookup "
                f"returned unrequested series_id={actual_series_id}"
            )
        if actual_series_id in fact_types:
            raise RuntimeError(
                "market_dataset_provenance_ambiguous: duplicate lineage series "
                f"series_id={actual_series_id}"
            )
        fact_types[actual_series_id] = str(row["fact_type"])
    missing = tuple(
        series_id for series_id in requested if series_id not in fact_types
    )
    if missing:
        raise RuntimeError(
            "market_dataset_provenance_incomplete: source series is missing "
            f"{_lineage_values_context(missing, field='series_ids')}"
        )
    return fact_types


def _load_lineage_material_rows(
    session,
    *,
    series_id: int,
    fact_type: str,
    material_hashes: Sequence[str],
    evidence_key: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Resolve one wave of exact lineage witnesses with bounded series queries."""

    requested = tuple(sorted({str(value) for value in material_hashes}))
    if not requested:
        return {}
    base_params: dict[str, Any] = {"series_id": int(series_id)}
    if evidence_key is None:
        selection = (
            """
            SELECT id, material_hash AS lineage_material_hash
            FROM market.fact_versions
            WHERE series_id = :series_id
              AND material_hash = ANY(:material_hashes)
            """
        )
    else:
        if LEGACY_MATERIAL_EVIDENCE_KEYS.get(fact_type) != evidence_key:
            raise ValueError(f"market_dataset_provenance_key_invalid: fact_type={fact_type} evidence_key={evidence_key}")
        base_params["evidence_key"] = str(evidence_key)
        selection = (
            f"""
            SELECT versions.id, hot.provenance -> :evidence_key
                ->> 'legacy_material_hash' AS lineage_material_hash
            FROM market.fact_versions AS versions
            JOIN market.fact_hot_payloads AS hot
              ON hot.storage_day=versions.storage_day AND hot.id=versions.id
            WHERE versions.series_id = :series_id
              AND hot.provenance -> :evidence_key
                  ->> 'legacy_material_hash' = ANY(:material_hashes)
            UNION ALL
            SELECT aliases.fact_version_id AS id, aliases.material_hash AS lineage_material_hash
            FROM {material_alias_projection("aliases")}
            JOIN market.fact_versions AS versions ON versions.id=aliases.fact_version_id
            JOIN market.fact_archive_manifests AS manifest ON manifest.id=aliases.manifest_id
              AND manifest.storage_day=versions.storage_day
            JOIN market.fact_retention_partitions AS partition ON partition.storage_day=versions.storage_day
              AND partition.state IN ('verified','reclaimed')
            WHERE aliases.series_id = :series_id AND versions.series_id = :series_id
              AND aliases.evidence_key = :evidence_key
              AND aliases.material_hash = ANY(:material_hashes)
              AND NOT EXISTS (SELECT 1 FROM market.fact_hot_payloads AS hot
                              WHERE hot.storage_day=versions.storage_day AND hot.id=versions.id)
            """
        )
    statement = text(f"""
        WITH selected AS ({selection})
        SELECT {CANONICAL_ROW_COLUMNS}, selected.lineage_material_hash
        {CANONICAL_ROW_FROM}
        JOIN selected ON selected.id=versions.id
        ORDER BY selected.lineage_material_hash, versions.market_commit_seq DESC, versions.id
    """)
    candidates_by_hash: dict[str, list[dict[str, Any]]] = {}
    cold = (
        canonical_fact_storage_repository.cold_history(session)
        if cold_layout_active(session) else None
    )
    for material_hash_chunk in _lineage_query_chunks(requested):
        params = {
            **base_params,
            "material_hashes": list(material_hash_chunk),
        }
        selected = session.execute(statement, params).mappings().all()
        claims = [str(row["lineage_material_hash"] or "") for row in selected]
        rows = canonical_fact_storage_repository.hydrate_rows(session, [
            {key: value for key, value in row.items() if key != "lineage_material_hash"} for row in selected
        ])
        if cold is not None:
            existing = {row["id"] for row in rows}
            cold_claims = [
                (fact_id, claim) for fact_id, claim in cold.material_candidates(
                    session, series_ids=[series_id], material_hashes=material_hash_chunk,
                    evidence_key=evidence_key, include_canonical=evidence_key is None,
                    include_legacy=evidence_key is not None,
                ) if fact_id not in existing
            ]
            decoded = cold.read_by_ids(session, [fact_id for fact_id, _ in cold_claims])
            rows.extend(decoded[fact_id] for fact_id, _ in cold_claims)
            claims.extend(claim for _, claim in cold_claims)
        chunk_set = set(material_hash_chunk)
        for row, claim in zip(rows, claims, strict=True):
            row = dict(row)
            row["fact_version_id"] = row["id"]
            if evidence_key is None:
                actual_material_hash = str(row["material_hash"])
            else:
                evidence = row["provenance"].get(evidence_key)
                if not isinstance(evidence, Mapping):
                    raise RuntimeError(f"market_dataset_provenance_mismatch: missing evidence fact_version_id={row['id']}")
                row["evidence"] = dict(evidence)
                actual_material_hash = str(evidence.get("legacy_material_hash") or "")
            row["lineage_material_hash"] = actual_material_hash
            actual_series_id = int(row["series_id"])
            actual_fact_type = str(row["fact_type"])
            if (
                actual_series_id != int(series_id)
                or actual_fact_type != str(fact_type)
                or actual_material_hash not in chunk_set
                or actual_material_hash != claim
            ):
                raise RuntimeError(
                    "market_dataset_provenance_mismatch: canonical lineage row "
                    f"requested_series_id={int(series_id)} "
                    f"actual_series_id={actual_series_id} "
                    f"requested_fact_type={fact_type} "
                    f"actual_fact_type={actual_fact_type} "
                    f"material_hash={actual_material_hash}"
                )
            candidates_by_hash.setdefault(actual_material_hash, []).append(
                dict(row)
            )
    by_hash: dict[str, dict[str, Any]] = {}
    for material_hash, candidates in candidates_by_hash.items():
        observation_keys = {
            str(candidate["observation_key"]) for candidate in candidates
        }
        if len(observation_keys) != 1:
            observation_preview = sorted(observation_keys)[:3]
            raise RuntimeError(
                "market_dataset_provenance_ambiguous: canonical lineage "
                "material spans multiple observations "
                f"series_id={int(series_id)} "
                f"fact_type={fact_type} material_hash={material_hash} "
                f"observation_key_count={len(observation_keys)} "
                f"observation_keys={observation_preview}"
            )
        ordered = sorted(
            candidates,
            key=lambda candidate: (
                -int(candidate["market_commit_seq"]),
                -int(candidate["revision"]),
                str(candidate["fact_version_id"]),
            ),
        )
        selected = ordered[0]
        selected_rank = (
            int(selected["market_commit_seq"]),
            int(selected["revision"]),
        )
        equal_rank = [
            candidate
            for candidate in ordered
            if (
                int(candidate["market_commit_seq"]),
                int(candidate["revision"]),
            )
            == selected_rank
        ]
        if any(candidate != selected for candidate in equal_rank[1:]):
            raise RuntimeError(
                "market_dataset_provenance_ambiguous: canonical lineage "
                "material has conflicting latest revisions "
                f"series_id={int(series_id)} fact_type={fact_type} "
                f"material_hash={material_hash} "
                f"market_commit_seq={selected_rank[0]} "
                f"revision={selected_rank[1]}"
            )
        by_hash[material_hash] = selected
    missing = tuple(
        material_hash
        for material_hash in requested
        if material_hash not in by_hash
    )
    if missing:
        raise RuntimeError(
            "market_dataset_provenance_incomplete: canonical lineage material "
            f"is missing series_id={int(series_id)} fact_type={fact_type} "
            f"{_lineage_hashes_context(missing)}"
        )
    return {material_hash: by_hash[material_hash] for material_hash in requested}


def _collect_canonical_book_archive_refs(
    session,
    *,
    series_id: int,
    fact_type: str,
    start: datetime,
    end: datetime,
    as_of_commit_seq: int,
    expected_record_count: int,
    records: Sequence[CanonicalFactRecord],
) -> dict[str, dict[str, str]]:
    """Resolve already-selected hot/cold revisions without rereading payload SQL."""

    evidence_keys = {
        "market.bbo": "_qt_bbo_evidence",
        "market.depth_observation": "_qt_depth_evidence",
    }
    evidence_key = evidence_keys.get(str(fact_type))
    if evidence_key is None:
        raise RuntimeError(
            "market_dataset_archive_incomplete: unsupported canonical book "
            f"fact_type={fact_type}"
        )
    if len(records) != expected_record_count:
        raise RuntimeError(
            f"market_dataset_provenance_mismatch: expected={expected_record_count} actual={len(records)} series_id={series_id}"
        )
    references = {}
    # Bound each lineage query even when the frozen history spans many archive
    # pages. These are the exact revisions already decoded for the frozen hash.
    for offset in range(0, len(records), 10_000):
        batch = records[offset:offset + 10_000]
        positions = []
        for record in batch:
            if (record.series_id != series_id or record.fact.fact_type != fact_type
                    or not start <= record.fact.observation_time < end
                    or record.market_commit_seq > as_of_commit_seq):
                raise RuntimeError(f"market_dataset_provenance_mismatch: lineage revision outside frozen selection series_id={series_id}")
            evidence = record.fact.provenance.get(evidence_key)
            positions.append(evidence.get("source_position") if isinstance(evidence, Mapping) else None)
        found = _resolve_canonical_book_archive_positions(
            session, positions=positions, series_id=series_id, fact_type=fact_type,
            start=start, end=end, as_of_commit_seq=as_of_commit_seq,
        )
        for manifest_id, reference in found.items():
            if manifest_id in references and references[manifest_id] != reference:
                raise RuntimeError(f"market_dataset_archive_mismatch: manifest_id={manifest_id}")
            references[manifest_id] = reference
    return references


def _resolve_canonical_book_archive_positions(
    session, *, positions: Sequence[Mapping[str, Any] | None], series_id: int,
    fact_type: str, start: datetime, end: datetime, as_of_commit_seq: int,
) -> dict[str, dict[str, str]]:
    expected_record_count = len(positions)
    row = session.execute(
        text(
            """
            WITH raw_positions AS MATERIALIZED (
                SELECT value AS position FROM jsonb_array_elements(CAST(:source_positions AS jsonb))
            ),
            classified AS MATERIALIZED (
                SELECT position,
                       COALESCE(position ->> 'definition_id', '') AS definition_id,
                       COALESCE(position ->> 'session_id', '') AS session_id,
                       COALESCE(position ->> 'connection_epoch', '')
                           AS connection_epoch_text,
                       COALESCE(position ->> 'receive_ordinal', '') AS receive_ordinal_text,
                       COALESCE((
                           jsonb_typeof(position) = 'object'
                           AND COALESCE(position ->> 'definition_id', '') <> ''
                           AND COALESCE(position ->> 'session_id', '') <> ''
                           AND CASE
                               WHEN COALESCE(position ->> 'connection_epoch', '')
                                    ~ '^(0|[1-9][0-9]{0,18})$'
                               THEN (position ->> 'connection_epoch')::numeric
                                    <= 9223372036854775807
                               ELSE FALSE
                           END
                           AND CASE
                               WHEN COALESCE(position ->> 'receive_ordinal', '')
                                    ~ '^[1-9][0-9]{0,18}$'
                               THEN (position ->> 'receive_ordinal')::numeric
                                    <= 9223372036854775807
                               ELSE FALSE
                           END
                       ), FALSE) AS position_valid
                FROM raw_positions
            ),
            positions AS MATERIALIZED (
                SELECT DISTINCT definition_id, session_id,
                       connection_epoch_text::bigint AS connection_epoch,
                       receive_ordinal_text::bigint AS receive_ordinal
                FROM classified
                WHERE position_valid
            ),
            matched AS MATERIALIZED (
                SELECT positions.definition_id, positions.session_id,
                       positions.connection_epoch,
                       positions.receive_ordinal,
                       manifests.id AS manifest_id,
                       manifests.object_sha256,
                       manifests.content_fingerprint,
                       manifests.object_key,
                       manifests.object_uri
                FROM positions
                LEFT JOIN market.raw_archive_manifests AS manifests
                  ON manifests.definition_id = positions.definition_id
                 AND manifests.session_id = positions.session_id
                 AND manifests.connection_epoch = positions.connection_epoch
                 AND manifests.first_receive_ordinal <= positions.receive_ordinal
                 AND manifests.last_receive_ordinal >= positions.receive_ordinal
                 AND NOT EXISTS (
                     SELECT 1 FROM market.storage_lifecycle_events AS expired
                     WHERE expired.action='archive_expire' AND expired.event_type='completed'
                       AND expired.target_kind='raw_manifest' AND expired.target_id=manifests.id)
            )
            SELECT (SELECT count(*) FROM raw_positions) AS fact_count,
                   (SELECT count(*) FROM classified WHERE NOT position_valid)
                       AS malformed_count,
                   (SELECT count(*) FROM positions) AS position_count,
                   count(*) FILTER (WHERE manifest_id IS NULL) AS missing_count,
                   COALESCE(
                       jsonb_agg(
                           DISTINCT jsonb_build_object(
                               'manifest_id', manifest_id,
                               'object_sha256', object_sha256,
                               'content_fingerprint', content_fingerprint,
                               'object_key', object_key,
                               'object_uri', object_uri
                           )
                       ) FILTER (WHERE manifest_id IS NOT NULL),
                       '[]'::jsonb
                   ) AS archive_refs
            FROM matched
            """
        ),
        {
            "source_positions": json.dumps(positions, sort_keys=True, separators=(",", ":")),
        },
    ).mappings().one()
    fact_count = int(row["fact_count"] or 0)
    malformed_count = int(row["malformed_count"] or 0)
    position_count = int(row["position_count"] or 0)
    missing_count = int(row["missing_count"] or 0)
    context = (
        f"series_id={int(series_id)} fact_type={fact_type} "
        f"start={_iso(start)} end={_iso(end)} "
        f"as_of_commit_seq={int(as_of_commit_seq)}"
    )
    if fact_count != int(expected_record_count):
        raise RuntimeError(
            "market_dataset_provenance_mismatch: canonical book lineage count "
            f"expected={int(expected_record_count)} actual={fact_count} {context}"
        )
    if malformed_count:
        raise RuntimeError(
            "market_dataset_archive_incomplete: canonical book source position "
            f"is malformed count={malformed_count} {context}"
        )
    if position_count <= 0:
        raise RuntimeError(
            "market_dataset_archive_incomplete: canonical book lineage has no "
            f"source positions {context}"
        )
    if missing_count:
        raise RuntimeError(
            "market_dataset_archive_incomplete: canonical book source position "
            "has no acknowledged archive "
            f"count={missing_count} {context}"
        )
    references: dict[str, dict[str, str]] = {}
    for raw_reference in row["archive_refs"] or ():
        if not isinstance(raw_reference, Mapping):
            raise RuntimeError(
                "market_dataset_archive_mismatch: canonical book archive "
                f"reference is malformed {context}"
            )
        manifest_id = str(raw_reference.get("manifest_id") or "")
        reference = {
            "object_sha256": str(raw_reference.get("object_sha256") or ""),
            "content_fingerprint": str(
                raw_reference.get("content_fingerprint") or ""
            ),
            "object_key": str(raw_reference.get("object_key") or ""),
            "object_uri": str(raw_reference.get("object_uri") or ""),
        }
        if not manifest_id or any(not value for value in reference.values()):
            raise RuntimeError(
                "market_dataset_archive_mismatch: canonical book archive "
                f"reference is incomplete {context}"
            )
        existing = references.get(manifest_id)
        if existing is not None and existing != reference:
            raise RuntimeError(
                "market_dataset_archive_mismatch: canonical book manifest "
                f"evidence disagrees manifest_id={manifest_id} {context}"
            )
        references[manifest_id] = reference
    return references


def _collect_typed_archive_refs(
    session,
    *,
    records: Iterable[TypedFeatureRecord],
) -> dict[str, dict[str, str]]:
    """Resolve typed derived lineage back to acknowledged raw objects."""

    return _collect_material_archive_refs(
        session, roots=[(record.series_id, record.fact.material_hash) for record in records],
    )


def _collect_material_archive_refs(
    session, *, roots: Sequence[tuple[int, str]],
) -> dict[str, dict[str, str]]:
    """Shared immutable material-witness traversal for freeze and archival."""

    references: dict[str, dict[str, str]] = {}
    queue = list(roots)
    visited: set[tuple[int, str]] = set()
    fact_types_by_series: dict[int, str] = {}

    def add_manifest_rows(rows: Sequence[Mapping[str, Any]]) -> None:
        for row in rows:
            manifest_id = str(row["manifest_id"])
            reference = {
                "object_sha256": str(row["object_sha256"]),
                "content_fingerprint": str(row["content_fingerprint"]),
                "object_key": str(row["object_key"]),
                "object_uri": str(row["object_uri"]),
            }
            existing = references.get(manifest_id)
            if existing is not None and existing != reference:
                raise RuntimeError(
                    "market_dataset_archive_mismatch: manifest evidence "
                    f"disagrees manifest_id={manifest_id}"
                )
            references[manifest_id] = reference

    def add_book_position(position: Mapping[str, Any]) -> None:
        definition_id = str(position.get("definition_id") or "")
        session_id = str(position.get("session_id") or "")
        receive_ordinal = int(position.get("receive_ordinal") or 0)
        connection_epoch = position.get("connection_epoch")
        if (not definition_id or not session_id or receive_ordinal <= 0
                or type(connection_epoch) is not int or connection_epoch < 0):
            raise RuntimeError(
                "market_dataset_archive_incomplete: derived book position is malformed"
            )
        rows = session.execute(
            text(
                """
                SELECT id AS manifest_id, object_sha256,
                       content_fingerprint, object_key, object_uri
                FROM market.raw_archive_manifests
                WHERE definition_id = :definition_id
                  AND session_id = :session_id
                  AND connection_epoch = :connection_epoch
                  AND first_receive_ordinal <= :receive_ordinal
                  AND last_receive_ordinal >= :receive_ordinal
                ORDER BY first_receive_ordinal, id
                """
            ),
            {
                "definition_id": definition_id,
                "session_id": session_id,
                "receive_ordinal": receive_ordinal,
                "connection_epoch": connection_epoch,
            },
        ).mappings().all()
        if not rows:
            raise RuntimeError(
                "market_dataset_archive_incomplete: book source position has no acknowledged archive"
            )
        add_manifest_rows(rows)

    def add_trade_raw_records(raw_record_ids: Sequence[str]) -> None:
        requested = tuple(sorted({str(value) for value in raw_record_ids}))
        if not requested:
            return
        statement = text(
            """
            SELECT mappings.raw_record_id,
                   manifests.id AS manifest_id,
                   manifests.object_sha256,
                   manifests.content_fingerprint,
                   manifests.object_key, manifests.object_uri
            FROM market.raw_archive_record_mappings AS mappings
            JOIN market.raw_archive_manifests AS manifests
              ON manifests.id = mappings.manifest_id
            WHERE mappings.raw_record_id = ANY(:raw_record_ids)
            ORDER BY mappings.raw_record_id, manifests.id
            """
        )
        for raw_record_chunk in _lineage_query_chunks(requested):
            rows = session.execute(
                statement,
                {"raw_record_ids": list(raw_record_chunk)},
            ).mappings().all()
            mapped = {str(row["raw_record_id"]) for row in rows}
            unexpected = mapped - set(raw_record_chunk)
            if unexpected:
                raise RuntimeError(
                    "market_dataset_archive_mismatch: trade raw mapping returned "
                    "unrequested "
                    f"{_lineage_values_context(tuple(unexpected), field='raw_record_ids')}"
                )
            missing = tuple(
                value for value in raw_record_chunk if value not in mapped
            )
            if missing:
                raise RuntimeError(
                    "market_dataset_archive_incomplete: trade raw mapping is "
                    "missing "
                    f"{_lineage_values_context(missing, field='raw_record_ids')}"
                )
            add_manifest_rows(rows)

    def add_coverages(coverage_interval_ids: Sequence[str]) -> None:
        requested = tuple(
            sorted({str(value) for value in coverage_interval_ids})
        )
        if not requested:
            return
        statement = text(
            """
            SELECT DISTINCT coverage.interval_id AS coverage_interval_id,
                   manifests.id AS manifest_id,
                   manifests.object_sha256,
                   manifests.content_fingerprint,
                   manifests.object_key, manifests.object_uri
            FROM market.stream_coverage_interval_versions AS coverage
            JOIN market.raw_archive_manifests AS manifests
              ON manifests.definition_id = coverage.definition_id
             AND manifests.session_id = coverage.session_id
            WHERE coverage.interval_id = ANY(:coverage_interval_ids)
            ORDER BY coverage.interval_id, manifests.id
            """
        )
        for coverage_chunk in _lineage_query_chunks(requested):
            rows = session.execute(
                statement,
                {"coverage_interval_ids": list(coverage_chunk)},
            ).mappings().all()
            covered = {str(row["coverage_interval_id"]) for row in rows}
            unexpected = covered - set(coverage_chunk)
            if unexpected:
                raise RuntimeError(
                    "market_dataset_archive_mismatch: coverage lookup returned "
                    "unrequested "
                    f"{_lineage_values_context(tuple(unexpected), field='coverage_interval_ids')}"
                )
            missing = tuple(
                value for value in coverage_chunk if value not in covered
            )
            if missing:
                raise RuntimeError(
                    "market_dataset_archive_incomplete: coverage interval has no "
                    "acknowledged archive "
                    f"{_lineage_values_context(missing, field='coverage_interval_ids')}"
                )
            add_manifest_rows(rows)

    while queue:
        wave: list[tuple[int, str]] = []
        wave_seen: set[tuple[int, str]] = set()
        for series_id, material_hash in queue:
            key = (int(series_id), str(material_hash))
            if key in visited or key in wave_seen:
                continue
            wave_seen.add(key)
            wave.append(key)
        queue = []
        if not wave:
            continue
        missing_series_ids = sorted(
            {
                series_id
                for series_id, _material_hash in wave
                if series_id not in fact_types_by_series
            }
        )
        fact_types_by_series.update(
            _load_lineage_series_fact_types(
                session,
                series_ids=missing_series_ids,
            )
        )

        exact_groups: dict[tuple[int, str], list[str]] = {}
        evidence_groups: dict[tuple[int, str, str], list[str]] = {}
        evidence_keys = LEGACY_MATERIAL_EVIDENCE_KEYS
        trade_raw_record_ids: list[str] = []
        coverage_interval_ids: list[str] = []
        for series_id, material_hash in wave:
            fact_type = fact_types_by_series[series_id]
            if get_fact_contract(fact_type).uses_exact_numeric_storage:
                continue
            if fact_type in {
                CANDLE_FACT_TYPE,
                OPEN_INTEREST_FACT_TYPE,
                FUNDING_RATE_FACT_TYPE,
                "market.derivative_state",
            } or fact_type.startswith("market.normalized."):
                continue
            if fact_type in {MARKET_TRADE_FACT_TYPE, TRADE_FLOW_FACT_TYPE}:
                exact_groups.setdefault((series_id, fact_type), []).append(
                    material_hash
                )
                continue
            evidence_key = evidence_keys.get(fact_type)
            if evidence_key is None:
                raise RuntimeError(
                    "market_dataset_provenance_incomplete: unsupported lineage "
                    f"fact_type={fact_type}"
                )
            evidence_groups.setdefault(
                (series_id, fact_type, evidence_key), []
            ).append(material_hash)

        lineage_rows: dict[tuple[int, str], dict[str, Any]] = {}
        for (series_id, fact_type), material_hashes in sorted(
            exact_groups.items()
        ):
            rows_by_hash = _load_lineage_material_rows(
                session,
                series_id=series_id,
                fact_type=fact_type,
                material_hashes=material_hashes,
            )
            lineage_rows.update(
                ((series_id, material_hash), row)
                for material_hash, row in rows_by_hash.items()
            )
        for (series_id, fact_type, evidence_key), material_hashes in sorted(
            evidence_groups.items()
        ):
            rows_by_hash = _load_lineage_material_rows(
                session,
                series_id=series_id,
                fact_type=fact_type,
                material_hashes=material_hashes,
                evidence_key=evidence_key,
            )
            lineage_rows.update(
                ((series_id, material_hash), row)
                for material_hash, row in rows_by_hash.items()
            )

        for series_id, material_hash in wave:
            key = (series_id, material_hash)
            visited.add(key)
            fact_type = fact_types_by_series[series_id]
            if get_fact_contract(fact_type).uses_exact_numeric_storage:
                continue
            if fact_type in {
                CANDLE_FACT_TYPE,
                OPEN_INTEREST_FACT_TYPE,
                FUNDING_RATE_FACT_TYPE,
                "market.derivative_state",
            }:
                continue
            if fact_type == MARKET_TRADE_FACT_TYPE:
                row = lineage_rows[key]
                trade_evidence = dict(row["provenance"] or {}).get(
                    "_qt_trade_evidence"
                )
                if not isinstance(
                    trade_evidence, Mapping
                ) or not trade_evidence.get("raw_record_id"):
                    raise RuntimeError(
                        "market_dataset_provenance_incomplete: canonical "
                        "trade raw reference missing"
                    )
                trade_raw_record_ids.append(
                    str(trade_evidence["raw_record_id"])
                )
                continue
            if fact_type == TRADE_FLOW_FACT_TYPE:
                row = lineage_rows[key]
                flow_evidence = dict(row["provenance"] or {}).get(
                    "_qt_trade_flow_evidence"
                )
                flow_quality = dict(row["quality"] or {}).get(
                    "_qt_trade_flow_quality"
                )
                if (
                    not isinstance(flow_evidence, Mapping)
                    or not isinstance(flow_quality, Mapping)
                    or not bool(flow_quality.get("archive_complete"))
                    or not bool(flow_quality.get("canonicalization_complete"))
                    or not flow_evidence.get("coverage_interval_id")
                ):
                    raise RuntimeError(
                        "market_dataset_archive_incomplete: trade-flow source "
                        "is incomplete"
                    )
                coverage_interval_ids.append(
                    str(flow_evidence["coverage_interval_id"])
                )
                continue
            if fact_type.startswith("market.normalized."):
                # The required frozen source series owns transitive archive lineage;
                # normalized rows retain only bounded witness hashes.
                continue
            row = lineage_rows[key]
            evidence = dict(row.get("evidence") or {})
            payload = dict(row.get("payload") or {})
            if not evidence:
                raise RuntimeError(
                    "market_dataset_provenance_incomplete: canonical derived "
                    f"evidence is malformed series_id={series_id} "
                    f"material_hash={material_hash}"
                )
            if fact_type in {"market.bbo", "market.depth_observation"}:
                if not isinstance(evidence.get("source_position"), Mapping):
                    raise RuntimeError(
                        "market_dataset_provenance_incomplete: book position "
                        "missing"
                    )
                add_book_position(dict(evidence["source_position"]))
                continue
            if fact_type == "market.trade_flow_feature":
                queue.append(
                    (
                        int(evidence["source_trade_flow_series_id"]),
                        str(payload["aggregate_material_hash"]),
                    )
                )
                continue
            if fact_type == "market.futures_spot_relationship":
                queue.extend(
                    (
                        (
                            int(evidence["futures_series_id"]),
                            str(evidence["futures_bbo_material_hash"]),
                        ),
                        (
                            int(evidence["spot_series_id"]),
                            str(evidence["spot_bbo_material_hash"]),
                        ),
                    )
                )
                continue
            if fact_type == "market.market_response":
                queue.append(
                    (
                        int(evidence["source_flow_feature_series_id"]),
                        str(evidence["source_flow_material_hash"]),
                    )
                )
                for name in (
                    "pre_book_source_position",
                    "trough_book_source_position",
                    "post_book_source_position",
                ):
                    add_book_position(dict(evidence[name]))
                continue
            raise RuntimeError(
                "market_dataset_provenance_incomplete: unsupported lineage "
                f"fact_type={fact_type}"
            )
        add_trade_raw_records(trade_raw_record_ids)
        add_coverages(coverage_interval_ids)
    return {
        manifest_id: references[manifest_id]
        for manifest_id in sorted(references)
    }


def _verify_local_archive_objects(references: Mapping[str, Mapping[str, str]]) -> None:
    """Require physical bytes and checksums for the local object-store adapter."""

    if not references:
        return
    from core.storage_mounts import require_configured_archive_mount

    storage_root = Path(
        os.environ.get("MARKET_STRUCTURE_STORAGE_ROOT", "logs/market-structure")
    ).resolve()
    require_configured_archive_mount(storage_root, require_writable=False)
    object_root = (storage_root / "objects").resolve()
    for manifest_id, reference in sorted(references.items()):
        uri = str(reference.get("object_uri") or "")
        if not uri.startswith("market-archive://"):
            raise RuntimeError(
                "market_dataset_archive_verification_unsupported: object adapter cannot be verified"
            )
        object_path = (object_root / str(reference["object_key"])).resolve()
        if object_root not in object_path.parents or not object_path.is_file():
            raise RuntimeError(
                f"market_dataset_archive_object_missing: manifest_id={manifest_id}"
            )
        digest = hashlib.sha256()
        with object_path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != str(reference["object_sha256"]):
            raise RuntimeError(
                f"market_dataset_archive_object_corrupt: manifest_id={manifest_id}"
            )
class PostgresMarketDataRepository:
    """Single PostgreSQL owner for accepted candle facts and frozen datasets."""

    def current_commit_seq(self) -> int:
        """Return the latest accepted market-fact commit sequence."""

        with db.session() as session:
            return self._current_commit_seq_with_session(session)

    @staticmethod
    def _current_commit_seq_with_session(session) -> int:
        hot = int(
            session.execute(
                text(
                    # The existing (series_id, market_commit_seq) index can find
                    # one visible maximum per registered series. A global MAX
                    # otherwise scans the entire historical composite index.
                    # This remains one MVCC statement, never the sequence's
                    # nontransactional last_value or a separately cached clock.
                    "SELECT COALESCE(MAX(latest.market_commit_seq), 0) "
                    "FROM market.series s CROSS JOIN LATERAL ("
                    "SELECT f.market_commit_seq FROM market.fact_versions f "
                    "WHERE f.series_id=s.id ORDER BY f.market_commit_seq DESC LIMIT 1"
                    ") latest"
                )
            ).scalar_one()
        )
        from .book_segments import installed
        if installed(session):
            hot = max(hot, session.scalar(text("""
                SELECT COALESCE(max(latest.seq),0) FROM market.series ser CROSS JOIN LATERAL (
                    SELECT max_commit_seq AS seq FROM market.book_segments
                    WHERE series_id=ser.id ORDER BY max_commit_seq DESC LIMIT 1
                ) latest
            """)))
        if not cold_layout_active(session):
            return hot
        cold = session.execute(text(f"""
            SELECT COALESCE(MAX(last_commit_seq), 0) FROM market.cold_fact_pages AS page
            WHERE {cold_page_is_visible("page")}
        """)).scalar_one()
        return max(hot, int(cold))

    @staticmethod
    def _series_commit_seq_with_session(session, series_id):
        hot = session.execute(text(
            "SELECT COALESCE(MAX(market_commit_seq), 0) "
            "FROM market.fact_versions WHERE series_id=:series_id"
        ), {"series_id": series_id}).scalar_one()
        from .book_segments import installed
        if installed(session):
            hot = max(hot, session.scalar(text("""
                SELECT COALESCE(max(max_commit_seq),0) FROM market.book_segments WHERE series_id=:id
            """), {"id": series_id}))
        if not cold_layout_active(session):
            return int(hot)
        cold = session.execute(text(f"""
            SELECT COALESCE(MAX(bounds.last_commit_seq), 0)
            FROM market.cold_fact_page_series AS bounds
            JOIN market.cold_fact_pages AS page ON page.id=bounds.page_id
            WHERE bounds.series_id=:series_id AND {cold_page_is_visible("page")}
        """), {"series_id": series_id}).scalar_one()
        return max(int(hot), int(cold))

    def list_series_metadata(self, *, instrument_id: Optional[str] = None) -> list[dict[str, Any]]:
        """Discover registered identities without scanning accepted facts.

        Registration is not coverage evidence. Counts, bounds and availability
        are deliberately absent; consumers must preflight their exact window.
        """
        params: dict[str, Any] = {}
        predicate = ""
        if instrument_id is not None:
            normalized = str(instrument_id or "").strip()
            if not normalized:
                raise ValueError("market_data_series_invalid: instrument_id is empty")
            params["instrument_id"] = normalized
            predicate = "WHERE instrument_id=:instrument_id"
        with db.session() as session:
            rows = session.execute(text(f"""
                SELECT id, identity_key, instrument_id, fact_type,
                       timeframe_seconds, contract_version, dimensions
                FROM market.series {predicate}
                ORDER BY instrument_id, fact_type, timeframe_seconds NULLS FIRST, id
            """), params).mappings().all()
        return [dict(row) for row in rows]

    def list_series(self, *, instrument_id: Optional[str] = None) -> list[dict[str, Any]]:
        """Return canonical logical series and accepted-version counts."""

        predicates: list[str] = []
        params: dict[str, Any] = {}
        if instrument_id is not None:
            normalized = str(instrument_id or "").strip()
            if not normalized:
                raise ValueError("market_data_series_invalid: instrument_id is empty")
            predicates.append("series.instrument_id = :instrument_id")
            params["instrument_id"] = normalized
        where_sql = "WHERE " + " AND ".join(predicates) if predicates else ""
        feature_types = (
            "market.bbo",
            "market.depth_observation",
            "market.trade_flow_feature",
            "market.futures_spot_relationship",
            "market.derivative_state",
            "market.market_response",
        )
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            canonical_rows = """
                SELECT versions.observation_key AS observation_identity
                FROM market.fact_versions AS versions WHERE versions.series_id=series.id
            """
            cold_bounds = ""
            bounds_columns = "bounds.first_fact_time, bounds.last_fact_time, COALESCE(bounds.max_commit_seq, 0) AS max_commit_seq"
            if cold_layout_active(session):
                # Use the existing HDD key index. Count revisions from both
                # owners, grouping the same observation across corrections.
                canonical_rows = f"""
                    SELECT sha256(convert_to(versions.observation_key,'UTF8')) AS observation_identity
                    FROM market.fact_versions AS versions WHERE versions.series_id=series.id
                    UNION ALL
                    SELECT loc.key_digest AS observation_identity
                    FROM market.cold_fact_locators AS loc
                    JOIN market.cold_fact_pages AS page ON page.id=loc.page_id
                    WHERE loc.series_id=series.id AND {cold_page_is_visible("page")}
                """
                cold_bounds = f"""
                    LEFT JOIN LATERAL (
                        SELECT min(scope.first_observation_at) AS first_fact_time,
                               max(scope.last_observation_at) AS last_fact_time,
                               max(scope.last_commit_seq) AS max_commit_seq
                        FROM market.cold_fact_page_series AS scope
                        JOIN market.cold_fact_pages AS page ON page.id=scope.page_id
                        WHERE scope.series_id=series.id AND {cold_page_is_visible("page")}
                    ) AS history ON TRUE
                """
                bounds_columns = """
                    LEAST(bounds.first_fact_time, history.first_fact_time) AS first_fact_time,
                    GREATEST(bounds.last_fact_time, history.last_fact_time) AS last_fact_time,
                    COALESCE(GREATEST(bounds.max_commit_seq, history.max_commit_seq),0) AS max_commit_seq
                """
            rows = session.execute(
                text(
                    f"""
                    SELECT series.id, series.identity_key, series.instrument_id,
                           series.fact_type, series.timeframe_seconds,
                           series.contract_version, series.dimensions,
                           COALESCE(canonical.version_count, 0) AS version_count,
                           COALESCE(canonical.fact_count, 0) AS fact_count,
                           CASE WHEN series.fact_type = 'candle.ohlcv'
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS candle_count,
                           CASE WHEN series.fact_type IN (
                                      'derivatives.open_interest',
                                      'derivatives.funding_rate'
                                  )
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS observation_count,
                           CASE WHEN series.fact_type = 'derivatives.funding_rate'
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS funding_rate_count,
                           CASE WHEN series.fact_type = ANY(:numeric_types)
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS numeric_fact_count,
                           CASE WHEN series.fact_type = 'market.trade'
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS trade_count,
                           CASE WHEN series.fact_type = 'market.trade_flow'
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS trade_flow_count,
                           CASE WHEN (
                                      series.fact_type = ANY(:feature_types)
                                      OR series.fact_type LIKE 'market.normalized.%'
                                  )
                             THEN COALESCE(canonical.fact_count, 0) ELSE 0
                           END AS feature_count,
                           {bounds_columns}
                    FROM market.series AS series
                    LEFT JOIN LATERAL (
                        -- Count through the narrow observation/revision key so
                        -- catalog reads do not hydrate every wide Fact row.
                        SELECT COALESCE(
                                   sum(observation_versions.version_count), 0
                               )::bigint AS version_count,
                               count(*) AS fact_count
                        FROM (
                            SELECT count(*) AS version_count
                            FROM ({canonical_rows}) AS accepted_versions
                            GROUP BY observation_identity
                        ) AS observation_versions
                    ) AS canonical ON TRUE
                    LEFT JOIN LATERAL (
                        -- Resolve bounds with the existing series/time and
                        -- series/commit indexes instead of full-row aggregates.
                        SELECT (
                                   SELECT versions.observation_time
                                   FROM market.fact_versions AS versions
                                   WHERE versions.series_id = series.id
                                   ORDER BY versions.observation_time ASC
                                   LIMIT 1
                               ) AS first_fact_time,
                               (
                                   SELECT versions.observation_time
                                   FROM market.fact_versions AS versions
                                   WHERE versions.series_id = series.id
                                   ORDER BY versions.observation_time DESC
                                   LIMIT 1
                               ) AS last_fact_time,
                               (
                                   SELECT versions.market_commit_seq
                                   FROM market.fact_versions AS versions
                                   WHERE versions.series_id = series.id
                                   ORDER BY versions.market_commit_seq DESC
                                   LIMIT 1
                               ) AS max_commit_seq
                    ) AS bounds ON TRUE
                    {cold_bounds}
                    {where_sql}
                    ORDER BY series.instrument_id, series.fact_type,
                             series.timeframe_seconds NULLS FIRST, series.id
                    """
                ),
                {**params, "feature_types": list(feature_types),
                 "numeric_types": [contract.fact_type for contract in supported_fact_contracts()
                                   if contract.uses_exact_numeric_storage]},
            ).mappings().all()
        return [dict(row) for row in rows]

    def get_dataset(self, dataset_id: str) -> FrozenDataset:
        """Load an immutable dataset manifest by exact ID."""

        normalized = str(dataset_id or "").strip()
        if not normalized:
            raise ValueError("market_dataset_invalid: dataset_id is required")
        with db.session() as session:
            dataset = session.execute(
                text(
                    """
                    SELECT id, dataset_hash, max_commit_seq, name, purpose, metadata,
                           created_at
                    FROM market.datasets
                    WHERE id = :dataset_id
                    """
                ),
                {"dataset_id": normalized},
            ).mappings().first()
            if dataset is None:
                raise ValueError(f"market_dataset_unknown: dataset_id={normalized}")
            rows = session.execute(
                text(
                    """
                    SELECT dataset_series.series_id, dataset_series.range_start,
                           dataset_series.range_end, dataset_series.max_commit_seq,
                           dataset_series.row_count, dataset_series.material_hash,
                           dataset_series.provenance_hash, dataset_series.source_summary,
                           dataset_series.quality_hash, dataset_series.quality_summary,
                           dataset_series.quality_evidence,
                           dataset_series.payload_schemas,
                           series.identity_key, series.instrument_id, series.fact_type,
                           series.timeframe_seconds, series.contract_version,
                           series.dimensions
                    FROM market.dataset_series AS dataset_series
                    JOIN market.series AS series ON series.id = dataset_series.series_id
                    WHERE dataset_id = :dataset_id
                    ORDER BY series_id, range_start, range_end
                    """
                ),
                {"dataset_id": normalized},
            ).mappings().all()
            archive_rows = session.execute(
                text(
                    """
                    SELECT refs.raw_archive_manifest_id, refs.inclusion_role,
                           refs.object_sha256, refs.content_fingerprint,
                           manifests.object_key, manifests.object_uri
                    FROM market.dataset_archive_refs AS refs
                    JOIN market.raw_archive_manifests AS manifests
                      ON manifests.id = refs.raw_archive_manifest_id
                    WHERE refs.dataset_id = :dataset_id
                    ORDER BY raw_archive_manifest_id
                    """
                ),
                {"dataset_id": normalized},
            ).mappings().all()
            normalization_rows = session.execute(
                text(
                    """
                    SELECT spec_id, output_series_id, range_start, range_end,
                           input_range_start, input_range_end, input_count,
                           input_watermark, source_series_ids, input_fingerprint,
                           source_dataset_fingerprints, material_hash,
                           provenance_hash, quality_hash, storage_kind,
                           frozen_object_uri, frozen_object_sha256, row_count
                    FROM market.dataset_normalization_refs
                    WHERE dataset_id = :dataset_id
                    ORDER BY output_series_id, spec_id
                    """
                ),
                {"dataset_id": normalized},
            ).mappings().all()
        _verify_local_archive_objects(
            {
                str(row["raw_archive_manifest_id"]): dict(row)
                for row in archive_rows
            }
        )
        return FrozenDataset(
            dataset_id=str(dataset["id"]),
            dataset_hash=str(dataset["dataset_hash"]),
            max_commit_seq=int(dataset["max_commit_seq"]),
            series=tuple(dict(row) for row in rows),
            contract_version="market_dataset.v1",
            name=str(dataset["name"]) if dataset.get("name") else None,
            purpose=str(dataset["purpose"]),
            metadata={
                **dict(dataset.get("metadata") or {}),
                "archive_refs": [dict(row) for row in archive_rows],
                "normalization_refs": [dict(row) for row in normalization_rows],
            },
            created_at=dataset.get("created_at"),
        )

    def register_source(
        self,
        identity: SourceIdentity,
        *,
        lineage: Optional[Mapping[str, Any]] = None,
        _session=None,
    ) -> int:
        with (db.session() if _session is None else nullcontext(_session)) as session:
            session.execute(
                text(
                    """
                    INSERT INTO market.sources (
                        identity_key, provider, venue, source_kind, adapter_version, lineage
                    ) VALUES (
                        :identity_key, :provider, :venue, :source_kind, :adapter_version,
                        CAST(:lineage AS jsonb)
                    )
                    ON CONFLICT (identity_key) DO NOTHING
                    """
                ),
                {
                    "identity_key": identity.identity_key,
                    "provider": identity.provider,
                    "venue": identity.venue,
                    "source_kind": identity.source_kind,
                    "adapter_version": identity.adapter_version,
                    "lineage": _json_text(lineage),
                },
            )
            row = session.execute(
                text(
                    """
                    SELECT id, provider, venue, source_kind, adapter_version
                    FROM market.sources
                    WHERE identity_key = :identity_key
                    """
                ),
                {"identity_key": identity.identity_key},
            ).mappings().one()
        actual = (
            str(row["provider"]),
            str(row["venue"]),
            str(row["source_kind"]),
            str(row["adapter_version"]),
        )
        expected = (
            identity.provider,
            identity.venue,
            identity.source_kind,
            identity.adapter_version,
        )
        if actual != expected:
            raise RuntimeError(
                "market_data_source_conflict: identity hash resolved to different source"
            )
        return int(row["id"])

    def register_series(
        self,
        *,
        instrument_id: str,
        fact_type: str,
        timeframe_seconds: Optional[int],
        contract_version: str,
        dimensions: Optional[Mapping[str, Any]] = None,
    ) -> int:
        instrument_id = str(instrument_id or "").strip()
        fact_type = str(fact_type or "").strip().lower()
        contract_version = str(contract_version or "").strip()
        timeframe = int(timeframe_seconds) if timeframe_seconds is not None else None
        if not instrument_id or not fact_type or not contract_version:
            raise ValueError("market_data_series_invalid: complete series identity is required")
        contract = get_fact_contract(fact_type)
        contract.validate(contract_version=contract_version, timeframe_seconds=timeframe)
        normalized_dimensions = contract.normalize_dimensions(dimensions)

        identity_payload: dict[str, Any] = {
            "schema_version": _SERIES_IDENTITY_VERSION,
            "instrument_id": instrument_id,
            "fact_type": fact_type,
            "timeframe_seconds": timeframe,
            "contract_version": contract_version,
        }
        if normalized_dimensions:
            identity_payload["schema_version"] = _DIMENSIONAL_SERIES_IDENTITY_VERSION
            identity_payload["dimensions"] = normalized_dimensions
        identity_key = _stable_hash(identity_payload)
        with db.session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO market.series (
                        identity_key, instrument_id, fact_type,
                        timeframe_seconds, contract_version, dimensions
                    ) VALUES (
                        :identity_key, :instrument_id, :fact_type,
                        :timeframe_seconds, :contract_version,
                        CAST(:dimensions AS jsonb)
                    )
                    ON CONFLICT (identity_key) DO NOTHING
                    """
                ),
                {
                    "identity_key": identity_key,
                    "instrument_id": instrument_id,
                    "fact_type": fact_type,
                    "timeframe_seconds": timeframe,
                    "contract_version": contract_version,
                    "dimensions": _json_text(normalized_dimensions),
                },
            )
            row = session.execute(
                text(
                    """
                    SELECT id, instrument_id, fact_type,
                           timeframe_seconds, contract_version, dimensions
                    FROM market.series
                    WHERE identity_key = :identity_key
                    """
                ),
                {"identity_key": identity_key},
            ).mappings().one()
            actual = (
                str(row["instrument_id"]),
                str(row["fact_type"]),
                row.get("timeframe_seconds"),
                str(row["contract_version"]),
                dict(row.get("dimensions") or {}),
            )
            expected = (
                instrument_id,
                fact_type,
                timeframe,
                contract_version,
                normalized_dimensions,
            )
            if actual != expected:
                raise RuntimeError(
                    "market_data_series_conflict: identity hash resolved to "
                    "different series"
                )
            series_id = int(row["id"])
            if contract_version == _MANAGED_L2_BOOK_CONTRACT_VERSION:
                session.execute(
                    text(
                        """
                        INSERT INTO market.book_operational_rollups (
                            series_id, snapshot_count, batch_count,
                            mutation_count, checkpoint_count,
                            fact_high_water_commit_seq, updated_at
                        ) VALUES (
                            :series_id, 0, 0, 0, 0, 0, now()
                        )
                        ON CONFLICT (series_id) DO NOTHING
                        """
                    ),
                    {"series_id": series_id},
                )
        return series_id

    def resolve_series_id(
        self,
        *,
        instrument_id: str,
        fact_type: str,
        timeframe_seconds: Optional[int],
        contract_version: str,
        dimensions: Optional[Mapping[str, Any]] = None,
    ) -> int:
        """Resolve one canonical logical series or fail without provider fallback."""

        fact_type = str(fact_type or "").strip().lower()
        contract_version = str(contract_version or "").strip()
        timeframe = int(timeframe_seconds) if timeframe_seconds is not None else None
        contract = get_fact_contract(fact_type)
        contract.validate(
            contract_version=contract_version,
            timeframe_seconds=timeframe,
        )
        normalized_dimensions = contract.normalize_dimensions(dimensions)
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT id
                    FROM market.series
                    WHERE instrument_id = :instrument_id
                      AND fact_type = :fact_type
                      AND timeframe_seconds IS NOT DISTINCT FROM :timeframe_seconds
                      AND contract_version = :contract_version
                      AND dimensions = CAST(:dimensions AS jsonb)
                    ORDER BY id
                    """
                ),
                {
                    "instrument_id": str(instrument_id or "").strip(),
                    "fact_type": fact_type,
                    "timeframe_seconds": timeframe,
                    "contract_version": contract_version,
                    "dimensions": _json_text(normalized_dimensions),
                },
            ).scalars().all()
        if not rows:
            raise ValueError(
                "market_data_series_missing: explicit ingestion is required before read"
            )
        if len(rows) != 1:
            raise RuntimeError(
                "market_data_series_ambiguous: canonical series uniqueness is violated"
            )
        return int(rows[0])

    def ingest_facts(
        self,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[CanonicalFact],
        request: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
        collection_fence: Optional[Mapping[str, Any]] = None,
        require_same_source: bool = False,
    ) -> IngestionOutcome:
        """Persist schema-registered canonical Facts through the one writer."""

        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(
            list(facts),
            key=lambda item: (item.observation_time, item.observation_key),
        )
        if series_id <= 0 or source_id <= 0:
            raise ValueError(
                "market_data_ingest_invalid: series_id and source_id must be positive"
            )
        if not rows:
            raise ValueError(
                "market_data_ingest_invalid: at least one canonical Fact is required"
            )
        observation_keys = [fact.observation_key for fact in rows]
        if len(observation_keys) != len(set(observation_keys)):
            raise ValueError(
                "market_data_ingest_invalid: duplicate canonical observation_key"
            )
        series = self._get_series(series_id)
        if str(series["contract_version"]) == _MANAGED_L2_BOOK_CONTRACT_VERSION:
            raise ValueError(
                "market_data_ingest_invalid: market.l2_book.v1 is owned by the "
                f"fenced market-structure book writer series_id={series_id}"
            )
        source = self._get_source_identity(source_id)
        for fact in rows:
            if (
                fact.fact_type != str(series["fact_type"])
                or fact.payload_schema_id != str(series["contract_version"])
                or fact.source.identity_key != source.identity_key
            ):
                raise ValueError(
                    "market_data_ingest_invalid: canonical Fact disagrees with "
                    f"series/source series_id={series_id} "
                    f"observation_key={fact.observation_key}"
                )
        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")
        self._start_ingestion_run(
            run_id=run_id,
            source_id=source_id,
            request=request,
            source_revision=source_revision,
            requested_start=rows[0].observation_time,
            requested_end=rows[-1].observation_time,
            requested_count=len(rows),
        )
        try:
            return self._ingest_canonical_rows(
                run_id=run_id,
                series_id=series_id,
                rows=rows,
                allow_corrections=bool(allow_corrections),
                collection_fence=collection_fence,
                require_same_source=require_same_source,
            )
        except Exception as exc:
            self._fail_ingestion_run(run_id, exc)
            raise

    def ingest_facts_in_session(
        self,
        session,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[CanonicalFact],
        request: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
        collection_fence: Optional[Mapping[str, Any]] = None,
        _resolved_ids: list[str] | None = None,
    ) -> IngestionOutcome:
        """Persist non-book canonical Facts inside an existing transaction.

        A receipt owner may collect the exact versions in canonical write
        order, including no-ops. These IDs are provisional until commit.
        """

        return self._ingest_facts_in_session(
            session,
            series_id=series_id,
            source_id=source_id,
            facts=facts,
            request=request,
            source_revision=source_revision,
            ingestion_run_id=ingestion_run_id,
            allow_corrections=allow_corrections,
            collection_fence=collection_fence,
            require_l2_book=False,
            _resolved_ids=_resolved_ids,
        )

    def ingest_l2_book_facts_in_session(
        self,
        session,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[CanonicalFact],
        request: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = False,
        collection_fence: Optional[Mapping[str, Any]] = None,
    ) -> IngestionOutcome:
        """Persist managed book Facts inside the owning fenced transaction."""

        if allow_corrections:
            raise ValueError(
                "market_data_ingest_invalid: managed L2 book Facts forbid corrections"
            )
        if (
            not isinstance(collection_fence, Mapping)
            or str(collection_fence.get("fence_kind") or "") != "stream"
        ):
            raise ValueError(
                "market_data_ingest_invalid: managed L2 book Facts require an "
                "explicit stream collection fence"
            )

        return self._ingest_facts_in_session(
            session,
            series_id=series_id,
            source_id=source_id,
            facts=facts,
            request=request,
            source_revision=source_revision,
            ingestion_run_id=ingestion_run_id,
            allow_corrections=False,
            collection_fence=collection_fence,
            require_l2_book=True,
        )

    def _ingest_facts_in_session(
        self,
        session,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[CanonicalFact],
        request: Optional[Mapping[str, Any]],
        source_revision: Optional[str],
        ingestion_run_id: Optional[str],
        allow_corrections: bool,
        collection_fence: Optional[Mapping[str, Any]],
        require_l2_book: bool,
        _resolved_ids: list[str] | None = None,
    ) -> IngestionOutcome:
        """Persist canonical Facts through an explicitly selected writer lane."""

        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(
            list(facts),
            key=lambda item: (item.observation_time, item.observation_key),
        )
        if series_id <= 0 or source_id <= 0:
            raise ValueError(
                "market_data_ingest_invalid: series_id and source_id must be positive"
            )
        if not rows:
            raise ValueError(
                "market_data_ingest_invalid: at least one canonical Fact is required"
            )
        observation_keys = [fact.observation_key for fact in rows]
        if len(observation_keys) != len(set(observation_keys)):
            raise ValueError(
                "market_data_ingest_invalid: duplicate canonical observation_key"
            )
        series = session.execute(
            text(
                """
                SELECT id, identity_key, instrument_id, fact_type,
                       timeframe_seconds, contract_version, dimensions
                FROM market.series
                WHERE id = :series_id
                """
            ),
            {"series_id": series_id},
        ).mappings().first()
        if series is None:
            raise ValueError(f"market_data_series_unknown: series_id={series_id}")
        is_l2_book = (
            str(series["contract_version"])
            == _MANAGED_L2_BOOK_CONTRACT_VERSION
        )
        if is_l2_book and not require_l2_book:
            raise ValueError(
                "market_data_ingest_invalid: market.l2_book.v1 is owned by the "
                f"fenced market-structure book writer series_id={series_id}"
            )
        if require_l2_book and not is_l2_book:
            raise ValueError(
                "market_data_ingest_invalid: canonical Fact series is assigned "
                f"to the generic writer series_id={series_id}"
            )
        source_row = session.execute(
            text(
                """
                SELECT id AS source_id,
                       identity_key AS source_identity_key,
                       provider AS source_provider,
                       venue AS source_venue,
                       source_kind,
                       adapter_version AS source_adapter_version
                FROM market.sources
                WHERE id = :source_id
                """
            ),
            {"source_id": source_id},
        ).mappings().first()
        if source_row is None:
            raise ValueError(f"market_data_source_unknown: source_id={source_id}")
        source = _canonical_source(source_row)
        for fact in rows:
            if (
                fact.fact_type != str(series["fact_type"])
                or fact.payload_schema_id != str(series["contract_version"])
                or fact.source.identity_key != source.identity_key
            ):
                raise ValueError(
                    "market_data_ingest_invalid: canonical Fact disagrees with "
                    f"series/source series_id={series_id} "
                    f"observation_key={fact.observation_key}"
                )
        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")
        session.execute(
            text(
                """
                INSERT INTO market.ingestion_runs (
                    id, source_id, status, request, source_revision,
                    requested_start, requested_end, requested_count
                ) VALUES (
                    :id, :source_id, 'running', CAST(:request AS jsonb),
                    :source_revision, :requested_start, :requested_end,
                    :requested_count
                )
                """
            ),
            {
                "id": run_id,
                "source_id": source_id,
                "request": _json_text(request),
                "source_revision": (
                    str(source_revision).strip() if source_revision else None
                ),
                "requested_start": rows[0].observation_time,
                "requested_end": rows[-1].observation_time,
                "requested_count": len(rows),
            },
        )
        return self._ingest_canonical_rows_with_session(
            session,
            run_id=run_id,
            series_id=series_id,
            rows=rows,
            allow_corrections=bool(allow_corrections),
            collection_fence=collection_fence,
            _resolved_ids=_resolved_ids,
        )

    def ingest_candles(
        self,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[CandleFact],
        request: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
        fill_missing_only: bool = False,
    ) -> IngestionOutcome:
        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(list(facts), key=lambda item: item.open_time)
        if series_id <= 0:
            raise ValueError("market_data_ingest_invalid: series_id must be positive")
        if source_id <= 0:
            raise ValueError("market_data_ingest_invalid: source_id must be positive")
        if not rows:
            raise ValueError("market_data_ingest_invalid: at least one candle is required")
        if type(fill_missing_only) is not bool or (fill_missing_only and any(
            fact.known_at != fact.accepted_at or fact.known_at_method != "platform_acceptance"
            for fact in rows
        )):
            raise ValueError("market_data_ingest_invalid: gap-only candles require platform acceptance")
        duplicate_times = [
            current.open_time
            for previous, current in zip(rows, rows[1:])
            if previous.open_time == current.open_time
        ]
        if duplicate_times:
            raise ValueError(
                "market_data_ingest_invalid: duplicate candle open_time "
                f"{_iso(duplicate_times[0])}"
            )

        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")
        series = self._get_series(series_id)
        if str(series["fact_type"]) != CANDLE_FACT_TYPE:
            raise ValueError(
                f"market_data_ingest_invalid: series_id={series_id} is not a candle series"
            )
        timeframe_seconds = int(series["timeframe_seconds"])
        for fact in rows:
            duration = int((fact.close_time - fact.open_time).total_seconds())
            if duration != timeframe_seconds:
                raise ValueError(
                    "market_data_ingest_invalid: candle duration does not match series "
                    f"open_time={_iso(fact.open_time)} expected_seconds={timeframe_seconds} "
                    f"actual_seconds={duration}"
                )

        self._start_ingestion_run(
            run_id=run_id,
            source_id=source_id,
            request=request,
            source_revision=source_revision,
            requested_start=rows[0].open_time,
            requested_end=rows[-1].close_time,
            requested_count=len(rows),
        )
        try:
            source = self._get_source_identity(source_id)
            outcome = self._ingest_canonical_rows(
                run_id=run_id,
                series_id=series_id,
                rows=[
                    _candle_to_canonical(fact, source=source, provenance={})
                    for fact in rows
                ],
                allow_corrections=bool(allow_corrections),
                fill_missing_only=fill_missing_only,
            )
        except Exception as exc:
            self._fail_ingestion_run(run_id, exc)
            raise
        return outcome

    def ingest_open_interest(
        self,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[OpenInterestFact],
        request: Optional[Mapping[str, Any]] = None,
        provenance: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
        collection_fence: Optional[Mapping[str, Any]] = None,
    ) -> IngestionOutcome:
        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(list(facts), key=lambda item: item.sample_time)
        if series_id <= 0 or source_id <= 0:
            raise ValueError(
                "market_data_ingest_invalid: series_id and source_id must be positive"
            )
        if not rows:
            raise ValueError(
                "market_data_ingest_invalid: at least one open-interest fact is required"
            )
        duplicate_times = [
            current.sample_time
            for previous, current in zip(rows, rows[1:])
            if previous.sample_time == current.sample_time
        ]
        if duplicate_times:
            raise ValueError(
                "market_data_ingest_invalid: duplicate open-interest sample_time "
                f"{_iso(duplicate_times[0])}"
            )
        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")
        series = self._get_series(series_id)
        if (
            str(series["fact_type"]) != OPEN_INTEREST_FACT_TYPE
            or str(series["contract_version"]) != OPEN_INTEREST_FACT_VERSION
            or series.get("timeframe_seconds") is not None
        ):
            raise ValueError(
                f"market_data_ingest_invalid: series_id={series_id} is not an open-interest v1 series"
            )
        self._start_ingestion_run(
            run_id=run_id,
            source_id=source_id,
            request=request,
            source_revision=source_revision,
            requested_start=rows[0].sample_time,
            requested_end=rows[-1].sample_time,
            requested_count=len(rows),
        )
        try:
            source = self._get_source_identity(source_id)
            return self._ingest_canonical_rows(
                run_id=run_id,
                series_id=series_id,
                rows=[
                    _open_interest_to_canonical(
                        fact,
                        source=source,
                        provenance=dict(provenance or {}),
                    )
                    for fact in rows
                ],
                allow_corrections=bool(allow_corrections),
                collection_fence=collection_fence,
            )
        except Exception as exc:
            self._fail_ingestion_run(run_id, exc)
            raise

    def ingest_funding_rates(
        self,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[FundingRateFact],
        request: Optional[Mapping[str, Any]] = None,
        provenance: Optional[Mapping[str, Any]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
        collection_fence: Optional[Mapping[str, Any]] = None,
    ) -> IngestionOutcome:
        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(list(facts), key=lambda item: item.sample_time)
        if series_id <= 0 or source_id <= 0:
            raise ValueError(
                "market_data_ingest_invalid: series_id and source_id must be positive"
            )
        if not rows:
            raise ValueError(
                "market_data_ingest_invalid: at least one funding-rate fact is required"
            )
        duplicate_times = [
            current.sample_time
            for previous, current in zip(rows, rows[1:])
            if previous.sample_time == current.sample_time
        ]
        if duplicate_times:
            raise ValueError(
                "market_data_ingest_invalid: duplicate funding-rate sample_time "
                f"{_iso(duplicate_times[0])}"
            )
        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")
        series = self._get_series(series_id)
        if (
            str(series["fact_type"]) != FUNDING_RATE_FACT_TYPE
            or str(series["contract_version"]) != FUNDING_RATE_FACT_VERSION
            or series.get("timeframe_seconds") is not None
        ):
            raise ValueError(
                f"market_data_ingest_invalid: series_id={series_id} is not a funding-rate v1 series"
            )
        self._start_ingestion_run(
            run_id=run_id,
            source_id=source_id,
            request=request,
            source_revision=source_revision,
            requested_start=rows[0].sample_time,
            requested_end=rows[-1].sample_time,
            requested_count=len(rows),
        )
        try:
            source = self._get_source_identity(source_id)
            return self._ingest_canonical_rows(
                run_id=run_id,
                series_id=series_id,
                rows=[
                    _funding_rate_to_canonical(
                        fact,
                        source=source,
                        provenance=dict(provenance or {}),
                    )
                    for fact in rows
                ],
                allow_corrections=bool(allow_corrections),
                collection_fence=collection_fence,
            )
        except Exception as exc:
            self._fail_ingestion_run(run_id, exc)
            raise

    def ingest_numeric_facts(
        self,
        *,
        series_id: int,
        source_id: int,
        facts: Iterable[NumericFact],
        request: Optional[Mapping[str, Any]] = None,
        provenance: Optional[Mapping[str, Any]] = None,
        provenance_by_event: Optional[Mapping[str, Mapping[str, Any]]] = None,
        source_revision: Optional[str] = None,
        ingestion_run_id: Optional[str] = None,
        allow_corrections: bool = True,
    ) -> IngestionOutcome:
        """Append exact numeric revisions without knowing provider table names."""

        series_id = int(series_id)
        source_id = int(source_id)
        rows = sorted(
            list(facts),
            key=lambda item: (item.effective_at, item.source_event_key),
        )
        if series_id <= 0 or source_id <= 0:
            raise ValueError(
                "market_data_ingest_invalid: series_id and source_id must be positive"
            )
        if not rows:
            raise ValueError(
                "market_data_ingest_invalid: at least one numeric fact is required"
            )
        event_keys = [fact.source_event_key for fact in rows]
        if len(event_keys) != len(set(event_keys)):
            raise ValueError(
                "market_data_ingest_invalid: duplicate numeric source_event_key"
            )
        run_id = str(ingestion_run_id or uuid.uuid4().hex).strip()
        if not run_id or len(run_id) > 64:
            raise ValueError("market_data_ingest_invalid: ingestion_run_id is invalid")

        series = self._get_series(series_id)
        contract = get_fact_contract(str(series["fact_type"]))
        if not contract.uses_exact_numeric_storage:
            raise ValueError(
                f"market_data_ingest_invalid: series_id={series_id} is not exact numeric"
            )
        series_dimensions = contract.normalize_dimensions(series.get("dimensions"))
        for fact in rows:
            if (
                fact.fact_type != str(series["fact_type"])
                or fact.contract_version != str(series["contract_version"])
                or dict(fact.dimensions) != series_dimensions
            ):
                raise ValueError(
                    "market_data_ingest_invalid: numeric fact disagrees with series "
                    f"series_id={series_id} source_event_key={fact.source_event_key}"
                )

        self._start_ingestion_run(
            run_id=run_id,
            source_id=source_id,
            request=request,
            source_revision=source_revision,
            requested_start=rows[0].effective_at,
            requested_end=rows[-1].effective_at,
            requested_count=len(rows),
        )
        try:
            source = self._get_source_identity(source_id)
            common_provenance = dict(provenance or {})
            event_provenance = {
                str(key): dict(value)
                for key, value in dict(provenance_by_event or {}).items()
            }
            return self._ingest_canonical_rows(
                run_id=run_id,
                series_id=series_id,
                rows=[
                    _numeric_to_canonical(
                        fact,
                        source=source,
                        provenance={
                            **common_provenance,
                            **dict(event_provenance.get(fact.source_event_key) or {}),
                        },
                    )
                    for fact in rows
                ],
                allow_corrections=bool(allow_corrections),
            )
        except Exception as exc:
            self._fail_ingestion_run(run_id, exc)
            raise

    def _start_ingestion_run(
        self,
        *,
        run_id: str,
        source_id: int,
        request: Optional[Mapping[str, Any]],
        source_revision: Optional[str],
        requested_start: datetime,
        requested_end: datetime,
        requested_count: int,
    ) -> None:
        with db.session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO market.ingestion_runs (
                        id, source_id, status, request, source_revision,
                        requested_start, requested_end, requested_count
                    ) VALUES (
                        :id, :source_id, 'running', CAST(:request AS jsonb), :source_revision,
                        :requested_start, :requested_end, :requested_count
                    )
                    """
                ),
                {
                    "id": run_id,
                    "source_id": source_id,
                    "request": _json_text(request),
                    "source_revision": str(source_revision).strip() if source_revision else None,
                    "requested_start": requested_start,
                    "requested_end": requested_end,
                    "requested_count": int(requested_count),
                },
            )

    @staticmethod
    def _assert_collection_fence(
        session,
        *,
        series_id: int,
        collection_fence: Optional[Mapping[str, Any]],
    ) -> None:
        if collection_fence is None:
            return
        fence_kind = str(
            collection_fence.get("fence_kind") or "collection"
        ).strip()
        definition_id = str(
            collection_fence.get("definition_id") or ""
        ).strip()
        owner_id = str(collection_fence.get("owner_id") or "").strip()
        lease_token = str(collection_fence.get("lease_token") or "").strip()
        try:
            fenced_source_id = int(collection_fence.get("source_id"))
            lease_generation = int(collection_fence.get("lease_generation"))
        except (TypeError, ValueError, OverflowError) as exc:
            raise ValueError(
                "market_collection_fence_invalid: "
                "source and lease generation are required"
            ) from exc
        if not definition_id or not owner_id or not lease_token:
            raise ValueError(
                "market_collection_fence_invalid: complete ownership is required"
            )
        if fence_kind == "stream":
            try:
                definition_generation = int(
                    collection_fence.get("definition_generation")
                )
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(
                    "market_collection_fence_invalid: stream definition "
                    "generation is required"
                ) from exc
            from .fact_references import lock_stream_raw_mapping_access
            lock_stream_raw_mapping_access(session)
            ownership = session.execute(
                text(
                    """
                    SELECT definitions.source_id, definitions.series_id,
                           definitions.generation AS definition_generation,
                           leases.owner_id, leases.token_hash,
                           leases.lease_generation,
                           leases.expires_at > clock_timestamp() AS lease_current
                    FROM market.stream_definitions AS definitions
                    JOIN market.stream_lease_state AS leases
                      ON leases.definition_id = definitions.id
                    WHERE definitions.id = :definition_id
                    FOR UPDATE OF leases
                    """
                ),
                {"definition_id": definition_id},
            ).mappings().first()
            expected_token_hash = hashlib.sha256(
                lease_token.encode("utf-8")
            ).hexdigest()
            if (
                ownership is None
                or int(ownership["source_id"]) != fenced_source_id
                or int(ownership["series_id"]) != series_id
                or int(ownership["definition_generation"])
                != definition_generation
                or str(ownership["owner_id"] or "") != owner_id
                or str(ownership["token_hash"] or "") != expected_token_hash
                or int(ownership["lease_generation"]) != lease_generation
                or not bool(ownership["lease_current"])
            ):
                raise RuntimeError(
                    "market_collection_ownership_lost: rejected stale stream "
                    "fact mutation"
                )
            return
        if fence_kind != "collection":
            raise ValueError(
                "market_collection_fence_invalid: unsupported fence_kind="
                f"{fence_kind}"
            )
        ownership = session.execute(
            text(
                """
                SELECT source_id, series_id, lease_owner, lease_token_hash,
                       lease_generation, lease_expires_at > now() AS lease_current
                FROM market.collection_definitions
                WHERE id = :definition_id
                FOR UPDATE
                """
            ),
            {"definition_id": definition_id},
        ).mappings().first()
        expected_token_hash = hashlib.sha256(
            lease_token.encode("utf-8")
        ).hexdigest()
        if (
            ownership is None
            or int(ownership["source_id"]) != fenced_source_id
            or int(ownership["series_id"]) != series_id
            or str(ownership["lease_owner"] or "") != owner_id
            or str(ownership["lease_token_hash"] or "") != expected_token_hash
            or int(ownership["lease_generation"]) != lease_generation
            or not bool(ownership["lease_current"])
        ):
            raise RuntimeError(
                "market_collection_ownership_lost: rejected stale fact mutation"
            )

    def _fail_ingestion_run(self, run_id: str, exc: Exception) -> None:
        with db.session() as session:
            session.execute(
                text(
                    """
                    UPDATE market.ingestion_runs
                    SET status = 'failed', finished_at = now(), error = :error
                    WHERE id = :run_id AND status = 'running'
                    """
                ),
                {"run_id": run_id, "error": str(exc)[:4000]},
            )

    def _get_series(self, series_id: int) -> Mapping[str, Any]:
        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT id, identity_key, instrument_id, fact_type,
                           timeframe_seconds, contract_version, dimensions
                    FROM market.series
                    WHERE id = :series_id
                    """
                ),
                {"series_id": int(series_id)},
            ).mappings().first()
        if row is None:
            raise ValueError(f"market_data_series_unknown: series_id={series_id}")
        return dict(row)

    @staticmethod
    def _get_source_identity(source_id: int) -> SourceIdentity:
        with db.session() as session:
            row = session.execute(
                text(
                    """
                    SELECT id AS source_id,
                           identity_key AS source_identity_key,
                           provider AS source_provider,
                           venue AS source_venue,
                           source_kind,
                           adapter_version AS source_adapter_version
                    FROM market.sources
                    WHERE id = :source_id
                    """
                ),
                {"source_id": int(source_id)},
            ).mappings().first()
        if row is None:
            raise ValueError(
                f"market_data_source_unknown: source_id={int(source_id)}"
            )
        return _canonical_source(row)

    def get_source_identity(self, source_id: int) -> SourceIdentity:
        """Resolve the canonical provenance identity for an accepted source."""

        return self._get_source_identity(source_id)

    @staticmethod
    def _canonical_source_for_run(session, run_id: str) -> tuple[int, SourceIdentity]:
        row = session.execute(
            text(
                """
                SELECT sources.id AS source_id,
                       sources.identity_key AS source_identity_key,
                       sources.provider AS source_provider,
                       sources.venue AS source_venue,
                       sources.source_kind,
                       sources.adapter_version AS source_adapter_version
                FROM market.ingestion_runs AS runs
                JOIN market.sources AS sources ON sources.id = runs.source_id
                WHERE runs.id = :run_id
                """
            ),
            {"run_id": run_id},
        ).mappings().one()
        return int(row["source_id"]), _canonical_source(row)

    def _ingest_canonical_rows(
        self,
        *,
        run_id: str,
        series_id: int,
        rows: Sequence[CanonicalFact],
        allow_corrections: bool,
        collection_fence: Optional[Mapping[str, Any]] = None,
        require_same_source: bool = False,
        fill_missing_only: bool = False,
    ) -> IngestionOutcome:
        with db.session() as session:
            return self._ingest_canonical_rows_with_session(
                session,
                run_id=run_id,
                series_id=series_id,
                rows=rows,
                allow_corrections=allow_corrections,
                collection_fence=collection_fence,
                require_same_source=require_same_source,
                fill_missing_only=fill_missing_only,
            )

    def _ingest_canonical_rows_with_session(
        self,
        session,
        *,
        run_id: str,
        series_id: int,
        rows: Sequence[CanonicalFact],
        allow_corrections: bool,
        collection_fence: Optional[Mapping[str, Any]] = None,
        require_same_source: bool = False,
        fill_missing_only: bool = False,
        _resolved_ids: list[str] | None = None,
    ) -> IngestionOutcome:
        inserted_count = 0
        corrected_count = 0
        noop_count = 0
        max_commit_seq = 0
        storage_day = None
        from .fact_references import lock_canonical_raw_references

        market_storage_lifecycle_repository.acquire_publication_lock(session)
        session.execute(
            text("SELECT pg_advisory_xact_lock(:series_id)"),
            {"series_id": series_id},
        )
        self._assert_collection_fence(
            session,
            series_id=series_id,
            collection_fence=collection_fence,
        )
        source_id, source = self._canonical_source_for_run(session, run_id)
        cold_active = cold_layout_active(session)
        cold_batch = []
        cold_cutoff = None
        series_dimensions = {}
        historical = (
            cold_active and source.provider.lower() == "coinbase" and source.source_kind == "historical_api"
            and rows and all(fact.fact_type == CANDLE_FACT_TYPE for fact in rows)
        )
        if fill_missing_only and not historical:
            raise RuntimeError("market_data_gap_acquisition_requires_canonical_cold_coinbase")
        if historical:
            from .cold_history import require_cold_acquisition_headroom

            cold_cutoff = session.execute(text("""
                SELECT clock_timestamp() - make_interval(days => (policy->>'recent_days')::integer)
                FROM public.portal_storage_policy WHERE id=1
            """)).scalar_one_or_none()
            if cold_cutoff is None:
                raise RuntimeError("cold_fact_publish_storage_policy_missing")
            if fill_missing_only and any(fact.observation_time >= cold_cutoff for fact in rows):
                raise RuntimeError("market_data_gap_acquisition_outside_cold_window")
            if any(fact.observation_time < cold_cutoff for fact in rows):
                require_cold_acquisition_headroom(session)
                series_dimensions = session.execute(text(
                    "SELECT dimensions FROM market.series WHERE id=:series_id"
                ), {"series_id": series_id}).scalar_one()
        latest_identities = session.execute(text("""
            SELECT DISTINCT ON (observation_key) id,storage_day,observation_key,revision
            FROM market.fact_identities
            WHERE series_id=:series_id AND observation_key=ANY(:keys)
            ORDER BY observation_key,revision DESC
        """), {"series_id": series_id, "keys": [fact.observation_key for fact in rows]}).mappings().all()
        latest_by_key = {}
        if latest_identities:
            latest_headers = session.execute(text("""
                SELECT id,observation_key,revision,row_hash,material_hash,market_commit_seq,source_id
                FROM market.fact_versions
                WHERE id=ANY(:ids) AND storage_day=ANY(:days)
            """), {"ids": [row["id"] for row in latest_identities],
                   "days": sorted({row["storage_day"] for row in latest_identities})}).mappings().all()
            expected_ids = {row["id"] for row in latest_identities}
            header_ids = {row["id"] for row in latest_headers}
            if len(header_ids) != len(latest_headers) or not header_ids.issubset(expected_ids):
                raise RuntimeError(f"canonical_latest_identity_coverage_invalid: series_id={series_id}")
            if not cold_active and header_ids != expected_ids:
                raise RuntimeError(f"canonical_latest_identity_coverage_invalid: series_id={series_id}")
            latest_by_key = {row["observation_key"]: row for row in latest_headers}
        hot_keys = set(latest_by_key)
        if cold_active:
            missing = sorted({fact.observation_key for fact in rows} - latest_by_key.keys())
            if missing:
                cold = canonical_fact_storage_repository.cold_history(session)
                latest_by_key.update(cold.latest_for_keys(session, series_id=series_id, keys=missing))
            missing_ids = {row["id"] for row in latest_identities if row["observation_key"] not in hot_keys}
            if missing_ids:
                actual = cold.locations_by_ids(session, sorted(missing_ids), require_all=False)
                if actual.keys() != missing_ids:
                    raise RuntimeError(f"canonical_latest_identity_coverage_invalid: series_id={series_id}")
        # A true no-op creates no reference and must remain envelope-only,
        # including after cold movement. Acquire a deterministic manifest-lock
        # set for the genuine writes before inserting any of their payloads.
        pending_rows = []
        pending_hashes = {key: row["row_hash"] for key, row in latest_by_key.items()}
        for fact in rows:
            if fill_missing_only and fact.observation_key in latest_by_key:
                continue
            if pending_hashes.get(fact.observation_key) != fact.row_hash:
                pending_rows.append(fact)
                pending_hashes[fact.observation_key] = fact.row_hash
        lock_canonical_raw_references(session, pending_rows)
        for fact in rows:
            if fact.source.identity_key != source.identity_key:
                raise ValueError(
                    "market_data_ingest_invalid: canonical Fact source disagrees "
                    f"with ingestion run run_id={run_id}"
                )
            latest = latest_by_key.get(fact.observation_key)
            if latest is not None:
                max_commit_seq = max(
                    max_commit_seq, int(latest["market_commit_seq"])
                )
                if require_same_source and int(latest["source_id"]) != source_id:
                    raise RuntimeError(
                        "market_data_source_conflict: immutable producer cannot reuse "
                        f"another source series_id={series_id} "
                        f"observation_key={fact.observation_key}"
                    )
                if fill_missing_only:
                    if str(latest["material_hash"]) != fact.material_hash:
                        raise RuntimeError(
                            "market_data_gap_acquisition_overlap_changed: "
                            f"series_id={series_id} observation_key={fact.observation_key}"
                        )
                    noop_count += 1
                    continue
                if str(latest["row_hash"]) == fact.row_hash:
                    if _resolved_ids is not None:
                        _resolved_ids.append(latest["id"])
                    noop_count += 1
                    continue
                if not allow_corrections:
                    raise RuntimeError(
                        "market_data_correction_rejected: immutable consumer path "
                        "cannot accept changed canonical Fact "
                        f"series_id={series_id} "
                        f"observation_key={fact.observation_key}"
                    )
            revision = 1 if latest is None else int(latest["revision"]) + 1
            # A key with a hot head stays transactional until that authority
            # retires. A single request can include eligible cold and hot keys.
            insert_cold = (
                cold_cutoff is not None and fact.observation_time < cold_cutoff
                and fact.observation_key not in hot_keys
            )
            if insert_cold:
                commit_seq = int(session.scalar(text("SELECT nextval('market.fact_commit_seq')")))
                record = CanonicalFactRecord(
                    series_id=series_id, source_id=source_id, revision=revision,
                    market_commit_seq=commit_seq, fact=fact, ingestion_run_id=run_id,
                )
                cold_batch.append(record_to_storage_row(record, series_dimensions=series_dimensions))
                if _resolved_ids is not None:
                    _resolved_ids.append(record.fact_version_id)
                max_commit_seq = max(max_commit_seq, commit_seq)
                latest_by_key[fact.observation_key] = {
                    "id": record.fact_version_id, "source_id": source_id, "revision": revision,
                    "row_hash": fact.row_hash, "market_commit_seq": commit_seq,
                }
                if latest is None:
                    inserted_count += 1
                else:
                    corrected_count += 1
                continue
            if storage_day is None:
                # Dedupe is an envelope-only operation, including after archive
                # reclamation. Provision placement only for a genuine new row.
                storage_day = current_fact_storage_day(session)
            version_id = build_fact_version_id(
                series_id=series_id,
                observation_key=fact.observation_key,
                revision=revision,
                row_hash=fact.row_hash,
            )
            commit_seq = int(
                session.execute(
                    text(
                        """
                        INSERT INTO market.fact_versions (
                            id, storage_day, series_id, observation_key, revision,
                            source_id, ingestion_run_id, fact_type,
                            payload_schema_id, payload_contract_hash,
                            observation_time, observation_time_method,
                            source_published_at, received_at, accepted_at,
                            known_at, known_at_method, transformation_id,
                            external_event_key, external_event_group_key,
                            external_event_component_key, state,
                            payload_hash, material_hash,
                            provenance_schema_id, provenance_hash,
                            quality_schema_id, quality_hash, row_hash
                        ) VALUES (
                            :id, :storage_day, :series_id, :observation_key, :revision,
                            :source_id, :ingestion_run_id, :fact_type,
                            :payload_schema_id, :payload_contract_hash,
                            :observation_time, :observation_time_method,
                            :source_published_at, :received_at, :accepted_at,
                            :known_at, :known_at_method, :transformation_id,
                            :external_event_key, :external_event_group_key,
                            :external_event_component_key, :state,
                            :payload_hash,
                            :material_hash, :provenance_schema_id,
                            :provenance_hash,
                            :quality_schema_id,
                            :quality_hash, :row_hash
                        )
                        RETURNING market_commit_seq
                        """
                    ),
                    {
                        "id": version_id,
                        "storage_day": storage_day,
                        "series_id": series_id,
                        "observation_key": fact.observation_key,
                        "revision": revision,
                        "source_id": source_id,
                        "ingestion_run_id": run_id,
                        "fact_type": fact.fact_type,
                        "payload_schema_id": fact.payload_schema_id,
                        "payload_contract_hash": fact.payload_contract_hash,
                        "observation_time": fact.observation_time,
                        "observation_time_method": fact.observation_time_method,
                        "source_published_at": fact.source_published_at,
                        "received_at": fact.received_at,
                        "accepted_at": fact.accepted_at,
                        "known_at": fact.known_at,
                        "known_at_method": fact.known_at_method,
                        "transformation_id": fact.transformation_id,
                        "external_event_key": fact.external_event_key,
                        "external_event_group_key": fact.external_event_group_key,
                        "external_event_component_key": fact.external_event_component_key,
                        "state": fact.state.value,
                        "payload_hash": fact.payload_hash,
                        "material_hash": fact.material_hash,
                        "provenance_schema_id": fact.provenance_schema_id,
                        "provenance_hash": fact.provenance_hash,
                        "quality_schema_id": fact.quality_schema_id,
                        "quality_hash": fact.quality_hash,
                        "row_hash": fact.row_hash,
                    },
                ).scalar_one()
            )
            session.execute(text(
                "INSERT INTO market.fact_hot_payloads "
                "(storage_day, id, series_id, payload_schema_id, observation_time, payload, provenance, quality) "
                "VALUES (:storage_day, :id, :series_id, :schema, :observation_time, "
                "CAST(:payload AS jsonb), CAST(:provenance AS jsonb), CAST(:quality AS jsonb))"
            ), {
                "storage_day": storage_day, "id": version_id, "series_id": series_id,
                "schema": fact.payload_schema_id, "observation_time": fact.observation_time,
                "payload": _json_text(fact.payload), "provenance": _json_text(fact.provenance),
                "quality": _json_text(fact.quality),
            })
            max_commit_seq = max(max_commit_seq, commit_seq)
            latest_by_key[fact.observation_key] = {
                "id": version_id, "source_id": source_id, "revision": revision,
                "row_hash": fact.row_hash, "market_commit_seq": commit_seq,
            }
            if _resolved_ids is not None:
                _resolved_ids.append(version_id)
            if latest is None:
                inserted_count += 1
            else:
                corrected_count += 1
        if cold_batch:
            publish_cold_candle_rows(session, cold_batch)
        if max_commit_seq == 0:
            max_commit_seq = self._current_commit_seq_with_session(session)
        session.execute(
            text(
                """
                UPDATE market.ingestion_runs
                SET status = 'completed', finished_at = now(),
                    inserted_count = :inserted_count,
                    corrected_count = :corrected_count,
                    noop_count = :noop_count
                WHERE id = :run_id AND status = 'running'
                """
            ),
            {
                "run_id": run_id,
                "inserted_count": inserted_count,
                "corrected_count": corrected_count,
                "noop_count": noop_count,
            },
        )
        return IngestionOutcome(
            ingestion_run_id=run_id,
            requested_count=len(rows),
            inserted_count=inserted_count,
            corrected_count=corrected_count,
            noop_count=noop_count,
            max_commit_seq=max_commit_seq,
        )

    @staticmethod
    def _canonical_selection_sql(
        *, series_id, start, end, as_of_commit_seq, known_at_lte,
        source_identity_keys=(), latest_only=True, include_invalidated=False,
        columns, row_from,
    ):
        """One source/revision predicate for payload reads and header projections.

        Projection SQL is supplied only by this repository, never by a caller.
        Source filtering precedes latest-revision selection; state filtering follows it.
        """
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        predicates = [
            "versions.series_id = :series_id",
            "versions.observation_time >= :start",
            "versions.observation_time < :end",
        ]
        params: dict[str, Any] = {
            "series_id": request.series_id,
            "start": request.start,
            "end": request.end,
        }
        if as_of_commit_seq is not None:
            predicates.append("versions.market_commit_seq <= :as_of_commit_seq")
            params["as_of_commit_seq"] = int(as_of_commit_seq)
        if known_at_lte is not None:
            predicates.append("versions.known_at <= :known_at_lte")
            params["known_at_lte"] = known_at_lte
        allowed_sources = sorted(
            {str(value).strip() for value in source_identity_keys if str(value).strip()}
        )
        if allowed_sources:
            predicates.append("sources.identity_key = ANY(:source_identity_keys)")
            params["source_identity_keys"] = allowed_sources
        sql_latest_only = latest_only
        select_prefix = (
            "SELECT DISTINCT ON (versions.observation_key)"
            if sql_latest_only
            else "SELECT"
        )
        revision_order = (
            "versions.observation_key, versions.revision DESC"
            if sql_latest_only
            else "versions.observation_key, versions.revision"
        )
        state_predicate = "" if include_invalidated else "WHERE visible.state = 'active'"
        return f"""
            WITH visible AS (
                {select_prefix} {columns}
                {row_from}
                WHERE {' AND '.join(predicates)}
                ORDER BY {revision_order}
            )
            SELECT visible.* FROM visible {state_predicate}
            ORDER BY visible.observation_time, visible.observation_key, visible.revision
        """, params

    @staticmethod
    def _read_canonical_rows_with_session(
        session, **selection,
    ) -> list[Mapping[str, Any]]:
        return list(PostgresMarketDataRepository._iter_canonical_rows_with_session(session, **selection))

    @staticmethod
    @observe_read_iterator(tier="canonical", operation="range")
    def _iter_canonical_rows_with_session(
        session,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int],
        known_at_lte: Optional[datetime],
        source_identity_keys: Sequence[str] = (),
        latest_only: bool = True,
        include_invalidated: bool = False,
        causal_at_interval_close: bool = False,
        batch_rows: int = 512,
        storage_repository: PostgresCanonicalFactStorageRepository | None = None,
        max_revisions: int | None = None,
    ) -> Iterable[Mapping[str, Any]]:
        if type(batch_rows) is not int or not 1 <= batch_rows <= 4096:
            raise ValueError("canonical_read_batch_rows_invalid: expected 1..4096")
        execution_checkpoint()
        storage_repository = storage_repository or canonical_fact_storage_repository
        cold_active = cold_layout_active(session)
        from .book_segments import installed, range_rows
        managed = installed(session) and session.scalar(text(
            "SELECT EXISTS (SELECT FROM market.book_segment_sessions WHERE series_id=:series)"
        ), {"series": series_id})
        # Only the unified hot/cold revision reader counts the complete cut.
        if max_revisions is not None and (not cold_active or managed):
            raise ValueError("canonical_revision_limit_requires_cold_fact_reader")
        selection_sql, params = PostgresMarketDataRepository._canonical_selection_sql(
            series_id=series_id, start=start, end=end,
            as_of_commit_seq=as_of_commit_seq, known_at_lte=known_at_lte,
            source_identity_keys=source_identity_keys,
            latest_only=latest_only and not causal_at_interval_close and not cold_active,
            include_invalidated=include_invalidated or causal_at_interval_close or cold_active,
            columns=CANONICAL_ROW_COLUMNS, row_from=CANONICAL_RANGE_ROW_FROM,
        )
        with measure_execution_stage("selection"):
            result = session.execute(
                text(selection_sql).execution_options(yield_per=batch_rows), params,
            ).mappings()
        control = current_execution_control()
        eligible = []
        try:
            if control is not None:
                control.register(result, owned_connection_cancel(session.connection()))
            pages = iter(result.partitions(batch_rows))
            while True:
                with measure_execution_stage("selection"):
                    rows = next(pages, None)
                if rows is None:
                    break
                execution_checkpoint()
                # Hot identities are unique and SQL has applied the selection clocks.
                if max_revisions is not None and len(eligible) + len(rows) > max_revisions:
                    raise ValueError("canonical_revision_limit_exceeded")
                hydrated = storage_repository.hydrate_rows(session, list(rows))
                if not causal_at_interval_close and not cold_active and not managed:
                    yield from hydrated
                else:
                    eligible.extend(hydrated)
        finally:
            if control is not None:
                control.unregister(result)
            result.close()
        if managed:
            eligible.extend(range_rows(session, series_id=series_id, start=start, end=end,
                                       store_factory=storage_repository.object_store_factory))
            if not cold_active:
                yield from select_fact_rows(eligible, (), series_id=series_id, start=start, end=end,
                    as_of_commit_seq=as_of_commit_seq, known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys, latest_only=latest_only,
                    include_invalidated=include_invalidated, causal_at_interval_close=causal_at_interval_close)
                return
        if cold_active:
            repository = storage_repository.cold_history(session)
            page_scope = dict(series_id=series_id, start=start, end=end, as_of_commit_seq=as_of_commit_seq)
            cold_rows = repository.iter_range(
                session, **page_scope, known_at_lte=known_at_lte, source_identity_keys=source_identity_keys,
            )
            yield from select_fact_rows(
                eligible, cold_rows, **page_scope, known_at_lte=known_at_lte, max_revisions=max_revisions,
                source_identity_keys=source_identity_keys, latest_only=latest_only,
                include_invalidated=include_invalidated, causal_at_interval_close=causal_at_interval_close,
            )
            return
        if not causal_at_interval_close:
            return
        # Close-time filtering must precede latest-revision selection. A newer
        # noncausal correction cannot hide an older causal candle after cooling.
        hydrated, eligible = eligible, []
        for row in hydrated:
            execution_checkpoint()
            try:
                close_time = datetime.fromisoformat(str(row["payload"]["close_time"]).replace("Z", "+00:00"))
                if close_time.tzinfo is None:
                    raise ValueError("close_time must be timezone-aware")
            except (KeyError, TypeError, ValueError) as exc:
                raise RuntimeError(f"canonical_candle_close_invalid: fact_version_id={row['id']}") from exc
            if row["known_at"] <= close_time:
                eligible.append(row)
        if latest_only:
            latest = {}
            for row in eligible:
                previous = latest.get(row["observation_key"])
                if previous is None or row["revision"] > previous["revision"]:
                    latest[row["observation_key"]] = row
            eligible = list(latest.values())
        if not include_invalidated:
            eligible = [row for row in eligible if row["state"] == "active"]
        yield from sorted(eligible, key=lambda row: (row["observation_time"], row["observation_key"], row["revision"]))

    def read_facts(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[CanonicalFactRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_row_to_record(row) for row in rows]

    def read_fact_revisions(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[CanonicalFactRecord]:
        """Return all canonical revisions for causal historical selection."""

        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                latest_only=False,
                include_invalidated=True,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_row_to_record(row) for row in rows]

    def read_candles(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[CandleRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_to_candle_record(row) for row in rows]

    def read_open_interest(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[OpenInterestRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_to_open_interest_record(row) for row in rows]

    def read_funding_rates(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[FundingRateRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_to_funding_rate_record(row) for row in rows]

    def read_numeric_facts(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[NumericFactRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                latest_only=True,
                include_invalidated=False,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_to_numeric_record(row) for row in rows]

    def read_numeric_fact_revisions(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
    ) -> list[NumericFactRecord]:
        """Return retained active and invalidated revisions for audit/reorg repair."""

        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=series_id,
                start=start,
                end=end,
                as_of_commit_seq=as_of_commit_seq,
                known_at_lte=known_at_lte,
                latest_only=False,
                include_invalidated=True,
            )
        return [_canonical_to_numeric_record(row) for row in rows]

    def record_gap_evidence(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        classification: str,
        expected_count: int,
        observed_count: int,
        evidence: Mapping[str, Any],
        source_id: Optional[int] = None,
        ingestion_run_id: Optional[str] = None,
        detected_as_of_commit_seq: Optional[int] = None,
    ) -> str:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        classification = str(classification or "").strip().lower()
        if not classification:
            raise ValueError("market_gap_evidence_invalid: classification is required")
        with db.session() as session:
            resolved_source_id = int(source_id) if source_id is not None else None
            if resolved_source_id is not None and resolved_source_id <= 0:
                raise ValueError("market_gap_evidence_invalid: source_id must be positive")
            if ingestion_run_id:
                run_source_id = session.execute(
                    text("SELECT source_id FROM market.ingestion_runs WHERE id = :run_id"),
                    {"run_id": ingestion_run_id},
                ).scalar_one_or_none()
                if run_source_id is None:
                    raise ValueError(
                        "market_gap_evidence_invalid: ingestion run does not exist"
                    )
                if (
                    resolved_source_id is not None
                    and resolved_source_id != int(run_source_id)
                ):
                    raise ValueError(
                        "market_gap_evidence_invalid: source differs from ingestion run"
                    )
                resolved_source_id = int(run_source_id)
            if resolved_source_id is not None:
                source_exists = session.execute(
                    text("SELECT 1 FROM market.sources WHERE id = :source_id"),
                    {"source_id": resolved_source_id},
                ).scalar_one_or_none()
                if source_exists is None:
                    raise ValueError(
                        "market_gap_evidence_invalid: source does not exist"
                    )
            evidence_source_id = (evidence or {}).get("source_id")
            if (
                evidence_source_id not in (None, "")
                and resolved_source_id != int(evidence_source_id)
            ):
                raise ValueError(
                    "market_gap_evidence_invalid: evidence source identity disagrees"
                )
            payload = {
                "series_id": request.series_id,
                "source_id": resolved_source_id,
                "start": _iso(request.start),
                "end": _iso(request.end),
                "classification": classification,
                "expected_count": int(expected_count),
                "observed_count": int(observed_count),
                "evidence": dict(evidence),
            }
            evidence_hash = build_quality_hash([payload])
            watermark = detected_as_of_commit_seq
            if watermark is None:
                watermark = self._current_commit_seq_with_session(session)
            session.execute(
                text(
                    """
                    INSERT INTO market.gap_evidence (
                        series_id, source_id, ingestion_run_id, start_time, end_time,
                        classification, expected_count, observed_count,
                        detected_as_of_commit_seq, evidence_hash, evidence
                    ) VALUES (
                        :series_id, :source_id, :ingestion_run_id, :start_time, :end_time,
                        :classification, :expected_count, :observed_count,
                        :watermark, :evidence_hash, CAST(:evidence AS jsonb)
                    )
                    ON CONFLICT (
                        series_id, start_time, end_time, evidence_hash
                    ) DO NOTHING
                    """
                ),
                {
                    "series_id": request.series_id,
                    "source_id": resolved_source_id,
                    "ingestion_run_id": ingestion_run_id,
                    "start_time": request.start,
                    "end_time": request.end,
                    "classification": classification,
                    "expected_count": int(expected_count),
                    "observed_count": int(observed_count),
                    "watermark": int(watermark),
                    "evidence_hash": evidence_hash,
                    "evidence": _json_text(evidence),
                },
            )
        return evidence_hash

    @staticmethod
    def _gap_evidence_with_session(
        session,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: int,
        known_at_lte: Optional[datetime] = None,
        include_source_identity: bool = False,
    ) -> list[dict[str, Any]]:
        rows = session.execute(
            text(
                """
                SELECT gaps.start_time, gaps.end_time, gaps.classification,
                       gaps.expected_count, gaps.observed_count,
                       gaps.detected_as_of_commit_seq, gaps.evidence_hash,
                       gaps.evidence, gaps.created_at, gaps.ingestion_run_id,
                       gaps.source_id AS recorded_source_id,
                       sources.identity_key AS source_identity_key,
                       sources.provider AS source_provider,
                       sources.venue AS source_venue,
                       sources.source_kind,
                       sources.adapter_version AS source_adapter_version
                FROM market.gap_evidence AS gaps
                LEFT JOIN market.ingestion_runs AS runs
                  ON runs.id = gaps.ingestion_run_id
                LEFT JOIN market.sources AS sources
                  ON sources.id = COALESCE(gaps.source_id, runs.source_id)
                WHERE gaps.series_id = :series_id
                  AND gaps.end_time > :start
                  AND gaps.start_time < :end
                  AND gaps.detected_as_of_commit_seq <= :watermark
                  AND (:known_at_lte IS NULL OR gaps.created_at <= :known_at_lte)
                ORDER BY gaps.start_time, gaps.end_time, gaps.evidence_hash
                """
            ),
            {
                "series_id": series_id,
                "start": start,
                "end": end,
                "watermark": as_of_commit_seq,
                "known_at_lte": known_at_lte,
            },
        ).mappings().all()
        projected = [
            {
                "start": _iso(row["start_time"]),
                "end": _iso(row["end_time"]),
                "classification": str(row["classification"]),
                "expected_count": int(row["expected_count"]),
                "observed_count": int(row["observed_count"]),
                "detected_as_of_commit_seq": int(row["detected_as_of_commit_seq"]),
                "evidence_hash": str(row["evidence_hash"]),
                "evidence": dict(row["evidence"] or {}),
                "detected_at": _iso(row["created_at"]),
            }
            for row in rows
        ]
        if include_source_identity:
            for item, row in zip(projected, rows):
                item["ingestion_run_id"] = row.get("ingestion_run_id")
                item["source_id"] = row.get("recorded_source_id")
                item["source_identity_key"] = row.get("source_identity_key")
                item["source"] = (
                    {
                        "provider": row.get("source_provider"),
                        "venue": row.get("source_venue"),
                        "source_kind": row.get("source_kind"),
                        "adapter_version": row.get("source_adapter_version"),
                    }
                    if row.get("source_identity_key")
                    else None
                )
        return projected

    def _range_evidence_with_session(
        self, session, *, series_id, start, end, as_of_commit_seq,
        known_at_lte=None, include_source_identity=False,
    ):
        quality = self._gap_evidence_with_session(
            session, series_id=series_id, start=start, end=end,
            as_of_commit_seq=as_of_commit_seq, known_at_lte=known_at_lte,
            include_source_identity=include_source_identity,
        )
        fact_type = session.execute(
            text("SELECT fact_type FROM market.series WHERE id=:series_id"),
            {"series_id": series_id},
        ).scalar_one_or_none()
        if fact_type is None:
            return quality
        owner = get_fact_contract(str(fact_type)).range_evidence_owner
        if owner is not None:
            from .book_range_evidence import read_book_range_evidence
            producers = {"book_event_buckets.v1": read_book_range_evidence}
            if owner not in producers:
                raise RuntimeError(f"market_range_evidence_owner_unavailable: owner={owner}")
            quality.extend(producers[owner](
                session, repository=self, series_id=series_id, start=start, end=end,
                watermark=as_of_commit_seq, known_at_lte=known_at_lte,
                object_store=canonical_fact_storage_repository.object_store_factory(),
            ))
        return quality

    def list_gap_evidence(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        include_source_identity: bool = False,
    ) -> list[dict[str, Any]]:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        with db.session() as session:
            watermark = as_of_commit_seq
            if watermark is None:
                watermark = self._current_commit_seq_with_session(session)
            return self._range_evidence_with_session(
                session,
                series_id=request.series_id,
                start=request.start,
                end=request.end,
                as_of_commit_seq=int(watermark),
                known_at_lte=known_at_lte,
                include_source_identity=include_source_identity,
            )

    def record_acquisition_coverage(
        self,
        *,
        series_id: int,
        source_id: int,
        binding_id: str,
        manifest_hash: str,
        interface_version: str,
        confirmation_depth: int,
        start: datetime,
        end: datetime,
        source_position_start: str,
        source_position_end: str,
        source_position_head: Optional[str],
        status: str,
        evidence: Mapping[str, Any],
        ingestion_run_id: Optional[str] = None,
    ) -> str:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        binding_id = str(binding_id or "").strip()
        manifest_hash = str(manifest_hash or "").strip().lower()
        interface_version = str(interface_version or "").strip()
        status = str(status or "").strip().lower()
        if not binding_id or not interface_version or len(manifest_hash) != 64:
            raise ValueError("market_acquisition_coverage_invalid: binding identity")
        if status not in {"complete", "partial", "failed"}:
            raise ValueError("market_acquisition_coverage_invalid: status")
        if int(source_id) <= 0 or int(confirmation_depth) < 0:
            raise ValueError("market_acquisition_coverage_invalid: source/finality")
        positions = {
            "start": str(source_position_start or "").strip(),
            "end": str(source_position_end or "").strip(),
            "head": str(source_position_head or "").strip() or None,
        }
        if not positions["start"] or not positions["end"]:
            raise ValueError("market_acquisition_coverage_invalid: source positions")
        identity_key = _stable_hash(
            {
                "schema_version": "market.fact_acquisition_coverage.v1",
                "series_id": request.series_id,
                "source_id": int(source_id),
                "binding_id": binding_id,
                "manifest_hash": manifest_hash,
                "interface_version": interface_version,
                "confirmation_depth": int(confirmation_depth),
                "range_start": _iso(request.start),
                "range_end": _iso(request.end),
                "source_positions": positions,
                "status": status,
                "evidence": dict(evidence),
            }
        )
        with db.session() as session:
            session.execute(
                text(
                    """
                    INSERT INTO market.fact_acquisition_coverage (
                        identity_key, series_id, source_id, binding_id,
                        manifest_hash, interface_version, confirmation_depth,
                        range_start, range_end, source_position_start,
                        source_position_end, source_position_head, status,
                        ingestion_run_id, evidence
                    ) VALUES (
                        :identity_key, :series_id, :source_id, :binding_id,
                        :manifest_hash, :interface_version, :confirmation_depth,
                        :range_start, :range_end, :source_position_start,
                        :source_position_end, :source_position_head, :status,
                        :ingestion_run_id, CAST(:evidence AS jsonb)
                    )
                    ON CONFLICT (identity_key) DO NOTHING
                    """
                ),
                {
                    "identity_key": identity_key,
                    "series_id": request.series_id,
                    "source_id": int(source_id),
                    "binding_id": binding_id,
                    "manifest_hash": manifest_hash,
                    "interface_version": interface_version,
                    "confirmation_depth": int(confirmation_depth),
                    "range_start": request.start,
                    "range_end": request.end,
                    "source_position_start": positions["start"],
                    "source_position_end": positions["end"],
                    "source_position_head": positions["head"],
                    "status": status,
                    "ingestion_run_id": ingestion_run_id,
                    "evidence": _json_text(evidence),
                },
            )
        return identity_key

    def list_acquisition_coverage(
        self,
        *,
        series_id: int,
        source_id: int,
        binding_id: str,
        manifest_hash: str,
        interface_version: str,
        confirmation_depth: int,
        start: datetime,
        end: datetime,
        status: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        predicates = [
            "series_id = :series_id",
            "source_id = :source_id",
            "binding_id = :binding_id",
            "manifest_hash = :manifest_hash",
            "interface_version = :interface_version",
            "confirmation_depth = :confirmation_depth",
            "range_end > :start",
            "range_start < :end",
        ]
        params: dict[str, Any] = {
            "series_id": request.series_id,
            "source_id": int(source_id),
            "binding_id": str(binding_id or "").strip(),
            "manifest_hash": str(manifest_hash or "").strip().lower(),
            "interface_version": str(interface_version or "").strip(),
            "confirmation_depth": int(confirmation_depth),
            "start": request.start,
            "end": request.end,
        }
        if status is not None:
            predicates.append("status = :status")
            params["status"] = str(status).strip().lower()
        with db.session() as session:
            rows = session.execute(
                text(
                    f"""
                    SELECT identity_key, series_id, source_id, binding_id,
                           manifest_hash, interface_version, confirmation_depth,
                           range_start, range_end, source_position_start,
                           source_position_end, source_position_head, status,
                           ingestion_run_id, evidence, created_at
                    FROM market.fact_acquisition_coverage
                    WHERE {' AND '.join(predicates)}
                    ORDER BY range_start, range_end, identity_key
                    """
                ),
                params,
            ).mappings().all()
        return [dict(row) for row in rows]

    def list_source_acquisition_coverage(
        self,
        *,
        series_id: int,
        source_identity_keys: Sequence[str],
        start: datetime,
        end: datetime,
        created_at_lte: Optional[datetime] = None,
    ) -> list[dict[str, Any]]:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        keys = sorted(
            {str(value).strip() for value in source_identity_keys if str(value).strip()}
        )
        if not keys:
            raise ValueError(
                "market_acquisition_coverage_invalid: source identities are required"
            )
        with db.session() as session:
            rows = session.execute(
                text(
                    """
                    SELECT coverage.identity_key, coverage.series_id,
                           coverage.source_id, sources.identity_key AS source_identity_key,
                           sources.provider, sources.venue, sources.source_kind,
                           sources.adapter_version, coverage.binding_id,
                           coverage.manifest_hash, coverage.interface_version,
                           coverage.confirmation_depth, coverage.range_start,
                           coverage.range_end, coverage.source_position_start,
                           coverage.source_position_end, coverage.source_position_head,
                           coverage.status, coverage.ingestion_run_id,
                           coverage.evidence, coverage.created_at
                    FROM market.fact_acquisition_coverage AS coverage
                    JOIN market.sources AS sources ON sources.id = coverage.source_id
                    WHERE coverage.series_id = :series_id
                      AND sources.identity_key = ANY(CAST(:source_keys AS varchar[]))
                      AND coverage.range_end > :start
                      AND coverage.range_start < :end
                      AND (:created_at_lte IS NULL OR coverage.created_at <= :created_at_lte)
                    ORDER BY coverage.range_start, coverage.range_end,
                             coverage.identity_key
                    """
                ),
                {
                    "series_id": request.series_id,
                    "source_keys": keys,
                    "start": request.start,
                    "end": request.end,
                    "created_at_lte": created_at_lte,
                },
            ).mappings().all()
        return [
            {
                **dict(row),
                "range_start": _iso(row["range_start"]),
                "range_end": _iso(row["range_end"]),
                "created_at": _iso(row["created_at"]),
                "evidence": dict(row.get("evidence") or {}),
            }
            for row in rows
        ]

    def missing_acquisition_ranges(
        self,
        *,
        series_id: int,
        source_id: int,
        binding_id: str,
        manifest_hash: str,
        interface_version: str,
        confirmation_depth: int,
        start: datetime,
        end: datetime,
    ) -> list[tuple[datetime, datetime]]:
        request = DatasetSeriesRequest(series_id=series_id, start=start, end=end)
        coverage = self.list_acquisition_coverage(
            series_id=request.series_id,
            source_id=source_id,
            binding_id=binding_id,
            manifest_hash=manifest_hash,
            interface_version=interface_version,
            confirmation_depth=confirmation_depth,
            start=request.start,
            end=request.end,
            status="complete",
        )
        covered = sorted(
            (
                max(request.start, row["range_start"]),
                min(request.end, row["range_end"]),
            )
            for row in coverage
            if row["range_end"] > request.start and row["range_start"] < request.end
        )
        merged: list[tuple[datetime, datetime]] = []
        for range_start, range_end in covered:
            if range_end <= range_start:
                continue
            if not merged or range_start > merged[-1][1]:
                merged.append((range_start, range_end))
            else:
                merged[-1] = (merged[-1][0], max(merged[-1][1], range_end))
        missing: list[tuple[datetime, datetime]] = []
        cursor = request.start
        for range_start, range_end in merged:
            if range_start > cursor:
                missing.append((cursor, range_start))
            cursor = max(cursor, range_end)
        if cursor < request.end:
            missing.append((cursor, request.end))
        return missing


    def inspect_candle_selection(
        self, *, series_id: int, start: datetime, end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Inspect selected candle headers, without hydrating or certifying payloads.

        Contiguous observation runs keep ordinary coverage proportional to gaps,
        not history length. No summary is persisted. Frozen creation/validation
        and actual reads retain their full payload and archive checks.
        """
        execution_checkpoint()
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            identity = session.execute(text(
                "SELECT fact_type,timeframe_seconds FROM market.series WHERE id=:series_id"
            ), {"series_id": int(series_id)}).mappings().one_or_none()
            if (identity is None or identity["fact_type"] != CANDLE_FACT_TYPE
                    or not identity["timeframe_seconds"] or identity["timeframe_seconds"] <= 0):
                raise ValueError(f"candle_selection_series_invalid: series_id={series_id}")
            step = int(identity["timeframe_seconds"])
            if cold_layout_active(session):
                scope = dict(
                    series_id=series_id, start=start, end=end,
                    as_of_commit_seq=as_of_commit_seq, known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
                return _observation_runs(self._iter_canonical_rows_with_session(session, **scope), step)
            selection_sql, params = self._canonical_selection_sql(
                series_id=series_id, start=start, end=end,
                as_of_commit_seq=as_of_commit_seq, known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
                columns="versions.observation_key, versions.revision, versions.observation_time, "
                        "versions.state, versions.source_id",
                row_from=CANONICAL_RANGE_HEADER_FROM,
            )
            params["step_seconds"] = step
            # Group equal timestamps first: duplicate observation identities must
            # not merge disjoint runs or change the represented record count.
            sql = f"""
                WITH selected AS ({selection_sql}),
                points AS (
                    SELECT source_id,observation_time,count(*) AS record_count
                    FROM selected GROUP BY source_id,observation_time
                ), previous AS (
                    SELECT *,lag(observation_time) OVER (
                        PARTITION BY source_id ORDER BY observation_time) AS previous_at
                    FROM points
                ), numbered AS (
                    SELECT *,sum(CASE WHEN observation_time = previous_at
                        + make_interval(secs => :step_seconds) THEN 0 ELSE 1 END)
                        OVER (PARTITION BY source_id ORDER BY observation_time) AS run
                    FROM previous
                ), spans AS (
                    SELECT source_id,run,min(observation_time) AS first_observation_at,
                        max(observation_time) AS last_observation_at,
                        sum(record_count)::bigint AS record_count
                    FROM numbered GROUP BY source_id,run
                )
                SELECT spans.*,sources.identity_key AS source_identity_key,
                    sources.provider,sources.venue,sources.source_kind,sources.adapter_version
                FROM spans JOIN market.sources sources ON sources.id=spans.source_id
                ORDER BY first_observation_at,source_id,run
            """
            with measure_execution_stage("coverage_selection"):
                result = session.execute(text(sql).execution_options(yield_per=256), params).mappings()
            control = current_execution_control()
            intervals, sources, counts = [], {}, Counter()
            try:
                if control is not None:
                    control.register(result, owned_connection_cancel(session.connection()))
                pages = iter(result.partitions(256))
                while True:
                    with measure_execution_stage("coverage_selection"):
                        page = next(pages, None)
                    if page is None:
                        break
                    execution_checkpoint()
                    # Account actual returned projection rows/bytes. This is not
                    # a claim about PostgreSQL's scanned rows or device I/O.
                    consume_execution_resource("input_rows", len(page))
                    consume_execution_json("input_bytes", [dict(row) for row in page])
                    for row in page:
                        key = row["source_identity_key"]
                        sources[key] = {name: row[name] for name in
                                        ("provider", "venue", "source_kind", "adapter_version")}
                        counts[key] += int(row["record_count"])
                        intervals.append({"first": row["first_observation_at"],
                                          "last": row["last_observation_at"]})
            finally:
                if control is not None:
                    control.unregister(result)
                result.close()
        return {"row_count": sum(counts.values()), "timeframe_seconds": step,
                "first_observation_at": intervals[0]["first"] if intervals else None,
                "source_summary": {"sources": sources, "counts": dict(counts)},
                "observation_intervals": intervals}

    def read_series_records(
        self,
        *,
        series_id: int,
        start: datetime,
        end: datetime,
        as_of_commit_seq: Optional[int] = None,
        known_at_lte: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[MarketDataRecord]:
        """Read any registered typed fact without consulting a provider."""

        with db.session() as session:
            identity = session.execute(
                text(
                    """
                    SELECT fact_type, timeframe_seconds, contract_version
                    FROM market.series WHERE id = :series_id
                    """
                ),
                {"series_id": int(series_id)},
            ).mappings().first()
        if identity is None:
            raise ValueError(f"market_data_series_unknown: series_id={series_id}")
        fact_type = str(identity["fact_type"])
        contract_version = str(identity["contract_version"])
        try:
            registered_payload = get_fact_payload_schema(contract_version)
        except ValueError:
            registered_payload = None
        if (
            registered_payload is not None
            and contract_version not in _TYPED_RECORD_DECODER_PAYLOAD_SCHEMAS
            and not contract_version.startswith(f"{NORMALIZED_FACT_VERSION}/")
        ):
            return list(
                self.read_facts(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if get_fact_contract(fact_type).uses_exact_numeric_storage:
            return list(
                self.read_numeric_facts(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if fact_type == CANDLE_FACT_TYPE:
            return list(
                self.read_candles(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if fact_type == OPEN_INTEREST_FACT_TYPE:
            return list(
                self.read_open_interest(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if fact_type == FUNDING_RATE_FACT_TYPE:
            return list(
                self.read_funding_rates(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if fact_type in {MARKET_TRADE_FACT_TYPE, TRADE_FLOW_FACT_TYPE}:
            from .market_structure import market_structure_repository

            if fact_type == MARKET_TRADE_FACT_TYPE:
                return list(
                    market_structure_repository.read_trades(
                        series_id=int(series_id),
                        start=start,
                        end=end,
                        as_of_commit_seq=as_of_commit_seq,
                        known_at_lte=known_at_lte,
                        source_identity_keys=source_identity_keys,
                    )
                )
            timeframe = identity.get("timeframe_seconds")
            if timeframe not in {1, 60}:
                raise RuntimeError(
                    "market_dataset_contract_mismatch: trade-flow interval must be 1s or 60s"
                )
            return list(
                market_structure_repository.read_aggregates(
                    series_id=int(series_id),
                    interval_seconds=int(timeframe),
                    start=start,
                    end=end,
                    as_of_commit_seq=as_of_commit_seq,
                    known_at_lte=known_at_lte,
                    source_identity_keys=source_identity_keys,
                )
            )
        if source_identity_keys:
            raise ValueError(
                "market_data_source_binding_unsupported: exact source filtering "
                f"is not implemented for fact_type={fact_type}"
            )
        if fact_type in {
            "market.bbo",
            "market.depth_observation",
            "market.trade_flow_feature",
            "market.futures_spot_relationship",
            "market.derivative_state",
            "market.market_response",
        }:
            from .market_structure import market_structure_repository

            return list(
                market_structure_repository.read_feature_records(
                    fact_type=fact_type,
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    known_at=known_at_lte,
                    as_of_commit_seq=as_of_commit_seq,
                )
            )
        if fact_type.startswith("market.normalized."):
            from .normalization import normalization_repository

            return list(
                normalization_repository.read_records(
                    series_id=int(series_id),
                    start=start,
                    end=end,
                    known_at_lte=known_at_lte,
                    as_of_commit_seq=as_of_commit_seq,
                )
            )
        raise RuntimeError(
            f"market_dataset_unsupported_fact: series_id={series_id} fact_type={fact_type}"
        )
    def freeze_dataset(
        self,
        requests: Sequence[DatasetSeriesRequest],
        *,
        name: Optional[str] = None,
        purpose: str = "research",
        created_by: Optional[str] = None,
        metadata: Optional[Mapping[str, Any]] = None,
    ) -> FrozenDataset:
        normalized = sorted(
            [DatasetSeriesRequest(item.series_id, item.start, item.end) for item in requests],
            key=lambda item: (item.series_id, item.start, item.end),
        )
        if not normalized:
            raise ValueError("market_dataset_invalid: at least one series is required")
        keys = [(item.series_id, item.start, item.end) for item in normalized]
        if len(keys) != len(set(keys)):
            raise ValueError("market_dataset_invalid: duplicate series range")
        purpose = str(purpose or "").strip().lower()
        if not purpose:
            raise ValueError("market_dataset_invalid: purpose is required")

        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            watermark = self._current_commit_seq_with_session(session)
            manifest_series: list[dict[str, Any]] = []
            archive_refs: dict[str, dict[str, str]] = {}
            normalization_refs: list[dict[str, Any]] = []
            for item in normalized:
                identity = session.execute(
                    text(
                        """
                        SELECT identity_key, instrument_id, fact_type,
                               timeframe_seconds, contract_version, dimensions
                        FROM market.series
                        WHERE id = :series_id
                        """
                    ),
                    {"series_id": item.series_id},
                ).mappings().first()
                if identity is None:
                    raise ValueError(
                        f"market_dataset_invalid: unknown series_id={item.series_id}"
                    )
                fact_type = str(identity["fact_type"])
                contract = get_fact_contract(fact_type)
                if not contract.dataset_eligible:
                    raise RuntimeError(
                        f"market_dataset_unsupported_fact: series_id={item.series_id} fact_type={fact_type}"
                    )
                # Ingestion serializes sequence allocation/commit per series.
                # A global MAX alone can admit an earlier allocated, still
                # uncommitted row after a different series commits a larger seq.
                # Pin this series' visible high-water mark in the same snapshot.
                series_watermark = self._series_commit_seq_with_session(session, item.series_id)
                if fact_type in {
                    CANDLE_FACT_TYPE,
                    OPEN_INTEREST_FACT_TYPE,
                    FUNDING_RATE_FACT_TYPE,
                } or contract.uses_exact_numeric_storage:
                    preserve_revisions = contract.uses_exact_numeric_storage or _preserves_canonical_revision_history(
                        str(identity["contract_version"])
                    )
                    canonical_rows = self._read_canonical_rows_with_session(
                        session,
                        series_id=item.series_id,
                        start=item.start,
                        end=item.end,
                        as_of_commit_seq=series_watermark,
                        known_at_lte=None,
                        latest_only=not preserve_revisions,
                        include_invalidated=preserve_revisions,
                    )
                    if str(identity["contract_version"]) in _TYPED_RECORD_DECODER_PAYLOAD_SCHEMAS:
                        records = _decode_core_canonical_rows(
                            fact_type, canonical_rows
                        )
                    else:
                        records = [
                            _canonical_row_to_record(row) for row in canonical_rows
                        ]
                elif _preserves_canonical_revision_history(
                    str(identity["contract_version"])
                ):
                    canonical_rows = self._read_canonical_rows_with_session(
                        session,
                        series_id=item.series_id,
                        start=item.start,
                        end=item.end,
                        as_of_commit_seq=series_watermark,
                        known_at_lte=None,
                        latest_only=False,
                        include_invalidated=True,
                    )
                    records = [
                        _canonical_row_to_record(row) for row in canonical_rows
                    ]
                else:
                    records = self.read_series_records(
                        series_id=item.series_id,
                        start=item.start,
                        end=item.end,
                        as_of_commit_seq=series_watermark,
                        known_at_lte=None,
                    )
                if not records:
                    raise RuntimeError(
                        "market_dataset_incomplete: no facts for "
                        f"series_id={item.series_id} start={_iso(item.start)} "
                        f"end={_iso(item.end)}"
                    )
                series_identity = dict(identity)
                if not dict(series_identity.get("dimensions") or {}):
                    series_identity.pop("dimensions", None)
                quality = self._range_evidence_with_session(
                    session,
                    series_id=item.series_id,
                    start=item.start,
                    end=item.end,
                    as_of_commit_seq=watermark,
                    include_source_identity=True,
                )
                for range_row in quality:
                    for raw_ref in (range_row.get("evidence") or {}).get("archives", []):
                        archive_refs[str(raw_ref["manifest_id"])] = {
                            key: str(raw_ref[key]) for key in (
                                "object_sha256", "content_fingerprint", "object_key", "object_uri"
                            )
                        }
                canonical_trade_history = fact_type in {MARKET_TRADE_FACT_TYPE, TRADE_FLOW_FACT_TYPE} and all(
                    isinstance(record, CanonicalFactRecord) for record in records)
                trade_records = records
                if canonical_trade_history:
                    from market_data.canonical_adapters import decode_market_trade_record, decode_trade_flow_record
                    from .fact_flow_admission import collect_trade_history_archive_refs
                    decoder = decode_market_trade_record if fact_type == MARKET_TRADE_FACT_TYPE else decode_trade_flow_record
                    trade_records = [decoder(record) for record in records]
                    # Identity remains the full canonical history. Typed views
                    # are only for unchanged source/quality presentation fields.
                    archive_refs.update(collect_trade_history_archive_refs(session, rows=canonical_rows,
                        object_store=canonical_fact_storage_repository.object_store_factory()))
                if fact_type == MARKET_TRADE_FACT_TYPE:
                    raw_record_ids = sorted(
                        {record.fact.raw_record_id for record in trade_records}
                    )
                    archive_rows = [] if canonical_trade_history else session.execute(
                        text(
                            """
                            SELECT mappings.raw_record_id,
                                   manifests.id AS manifest_id,
                                   manifests.object_sha256, manifests.content_fingerprint,
                                   manifests.object_key, manifests.object_uri
                            FROM market.raw_archive_record_mappings AS mappings
                            JOIN market.raw_archive_manifests AS manifests
                              ON manifests.id = mappings.manifest_id
                            WHERE mappings.raw_record_id = ANY(:raw_record_ids)
                            """
                        ),
                        {"raw_record_ids": raw_record_ids},
                    ).mappings().all()
                    mapped_ids = {str(row["raw_record_id"]) for row in archive_rows}
                    if not canonical_trade_history and mapped_ids != set(raw_record_ids):
                        raise RuntimeError(
                            "market_dataset_archive_incomplete: one or more trades lack an acknowledged raw mapping"
                        )
                    for row in archive_rows:
                        archive_refs[str(row["manifest_id"])] = {
                            "object_sha256": str(row["object_sha256"]),
                            "content_fingerprint": str(row["content_fingerprint"]),
                            "object_key": str(row["object_key"]),
                            "object_uri": str(row["object_uri"]),
                        }
                    quality = [
                        *quality,
                        *[
                            {
                                "classification": (
                                    "covered_trade"
                                    if record.fact.coverage_interval_id
                                    else "uncovered_snapshot_delivery"
                                ),
                                "provider_product_id": record.fact.provider_product_id,
                                "provider_trade_id": record.fact.provider_trade_id,
                                "raw_record_id": record.fact.raw_record_id,
                                "coverage_interval_id": record.fact.coverage_interval_id,
                            }
                            for record in trade_records
                        ],
                    ]
                elif fact_type == TRADE_FLOW_FACT_TYPE and not canonical_trade_history:
                    if any(
                        not row.fact.archive_complete
                        or not row.fact.canonicalization_complete
                        for row in records
                    ):
                        raise RuntimeError(
                            "market_dataset_archive_incomplete: trade-flow evidence is not archive and canonicalization complete"
                        )
                    coverage_ids = sorted(
                        {
                            str(record.fact.coverage_interval_id)
                            for record in records
                            if record.fact.coverage_interval_id
                        }
                    )
                    if not coverage_ids:
                        raise RuntimeError(
                            "market_dataset_archive_incomplete: trade-flow evidence lacks coverage identity"
                        )
                    archive_rows = session.execute(
                        text(
                            """
                            SELECT DISTINCT manifests.id AS manifest_id,
                                   manifests.object_sha256, manifests.content_fingerprint,
                                   manifests.object_key, manifests.object_uri
                            FROM market.stream_coverage_interval_versions AS coverage
                            JOIN market.raw_archive_manifests AS manifests
                              ON manifests.definition_id = coverage.definition_id
                             AND manifests.session_id = coverage.session_id
                            WHERE coverage.interval_id = ANY(:coverage_ids)
                            """
                        ),
                        {"coverage_ids": coverage_ids},
                    ).mappings().all()
                    if not archive_rows:
                        raise RuntimeError(
                            "market_dataset_archive_incomplete: trade-flow coverage has no acknowledged archive"
                        )
                    for row in archive_rows:
                        archive_refs[str(row["manifest_id"])] = {
                            "object_sha256": str(row["object_sha256"]),
                            "content_fingerprint": str(row["content_fingerprint"]),
                            "object_key": str(row["object_key"]),
                            "object_uri": str(row["object_uri"]),
                        }
                if records and all(
                    isinstance(record, TypedFeatureRecord) for record in records
                ):
                    archive_refs.update(_collect_typed_archive_refs(session, records=records))
                elif records and all(
                    isinstance(record, CanonicalFactRecord) for record in records
                ) and fact_type in {"market.bbo", "market.depth_observation"}:
                    archive_refs.update(
                        _collect_canonical_book_archive_refs(
                            session,
                            series_id=item.series_id,
                            fact_type=fact_type,
                            start=item.start,
                            end=item.end,
                            as_of_commit_seq=watermark,
                            expected_record_count=len(records),
                            records=records,
                        )
                    )
                elif records and all(
                    isinstance(record, CanonicalFactRecord) for record in records
                ) and fact_type == "market.trade_flow_feature":
                    from .fact_flow_feature_admission import collect_flow_feature_history_archive_refs
                    archive_refs.update(collect_flow_feature_history_archive_refs(session, rows=canonical_rows,
                        object_store=canonical_fact_storage_repository.object_store_factory()))
                elif records and all(
                    isinstance(record, CanonicalFactRecord) for record in records
                ) and fact_type == "market.market_response":
                    from .fact_response_admission import collect_response_history_archive_refs
                    archive_refs.update(collect_response_history_archive_refs(session, rows=canonical_rows,
                        object_store=canonical_fact_storage_repository.object_store_factory()))
                elif records and all(
                    isinstance(record, CanonicalFactRecord) for record in records
                ) and fact_type == "market.futures_spot_relationship":
                    # Dataset identity uses every canonical revision. Decode
                    # all of those same roots only for the existing typed raw
                    # lineage traversal; never replace them with latest state.
                    from market_data.canonical_adapters import decode_basis_feature_record
                    archive_refs.update(_collect_typed_archive_refs(
                        session, records=[decode_basis_feature_record(record) for record in records],
                    ))
                if fact_type == MARKET_TRADE_FACT_TYPE:
                    source_ids = sorted({record.source_id for record in records})
                    source_rows = session.execute(
                        text(
                            """
                            SELECT id, identity_key, provider, venue,
                                   source_kind, adapter_version
                            FROM market.sources
                            WHERE id = ANY(:source_ids)
                            """
                        ),
                        {"source_ids": source_ids},
                    ).mappings().all()
                    source_by_id = {int(row["id"]): row for row in source_rows}
                    if set(source_by_id) != set(source_ids):
                        raise RuntimeError(
                            "market_dataset_provenance_incomplete: trade source is missing"
                        )
                    source_counts = Counter(
                        str(source_by_id[record.source_id]["identity_key"])
                        for record in records
                    )
                    source_details = {
                        str(row["identity_key"]): {
                            "provider": str(row["provider"]),
                            "venue": str(row["venue"]),
                            "source_kind": str(row["source_kind"]),
                            "adapter_version": str(row["adapter_version"]),
                        }
                        for row in source_rows
                    }
                elif fact_type == TRADE_FLOW_FACT_TYPE and not canonical_trade_history:
                    source_key = "derived:market.trade_flow.v1"
                    source_counts = Counter({source_key: len(records)})
                    source_details = {
                        source_key: {
                            "provider": "QUANT_TRAD",
                            "venue": "",
                            "source_kind": "causal_derivation",
                            "adapter_version": "market.trade_flow.v1",
                        }
                    }
                elif records and all(
                    isinstance(record, TypedFeatureRecord) for record in records
                ):
                    source_key = f"derived:{fact_type}:{identity['contract_version']}"
                    source_counts = Counter({source_key: len(records)})
                    source_details = {
                        source_key: {
                            "provider": "QUANT_TRAD",
                            "venue": "",
                            "source_kind": "causal_derivation",
                            "adapter_version": str(identity["contract_version"]),
                        }
                    }
                else:
                    source_counts = Counter(
                        record.source_identity_key for record in records
                    )
                    source_details = {
                        record.source_identity_key: {
                            "provider": record.source.provider,
                            "venue": record.source.venue,
                            "source_kind": record.source.source_kind,
                            "adapter_version": record.source.adapter_version,
                        }
                        for record in records
                    }
                if fact_type == TRADE_FLOW_FACT_TYPE:
                    structure_quality = [
                        {
                            "classification": (
                                "complete"
                                if record.fact.aggregate_complete
                                else "incomplete_trade_coverage"
                            ),
                            "bucket_start": _iso(record.fact.bucket_start),
                            "archive_complete": record.fact.archive_complete,
                            "canonicalization_complete": record.fact.canonicalization_complete,
                            "coverage_interval_id": record.fact.coverage_interval_id,
                            "coverage_revision": record.fact.coverage_revision,
                        }
                        for record in trade_records
                    ]
                    quality = [*quality, *structure_quality]
                if records and all(
                    isinstance(record, TypedFeatureRecord) for record in records
                ):
                    quality = [
                        *quality,
                        *[
                            {
                                "classification": str(
                                    record.quality.get("classification") or "valid"
                                ),
                                "fact_time": _iso(record_effective_time(record)),
                                "known_at": _iso(record.fact.known_at),
                                "material_hash": record.fact.material_hash,
                                "valid": record.quality.get("valid", True),
                                "reason": record.quality.get("reason"),
                            }
                            for record in records
                        ],
                    ]
                classifications = Counter(
                    str(entry["classification"]) for entry in quality
                )
                manifest_series.append(
                    {
                        "series_id": item.series_id,
                        "range_start": _iso(item.start),
                        "range_end": _iso(item.end),
                        "max_commit_seq": series_watermark,
                        "row_count": len(records),
                        "material_hash": _build_material_hash(
                            fact_type=fact_type,
                            series_identity=series_identity,
                            records=records,
                        ),
                        "provenance_hash": (
                            build_canonical_fact_provenance_hash(records)
                            if records
                            and all(
                                isinstance(record, CanonicalFactRecord)
                                for record in records
                            )
                            else build_provenance_hash(records)
                        ),
                        "source_summary": {
                            "commit_selection": "per_series_committed.v1",
                            "counts": dict(sorted(source_counts.items())),
                            "sources": {key: source_details[key] for key in sorted(source_details)},
                            **(
                                {
                                    "record_selection": _ALL_CANONICAL_REVISIONS_SELECTION
                                }
                                if _preserves_canonical_revision_history(
                                    str(identity["contract_version"])
                                )
                                else {}
                            ),
                        },
                        "quality_hash": build_quality_hash(quality),
                        "quality_summary": {
                            "evidence_count": len(quality),
                            "classifications": dict(sorted(classifications.items())),
                        },
                        "quality_evidence": [dict(row) for row in quality],
                        **(
                            {
                                "payload_schemas": [
                                    {
                                        "schema_id": schema_id,
                                        "contract_hash": next(
                                            record.fact.payload_contract_hash
                                            for record in records
                                            if record.fact.payload_schema_id
                                            == schema_id
                                        ),
                                    }
                                    for schema_id in sorted(
                                        {
                                            record.fact.payload_schema_id
                                            for record in records
                                        }
                                    )
                                ]
                            }
                            if records
                            and all(
                                isinstance(record, CanonicalFactRecord)
                                for record in records
                            )
                            else {}
                        ),
                    }
                )
                if fact_type.startswith("market.normalized."):
                    from market_data.canonical_adapters import decode_normalized_feature_record
                    from .fact_normalization_admission import collect_normalized_history_archive_refs_deferred
                    typed_records = [
                        decode_normalized_feature_record(record) if isinstance(record, CanonicalFactRecord) else record
                        for record in records
                    ]
                    if any(not isinstance(record, TypedFeatureRecord) for record in typed_records):
                        raise RuntimeError("market_dataset_normalization_invalid: typed or canonical normalized records required")
                    if all(isinstance(record, CanonicalFactRecord) for record in records):
                        archive_refs.update(collect_normalized_history_archive_refs_deferred(
                            session, rows=canonical_rows,
                            object_store_factory=canonical_fact_storage_repository.object_store_factory,
                        ))
                    spec_ids = {record.fact.spec_id for record in typed_records}
                    if len(spec_ids) != 1:
                        raise RuntimeError(
                            "market_dataset_normalization_invalid: one typed spec per output series required"
                        )
                    source_series_ids = sorted(
                        {
                            int(source_series_id)
                            for record in typed_records
                            for source_series_id in record.fact.source_series_ids
                        }
                    )
                    if len(source_series_ids) != 1:
                        raise RuntimeError(
                            "market_dataset_normalization_invalid: v1 requires one frozen source series"
                        )
                    entry = manifest_series[-1]
                    normalization_refs.append(
                        {
                            "spec_id": next(iter(spec_ids)),
                            "output_series_id": item.series_id,
                            "range_start": _iso(item.start),
                            "range_end": _iso(item.end),
                            "input_range_start": _iso(
                                min(record.fact.input_start for record in typed_records)
                            ),
                            "input_range_end": _iso(
                                max(record.fact.input_end for record in typed_records)
                            ),
                            "input_count": 0,
                            "input_watermark": max(
                                record.fact.input_watermark
                                for record in typed_records
                            ),
                            "source_series_ids": source_series_ids,
                            "input_fingerprint": _stable_hash(
                                {
                                    "schema_version": "market.dataset_normalization_input.v1",
                                    "facts": [
                                        {
                                            "effective_at": _iso(record.fact.effective_at),
                                            "input_fingerprint": record.fact.input_fingerprint,
                                        }
                                        for record in typed_records
                                    ],
                                }
                            ),
                            "source_dataset_fingerprints": {},
                            "material_hash": entry["material_hash"],
                            "provenance_hash": entry["provenance_hash"],
                            "quality_hash": entry["quality_hash"],
                            "storage_kind": "database_snapshot",
                            "frozen_object_uri": None,
                            "frozen_object_sha256": None,
                            "row_count": len(typed_records),
                        }
                    )
            for reference in normalization_refs:
                source_fingerprints: dict[str, str] = {}
                source_row_count = 0
                for source_series_id in reference["source_series_ids"]:
                    candidates = [
                        entry
                        for entry in manifest_series
                        if int(entry["series_id"]) == int(source_series_id)
                        and str(entry["range_start"])
                        <= str(reference["input_range_start"])
                        and str(entry["range_end"])
                        > str(reference["input_range_end"])
                    ]
                    if not candidates:
                        raise RuntimeError(
                            "market_dataset_normalization_source_missing: "
                            f"output_series_id={reference['output_series_id']} "
                            f"source_series_id={source_series_id} "
                            f"required_start={reference['input_range_start']} "
                            f"required_end={reference['input_range_end']}"
                        )
                    source_entry = min(
                        candidates,
                        key=lambda entry: (
                            str(entry["range_end"]),
                            str(entry["range_start"]),
                        ),
                    )
                    source_fingerprints[str(source_series_id)] = str(
                        source_entry["material_hash"]
                    )
                    source_row_count += int(source_entry["row_count"])
                reference["source_dataset_fingerprints"] = source_fingerprints
                reference["input_count"] = source_row_count
            _verify_local_archive_objects(archive_refs)
            dataset_hash = build_dataset_identity_hash(
                dataset_series_identity_payload(entry)
                for entry in manifest_series
            )
            dataset_id = f"mds_{dataset_hash[:32]}"
            inserted_dataset_id = session.execute(
                text(
                    """
                    INSERT INTO market.datasets (
                        id, dataset_hash, name, purpose, max_commit_seq,
                        created_by, metadata
                    ) VALUES (
                        :id, :dataset_hash, :name, :purpose, :max_commit_seq,
                        :created_by, CAST(:metadata AS jsonb)
                    )
                    ON CONFLICT (dataset_hash) DO NOTHING
                    RETURNING id
                    """
                ),
                {
                    "id": dataset_id,
                    "dataset_hash": dataset_hash,
                    "name": str(name).strip() if name else None,
                    "purpose": purpose,
                    "max_commit_seq": watermark,
                    "created_by": str(created_by).strip() if created_by else None,
                    "metadata": _json_text(metadata),
                },
            ).scalar_one_or_none()
            reused_existing = inserted_dataset_id is None
            for entry in manifest_series:
                session.execute(
                    text(
                        """
                        INSERT INTO market.dataset_series (
                            dataset_id, series_id, range_start, range_end,
                            max_commit_seq, row_count, material_hash,
                            provenance_hash, source_summary, quality_hash,
                            quality_summary, quality_evidence, payload_schemas
                        ) VALUES (
                            :dataset_id, :series_id, :range_start, :range_end,
                            :max_commit_seq, :row_count, :material_hash,
                            :provenance_hash, CAST(:source_summary AS jsonb),
                            :quality_hash, CAST(:quality_summary AS jsonb),
                            CAST(:quality_evidence AS jsonb),
                            CAST(:payload_schemas AS jsonb)
                        )
                        ON CONFLICT DO NOTHING
                        """
                    ),
                    {
                        **entry,
                        "dataset_id": dataset_id,
                        "source_summary": _json_text(entry["source_summary"]),
                        "quality_summary": _json_text(entry["quality_summary"]),
                        "quality_evidence": _json_mapping_array_text(
                            entry["quality_evidence"]
                        ),
                        "payload_schemas": _json_mapping_array_text(
                            entry.get("payload_schemas") or ()
                        ),
                    },
                )
            for manifest_id, archive_ref in sorted(archive_refs.items()):
                session.execute(
                    text(
                        """
                        INSERT INTO market.dataset_archive_refs (
                            dataset_id, raw_archive_manifest_id, inclusion_role,
                            object_sha256, content_fingerprint
                        ) VALUES (
                            :dataset_id, :manifest_id, 'source_evidence',
                            :object_sha256, :content_fingerprint
                        )
                        ON CONFLICT DO NOTHING
                        """
                    ),
                    {
                        "dataset_id": dataset_id,
                        "manifest_id": manifest_id,
                        **archive_ref,
                    },
                )
            for reference in normalization_refs:
                session.execute(
                    text(
                        """
                        INSERT INTO market.dataset_normalization_refs (
                            dataset_id, spec_id, output_series_id,
                            range_start, range_end, input_range_start,
                            input_range_end, input_count, input_watermark,
                            source_series_ids, input_fingerprint,
                            source_dataset_fingerprints, material_hash, provenance_hash,
                            quality_hash, storage_kind, frozen_object_uri,
                            frozen_object_sha256, row_count
                        ) VALUES (
                            :dataset_id, :spec_id, :output_series_id,
                            :range_start, :range_end, :input_range_start,
                            :input_range_end, :input_count, :input_watermark,
                            CAST(:source_series_ids AS jsonb), :input_fingerprint,
                            CAST(:source_dataset_fingerprints AS jsonb),
                            :material_hash, :provenance_hash,
                            :quality_hash, :storage_kind, :frozen_object_uri,
                            :frozen_object_sha256, :row_count
                        )
                        ON CONFLICT DO NOTHING
                        """
                    ),
                    {
                        "dataset_id": dataset_id,
                        **reference,
                        "source_series_ids": json.dumps(reference["source_series_ids"]),
                        "source_dataset_fingerprints": json.dumps(
                            reference["source_dataset_fingerprints"],
                            sort_keys=True,
                        ),
                    },
                )
        # Content-identical material may resolve to an already persisted dataset
        # whose immutable read watermark predates unrelated later commits. Always
        # return that canonical stored manifest instead of a transient manifest
        # carrying the current database-global watermark.
        return replace(
            self.get_dataset(dataset_id),
            reused_existing=reused_existing,
        )

    def read_dataset_series(
        self,
        *,
        dataset_id: str,
        series_id: int,
        known_at_lte: Optional[datetime] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
        causal_at_interval_close: bool = False,
    ) -> list[MarketDataRecord]:
        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            entry = session.execute(
                text(
                    """
                    SELECT dataset_series.range_start, dataset_series.range_end,
                           dataset_series.max_commit_seq, series.fact_type,
                           series.timeframe_seconds, series.contract_version
                    FROM market.dataset_series AS dataset_series
                    JOIN market.series AS series ON series.id = dataset_series.series_id
                    WHERE dataset_series.dataset_id = :dataset_id
                      AND dataset_series.series_id = :series_id
                    """
                ),
                {"dataset_id": str(dataset_id), "series_id": int(series_id)},
            ).mappings().first()
            if entry is None:
                raise ValueError(
                    "market_dataset_series_unknown: "
                    f"dataset_id={dataset_id} series_id={series_id}"
                )
            requested = DatasetSeriesRequest(
                series_id=int(series_id),
                start=start or entry["range_start"],
                end=end or entry["range_end"],
            )
            if requested.start < entry["range_start"] or requested.end > entry["range_end"]:
                raise ValueError(
                    "market_dataset_range_expansion_forbidden: requested range is outside "
                    f"dataset_id={dataset_id} series_id={series_id} frozen bounds"
                )
            fact_type = str(entry["fact_type"])
            contract = get_fact_contract(fact_type)
            if fact_type in {
                CANDLE_FACT_TYPE,
                OPEN_INTEREST_FACT_TYPE,
                FUNDING_RATE_FACT_TYPE,
            } or contract.uses_exact_numeric_storage:
                preserve_revisions = contract.uses_exact_numeric_storage or _preserves_canonical_revision_history(
                    str(entry["contract_version"])
                )
                rows = self._read_canonical_rows_with_session(
                    session,
                    series_id=int(series_id),
                    start=requested.start,
                    end=requested.end,
                    as_of_commit_seq=int(entry["max_commit_seq"]),
                    known_at_lte=known_at_lte,
                    latest_only=not preserve_revisions,
                    include_invalidated=preserve_revisions,
                    source_identity_keys=source_identity_keys,
                    causal_at_interval_close=(
                        causal_at_interval_close and fact_type == CANDLE_FACT_TYPE
                    ),
                )
                if str(entry.get("contract_version") or "") in _TYPED_RECORD_DECODER_PAYLOAD_SCHEMAS:
                    return _decode_core_canonical_rows(fact_type, rows)
                return [_canonical_row_to_record(row) for row in rows]
            return self.read_series_records(
                series_id=int(series_id),
                start=requested.start,
                end=requested.end,
                as_of_commit_seq=int(entry["max_commit_seq"]),
                known_at_lte=known_at_lte,
                source_identity_keys=source_identity_keys,
            )

    def read_dataset_fact_revisions(
        self,
        *,
        dataset_id: str,
        series_id: int,
        known_at_lte: Optional[datetime] = None,
        start: Optional[datetime] = None,
        end: Optional[datetime] = None,
        source_identity_keys: Sequence[str] = (),
    ) -> list[CanonicalFactRecord]:
        """Read only revision history explicitly bound into Dataset identity."""

        with market_storage_lifecycle_repository.dataset_snapshot_session(database=db) as session:
            entry = session.execute(
                text(
                    """
                    SELECT dataset_series.range_start, dataset_series.range_end,
                           dataset_series.max_commit_seq,
                           dataset_series.source_summary,
                           series.fact_type, series.contract_version
                    FROM market.dataset_series AS dataset_series
                    JOIN market.series AS series ON series.id = dataset_series.series_id
                    WHERE dataset_series.dataset_id = :dataset_id
                      AND dataset_series.series_id = :series_id
                    """
                ),
                {"dataset_id": str(dataset_id), "series_id": int(series_id)},
            ).mappings().first()
            if entry is None:
                raise ValueError(
                    "market_dataset_series_unknown: "
                    f"dataset_id={dataset_id} series_id={series_id}"
                )
            requested = DatasetSeriesRequest(
                series_id=int(series_id),
                start=start or entry["range_start"],
                end=end or entry["range_end"],
            )
            if (
                requested.start < entry["range_start"]
                or requested.end > entry["range_end"]
            ):
                raise ValueError(
                    "market_dataset_range_expansion_forbidden: requested range is outside "
                    f"dataset_id={dataset_id} series_id={series_id} frozen bounds"
                )
            selection = str(
                dict(entry.get("source_summary") or {}).get("record_selection")
                or ""
            )
            if (
                selection != _ALL_CANONICAL_REVISIONS_SELECTION
                or not _preserves_canonical_revision_history(
                    str(entry["contract_version"])
                )
            ):
                raise RuntimeError(
                    "market_dataset_revision_history_unpinned: re-freeze Dataset "
                    f"dataset_id={dataset_id} series_id={series_id}"
                )
            rows = self._read_canonical_rows_with_session(
                session,
                series_id=int(series_id),
                start=requested.start,
                end=requested.end,
                as_of_commit_seq=int(entry["max_commit_seq"]),
                known_at_lte=known_at_lte,
                latest_only=False,
                include_invalidated=True,
                source_identity_keys=source_identity_keys,
            )
        return [_canonical_row_to_record(row) for row in rows]


market_data_repo = PostgresMarketDataRepository()


__all__ = ["PostgresMarketDataRepository", "market_data_repo"]
