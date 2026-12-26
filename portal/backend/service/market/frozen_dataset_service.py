"""Application service for exact Strategy-independent frozen Dataset bindings."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import datetime, timedelta, timezone
from decimal import Context, Decimal, localcontext
from typing import Any

from core.execution_control import execution_checkpoint, consume_execution_resource

from market_data.book_calculation import BOOK_CALCULATION, BookResponseRequest, book_input_range, calculate_book_window
from market_data.market_state import MarketStateValuationContract
from market_data.range_evidence import is_complete_range_evidence, utc
from market_data.contracts import (
    CANDLE_FACT_TYPE,
    DATASET_IDENTITY_HASH_VERSION,
    DatasetSeriesRequest,
    build_dataset_identity_hash,
    dataset_series_identity_payload,
)
from market_data.acquisition_coverage import (
    missing_recorded_coverage,
    normalize_acquisition_coverage,
)
from market_data.fact_registry import get_fact_contract
from market_data.frozen import (
    build_frozen_market_data_read_binding,
    frozen_subject_snapshot_hash,
    semantic_hash,
)
from market_data.store import MarketDataStore

from ..storage.repos.market_data import market_data_repo
from . import instrument_service
from .backtest_dataset_service import (
    validate_frozen_dataset_series,
)


# Preserve the former module-level projection name while core owns semantics.
dataset_manifest_hash_payload = dataset_series_identity_payload


def _utc(value: Any, *, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        raw = str(value or "").strip()
        if not raw:
            raise ValueError(f"frozen_dataset_binding_invalid: {field} is required")
        if raw.endswith("Z"):
            raw = f"{raw[:-1]}+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
        except ValueError as exc:
            raise ValueError(
                f"frozen_dataset_binding_invalid: {field} must be ISO-8601"
            ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def _series_matches(entry: Mapping[str, Any], requirement: Mapping[str, Any]) -> bool:
    contract = get_fact_contract(str(requirement.get("fact_type") or ""))
    dimensions = contract.normalize_dimensions(requirement.get("dimensions"))
    return (
        str(entry.get("instrument_id") or "")
        == str(requirement.get("instrument_id") or "")
        and str(entry.get("fact_type") or "").strip().lower()
        == str(requirement.get("fact_type") or "").strip().lower()
        and str(entry.get("contract_version") or "")
        == str(requirement.get("contract_version") or "")
        and (
            int(entry["timeframe_seconds"])
            if entry.get("timeframe_seconds") is not None
            else None
        )
        == (
            int(requirement["timeframe_seconds"])
            if requirement.get("timeframe_seconds") is not None
            else None
        )
        and dict(entry.get("dimensions") or {}) == dimensions
    )


def _listed_series(entry: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize repository and test-double series identity projections."""

    normalized = dict(entry)
    raw_id = normalized.get("series_id") or normalized.get("id")
    if raw_id in (None, ""):
        raise ValueError(
            "frozen_dataset_preparation_invalid: listed series has no identity"
        )
    normalized["series_id"] = int(raw_id)
    return normalized


def _source_matches(details: Mapping[str, Any], expected: Mapping[str, Any]) -> bool:
    for field, expected_value in expected.items():
        if field in {"mode", "series_id", "source_identity_key", "source_identity_keys"}:
            continue
        actual = details.get(field)
        if str(actual or "").strip().lower() != str(expected_value or "").strip().lower():
            return False
    return True


def _record_source(record: Any) -> tuple[str, dict[str, Any]]:
    source = getattr(record, "source", None)
    key = str(
        getattr(record, "source_identity_key", None)
        or getattr(source, "identity_key", None)
        or ""
    ).strip()
    if not key:
        return "", {}
    return key, {
        "provider": str(getattr(source, "provider", "") or ""),
        "venue": str(getattr(source, "venue", "") or ""),
        "source_kind": str(getattr(source, "source_kind", "") or ""),
        "adapter_version": str(getattr(source, "adapter_version", "") or ""),
    }


def read_requirement_records(store: MarketDataStore, *, fact_type: str, **selection) -> list[Any]:
    """Retain canonical identity/clocks for native legacy-decoded families.

    Their typed read API intentionally projects away SourceIdentity. Admission
    and preparation need the original canonical envelope, using the same source,
    watermark and time predicates rather than reconstructing provenance.
    """
    reader = store.read_facts if fact_type in {"market.trade", "market.trade_flow"} else store.read_series_records
    return list(reader(**selection))


def matching_source_identity_keys(
    records: Sequence[Any], policy: Mapping[str, Any]
) -> list[str]:
    sources: dict[str, dict[str, Any]] = {}
    for record in records:
        key, details = _record_source(record)
        if key:
            sources[key] = details
    return matching_source_keys(sources, policy)


def matching_source_keys(
    sources: Mapping[str, Mapping[str, Any]], policy: Mapping[str, Any]
) -> list[str]:
    """Apply the same source policy to record or selected-header summaries."""
    available = sorted(sources)
    mode = str(policy.get("mode") or "").strip().lower()
    if mode == "exact":
        expected_key = str(policy.get("source_identity_key") or "").strip()
        if expected_key:
            selected = [expected_key] if expected_key in sources else []
        else:
            raw_binding = policy.get("provider_binding")
            if raw_binding is not None and not isinstance(raw_binding, Mapping):
                raise ValueError(
                    "frozen_dataset_preparation_invalid: provider_binding must be an object"
                )
            binding = dict(raw_binding or {})
            selected = [
                key
                for key in available
                if _source_matches(sources[key], binding)
            ]
            if not binding and len(available) == 1:
                selected = available
        return selected if len(selected) == 1 else []
    if mode == "allowlist":
        allowed = {
            str(value).strip()
            for value in policy.get("source_identity_keys") or []
            if str(value).strip()
        }
        return sorted(set(available).intersection(allowed))
    raise ValueError(
        "frozen_dataset_preparation_invalid: source policy must be exact or allowlist"
    )


def candle_selection_times(selection: Mapping[str, Any]) -> Iterator[datetime]:
    """Expand compact runs only for a consumer that needs individual intervals.

    The repository accounts projected rows/bytes; calendar expansion also uses
    the existing row/deadline budget, so a tiny summary cannot admit an unbounded
    in-memory calendar. These are observation timestamps, never synthetic Facts.
    """
    step = timedelta(seconds=int(selection["timeframe_seconds"]))
    if step <= timedelta(0):
        raise RuntimeError("candle_selection_timeframe_invalid")
    for span in selection["observation_intervals"]:
        first, last = span["first"], span["last"]
        if last < first or (last - first) % step:
            raise RuntimeError("candle_selection_interval_invalid")
        count = (last - first) // step + 1
        consume_execution_resource("input_rows", count)
        for index in range(count):
            if index % 512 == 0:
                execution_checkpoint()
            yield first + index * step


def _requested_source_identity_keys(policy: Mapping[str, Any]) -> tuple[str, ...]:
    mode = str(policy.get("mode") or "").strip().lower()
    if mode == "exact":
        key = str(policy.get("source_identity_key") or "").strip()
        return (key,) if key else ()
    if mode == "allowlist":
        return tuple(
            sorted(
                {
                    str(value).strip()
                    for value in policy.get("source_identity_keys") or []
                    if str(value).strip()
                }
            )
        )
    return ()


def project_frozen_dataset(dataset: Any) -> dict[str, Any]:
    """Return the canonical immutable Dataset identity projection."""

    return {
        "schema_version": "market_dataset.v1",
        "contract_version": dataset.contract_version,
        "name": dataset.name,
        "purpose": dataset.purpose,
        "metadata": dict(dataset.metadata),
        "dataset_id": dataset.dataset_id,
        "dataset_hash": dataset.dataset_hash,
        "max_commit_seq": dataset.max_commit_seq,
        "reused_existing": bool(getattr(dataset, "reused_existing", False)),
        "series": [dict(row) for row in dataset.series],
    }


def _resolve_source_binding(
    entry: Mapping[str, Any], policy: Mapping[str, Any]
) -> dict[str, Any]:
    mode = str(policy.get("mode") or "").strip().lower()
    if mode not in {"exact", "allowlist"}:
        raise ValueError(
            "frozen_dataset_binding_invalid: evidence source policy must be exact or allowlist"
        )
    sources = dict((entry.get("source_summary") or {}).get("sources") or {})
    available = sorted(str(key) for key in sources)
    if not available:
        raise ValueError(
            "frozen_dataset_binding_invalid: frozen series has no provider provenance"
        )
    if mode == "exact":
        expected_key = str(policy.get("source_identity_key") or "").strip()
        if expected_key:
            selected = [expected_key] if expected_key in sources else []
        else:
            provider_binding = policy.get("provider_binding")
            if provider_binding is not None and not isinstance(provider_binding, Mapping):
                raise ValueError(
                    "frozen_dataset_binding_invalid: provider_binding must be an object"
                )
            constraints = dict(provider_binding or {})
            selected = [
                key
                for key in available
                if _source_matches(dict(sources[key] or {}), constraints)
            ]
            if not constraints and len(available) == 1:
                selected = available
        if len(selected) != 1:
            raise ValueError(
                "frozen_dataset_binding_invalid: exact source policy did not resolve one provider binding"
            )
    else:
        allowed = sorted(
            {
                str(value).strip()
                for value in policy.get("source_identity_keys") or []
                if str(value).strip()
            }
        )
        if not allowed:
            raise ValueError(
                "frozen_dataset_binding_invalid: allowlist source policy is empty"
            )
        selected = sorted(set(available).intersection(allowed))
        if not selected:
            raise ValueError(
                "frozen_dataset_binding_invalid: no allowlisted source exists in Dataset"
            )
    return {
        "schema_version": "market_data_source_binding.v1",
        "mode": mode,
        "series_id": int(entry["series_id"]),
        "resolved_source_identity_keys": selected,
        "sources": {key: dict(sources[key] or {}) for key in selected},
        "selection_rule": "latest_known_then_commit_seq_then_source_identity.v1",
    }


def prepare_book_calculation(
    *,
    market_structure,
    definition_id: str,
    session_id: str,
    series_id: int,
    start: datetime,
    end: datetime,
    cutoff: datetime,
    as_of_commit_seq: int,
    contract: MarketStateValuationContract,
    bands_bps: tuple[int, ...],
    calculation: str,
    storage_root=None,
    response: BookResponseRequest | None = None,
    store: MarketDataStore = market_data_repo,
) -> dict[str, Any]:
    """Build provider-free research evidence for explicit retention by a consumer.

    The resulting values are computed now. Only the recorded inputs have
    historical knowledge times. Never return these as a recorded Dataset.
    """
    if calculation != BOOK_CALCULATION or utc(cutoff) > datetime.now(timezone.utc):
        raise ValueError("book_calculation_invalid: unsupported calculation or future cutoff")
    first, stop = book_input_range(start, end, response)
    source = {"definition_id": definition_id, "session_id": session_id, "window": {
        "start": first, "end": stop,
        "cutoff": utc(cutoff), "commit": as_of_commit_seq,
    }}
    if storage_root is not None:
        source["storage_root"] = storage_root
    # Keep the historical arithmetic independent of ambient consumer precision.
    with localcontext(Context(prec=28)):
        values = calculate_book_window(
            market_structure.certified_book_spans(**source),
            definition_id=definition_id, session_id=session_id, series_id=series_id,
            start=start, end=end, cutoff=cutoff, as_of_commit_seq=as_of_commit_seq,
            contract=contract, bands_bps=bands_bps, response=response, store=store,
        )
    computed_at = _iso(datetime.now(timezone.utc))
    encoded = json.dumps(values, default=_book_scalar, allow_nan=False, separators=(",", ":"))
    consume_execution_resource("input_rows", len(values["samples"]))
    if len(encoded) > 64 * 1024**2:
        raise ValueError("book_calculation_limit: reduce selected range")
    material = json.loads(encoded)
    binding = {
        "computed_at": computed_at, "provider_access": "disabled",
        "recorded_delivery": False, "calculation_hash": semantic_hash(material),
    }
    return {"binding": {**binding, "calculation": material}, "binding_hash": semantic_hash(binding)}


def _book_scalar(value):
    if isinstance(value, Decimal) and value.is_finite():
        return format(value, "f")
    if isinstance(value, datetime):
        return _iso(value)
    raise ValueError(f"book_calculation_invalid: unexpected {type(value).__name__}")


def read_frozen_book_calculation(
    binding: Mapping[str, Any], *, expected_binding_hash: str
) -> Mapping[str, Any]:
    """Reopen retained values against an independently pinned digest, without recomputing."""
    header = {key: value for key, value in binding.items() if key != "calculation"}
    if (semantic_hash(header) != expected_binding_hash
            or binding.get("recorded_delivery") is not False
            or binding.get("provider_access") != "disabled"):
        raise ValueError("book_calculation_invalid: frozen binding mismatch")
    material = binding["calculation"]
    if (material["schema_version"] != BOOK_CALCULATION
            or semantic_hash(material) != binding["calculation_hash"]
            or utc(binding["computed_at"]) < utc(material["scope"]["known_at_lte"])):
        raise ValueError("book_calculation_invalid: frozen content mismatch")
    return material


def prepare_frozen_dataset_from_requirements(
    *,
    requirements: Sequence[Mapping[str, Any]],
    freeze: bool,
    name: str | None = None,
    purpose: str = "research",
    created_by: str | None = None,
    metadata: Mapping[str, Any] | None = None,
    store: MarketDataStore = market_data_repo,
    instrument_loader: Callable[[str], Mapping[str, Any]] = instrument_service.get_instrument_record,
) -> dict[str, Any]:
    """Resolve source-bound requirements and optionally freeze known reality.

    The operation performs no provider acquisition and makes no consumer
    readiness decision. Gaps are retained as Dataset evidence for consumers to
    interpret under their own versioned policies.
    """

    if not requirements:
        raise ValueError(
            "frozen_dataset_preparation_invalid: at least one requirement is required"
        )
    watermark = int(store.current_commit_seq())
    resolved: list[dict[str, Any]] = []
    unresolved: list[dict[str, Any]] = []
    aliases: set[str] = set()
    for raw in requirements:
        requirement = dict(raw)
        alias = str(requirement.get("alias") or "").strip()
        if not alias or alias in aliases:
            raise ValueError(
                "frozen_dataset_preparation_invalid: requirements need unique aliases"
            )
        aliases.add(alias)
        start = _utc(requirement.get("required_start"), field=f"{alias}.required_start")
        end = _utc(requirement.get("required_end"), field=f"{alias}.required_end")
        policy = dict(requirement.get("source_policy") or {})
        candidates = [
            _listed_series(row)
            for row in store.list_series_metadata(
                instrument_id=str(requirement.get("instrument_id") or "")
            )
            if _series_matches(row, requirement)
        ]
        requested_series_id = policy.get("series_id")
        if requested_series_id not in (None, ""):
            candidates = [
                row
                for row in candidates
                if int(row["series_id"]) == int(requested_series_id)
            ]
        matches: list[dict[str, Any]] = []
        for candidate in candidates:
            requested_source_keys = _requested_source_identity_keys(policy)
            selection_args = dict(
                series_id=int(candidate["series_id"]), start=start, end=end,
                as_of_commit_seq=watermark, source_identity_keys=requested_source_keys,
            )
            # Existing adapters without this read optimization retain their
            # canonical record path. A projection error never falls back.
            inspect_candles = (getattr(store, "inspect_candle_selection", None)
                if str(requirement.get("fact_type")) == CANDLE_FACT_TYPE else None)
            candle_selection = inspect_candles(**selection_args) if callable(inspect_candles) else None
            records = [] if candle_selection is not None else read_requirement_records(store, fact_type=str(requirement["fact_type"]), **selection_args)
            count = int(candle_selection["row_count"]) if candle_selection is not None else len(records)
            if not count:
                continue
            source_keys = (matching_source_keys(candle_selection["source_summary"]["sources"], policy)
                           if candle_selection is not None else matching_source_identity_keys(records, policy))
            if source_keys:
                selection_args["source_identity_keys"] = tuple(source_keys)
                if candle_selection is not None:
                    if tuple(source_keys) != requested_source_keys:
                        candle_selection = inspect_candles(**selection_args)
                    count = int(candle_selection["row_count"])
                    anchor = candle_selection["first_observation_at"]
                else:
                    source_bound_records = (records if tuple(source_keys) == requested_source_keys
                                            else read_requirement_records(store, fact_type=str(requirement["fact_type"]), **selection_args))
                    count = len(source_bound_records)
                    anchor = (min(record.fact.open_time for record in source_bound_records)
                              if count and str(requirement.get("fact_type")) == CANDLE_FACT_TYPE else None)
                if not count:
                    continue
                snapshot_bounds: dict[str, str] = {}
                if str(requirement.get("fact_type")) == CANDLE_FACT_TYPE:
                    step = timedelta(seconds=int(requirement["timeframe_seconds"]))
                    snapshot_start = start - ((start - anchor) % step)
                    snapshot_end = end + ((anchor - end) % step)
                    if snapshot_start != start or snapshot_end != end:
                        # Freeze whole source candles while retaining the exact
                        # consumer range. Strict Dataset validation stays intact.
                        snapshot_bounds = {
                            "snapshot_start": _iso(snapshot_start),
                            "snapshot_end": _iso(snapshot_end),
                        }
                matches.append(
                    {
                        **snapshot_bounds,
                        "series_id": int(candidate["series_id"]),
                        "series_identity_key": str(candidate.get("identity_key") or ""),
                        "required_start": _iso(start),
                        "required_end": _iso(end),
                        "resolved_source_identity_keys": source_keys,
                        "record_count_at_watermark": count,
                    }
                )
        if len(matches) != 1:
            unresolved.append(
                {
                    "alias": alias,
                    "reason": (
                        "series_or_source_missing"
                        if not matches
                        else "series_or_source_ambiguous"
                    ),
                    "candidate_series_ids": sorted(
                        int(row["series_id"]) for row in candidates
                    ),
                    "matching_series_ids": sorted(
                        int(row["series_id"]) for row in matches
                    ),
                    "source_policy": policy,
                }
            )
            continue
        resolved.append({"alias": alias, **matches[0]})

    base = {
        "schema_version": "frozen_dataset_preparation.v1",
        "status": "blocked" if unresolved else "ready_to_freeze",
        "provider_call_performed": False,
        "acquisition_performed": False,
        "as_of_commit_seq": watermark,
        "resolved_requirements": resolved,
        "unresolved_requirements": unresolved,
        "dataset": None,
        "binding": None,
    }
    if unresolved or not freeze:
        return base

    ranges_by_series: dict[int, tuple[datetime, datetime]] = {}
    for row in resolved:
        series_id = int(row["series_id"])
        start = _utc(row.get("snapshot_start", row["required_start"]), field="snapshot_start")
        end = _utc(row.get("snapshot_end", row["required_end"]), field="snapshot_end")
        current = ranges_by_series.get(series_id)
        ranges_by_series[series_id] = (
            min(start, current[0]) if current else start,
            max(end, current[1]) if current else end,
        )
    dataset = store.freeze_dataset(
        [
            DatasetSeriesRequest(series_id=series_id, start=start, end=end)
            for series_id, (start, end) in sorted(ranges_by_series.items())
        ],
        name=name,
        purpose=purpose,
        created_by=created_by,
        metadata={
            **dict(metadata or {}),
            "schema_version": "frozen_dataset_preparation_request.v1",
            "requirements": [dict(row) for row in requirements],
            "resolved_requirements": resolved,
            "planning_watermark": watermark,
            "provider_access": False,
        },
    )
    binding = resolve_frozen_dataset_read_binding(
        dataset_id=dataset.dataset_id,
        requirements=requirements,
        store=store,
        instrument_loader=instrument_loader,
    )
    return {
        **base,
        "status": "frozen",
        "dataset": project_frozen_dataset(dataset),
        "binding": binding,
    }


def resolve_frozen_dataset_read_binding(
    *,
    dataset_id: str,
    requirements: Sequence[Mapping[str, Any]],
    store: MarketDataStore = market_data_repo,
    instrument_loader: Callable[[str], Mapping[str, Any]] | None = None,
) -> dict[str, Any]:
    """Resolve and verify exact Dataset series without consumer readiness policy."""

    instrument_loader = instrument_loader or instrument_service.get_instrument_record
    normalized_id = str(dataset_id or "").strip()
    if not normalized_id:
        raise ValueError("frozen_dataset_binding_invalid: dataset_id is required")
    dataset = store.get_dataset(normalized_id)
    if dataset.contract_version != DATASET_IDENTITY_HASH_VERSION:
        raise ValueError("frozen_dataset_binding_invalid: unsupported Dataset contract")
    if dataset.dataset_id != f"mds_{dataset.dataset_hash[:32]}":
        raise RuntimeError("frozen_dataset_binding_invalid: Dataset identity disagreement")
    reconstructed_hash = build_dataset_identity_hash(
        [dataset_series_identity_payload(row) for row in dataset.series]
    )
    if reconstructed_hash != dataset.dataset_hash:
        raise RuntimeError("frozen_dataset_binding_invalid: Dataset manifest hash disagreement")

    verified_by_series: dict[int, dict[str, Any]] = {}
    selected_series: list[dict[str, Any]] = []
    recorded_gaps: list[dict[str, Any]] = []
    instrument_ids: set[str] = set()
    aliases: set[str] = set()
    for raw_requirement in requirements:
        requirement = dict(raw_requirement)
        alias = str(requirement.get("alias") or "").strip()
        if not alias or alias in aliases:
            raise ValueError(
                "frozen_dataset_binding_invalid: requirements need unique aliases"
            )
        aliases.add(alias)
        candidates = [
            dict(row) for row in dataset.series if _series_matches(row, requirement)
        ]
        policy = dict(requirement.get("source_policy") or {})
        requested_series_id = policy.get("series_id")
        if requested_series_id not in (None, ""):
            candidates = [
                row
                for row in candidates
                if int(row["series_id"]) == int(requested_series_id)
            ]
        if len(candidates) != 1:
            raise ValueError(
                "frozen_dataset_binding_invalid: requirement did not resolve one frozen series "
                f"alias={alias} matches={len(candidates)}"
            )
        entry = candidates[0]
        required_start = _utc(requirement.get("required_start"), field=f"{alias}.required_start")
        required_end = _utc(requirement.get("required_end"), field=f"{alias}.required_end")
        if (
            required_start < _utc(entry.get("range_start"), field="series.range_start")
            or required_end > _utc(entry.get("range_end"), field="series.range_end")
        ):
            raise ValueError(
                f"frozen_dataset_range_missing: alias={alias} required range is not frozen"
            )
        source_binding = _resolve_source_binding(entry, policy)
        series_id = int(entry["series_id"])
        if series_id not in verified_by_series:
            verified, _quality, _records = validate_frozen_dataset_series(
                store=store,
                entry={**entry, "dataset_id": dataset.dataset_id},
                allow_any_recorded_gap=True,
            )
            verified_by_series[series_id] = verified
        pinned_quality = [
            dict(row)
            for row in verified_by_series[series_id].get("quality_evidence") or []
        ]
        alias_quality = [
            row
            for row in pinned_quality
            if not is_complete_range_evidence(row)
            and row.get("start") is not None
            and row.get("end") is not None
            and _utc(row["end"], field="quality.end") > required_start
            and _utc(row["start"], field="quality.start") < required_end
        ]
        allowed_gap_sources = {
            str(value)
            for value in source_binding["resolved_source_identity_keys"]
        }
        alias_quality = [
            row
            for row in alias_quality
            if str(row.get("source_identity_key") or "").strip()
            in allowed_gap_sources
        ]
        acquisition_coverage: list[dict[str, Any]] = []
        fact_contract = get_fact_contract(str(entry["fact_type"]))
        if fact_contract.uses_exact_numeric_storage:
            acquisition_coverage = normalize_acquisition_coverage(
                store.list_source_acquisition_coverage(
                    series_id=series_id,
                    source_identity_keys=tuple(sorted(allowed_gap_sources)),
                    start=required_start,
                    end=required_end,
                    created_at_lte=getattr(dataset, "created_at", None),
                )
            )
            uncovered = missing_recorded_coverage(
                start=required_start,
                end=required_end,
                source_identity_keys=tuple(sorted(allowed_gap_sources)),
                coverage=acquisition_coverage,
                allow_partial=requirement.get("coverage_policy") == "recorded_partial",
            )
            if uncovered:
                raise ValueError(
                    "frozen_dataset_acquisition_coverage_missing: "
                    f"alias={alias} ranges={uncovered}"
                )
        selected = {
            **verified_by_series[series_id],
            "alias": alias,
            "source_binding": source_binding,
            "requirement": requirement,
            "quality_evidence": pinned_quality,
            "recorded_gaps": alias_quality,
            "acquisition_coverage": acquisition_coverage,
        }
        selected_series.append(selected)
        instrument_ids.add(str(entry["instrument_id"]))
        for quality in selected.get("recorded_gaps") or []:
            recorded_gaps.append(
                {
                    "alias": alias,
                    "series_id": series_id,
                    **dict(quality),
                }
            )

    subjects = []
    for instrument_id in sorted(instrument_ids):
        snapshot = dict(instrument_loader(instrument_id))
        subjects.append(
            {
                "instrument_id": instrument_id,
                "snapshot_hash": frozen_subject_snapshot_hash(snapshot),
                "snapshot": snapshot,
            }
        )
    quality_material = {
        "status": "recorded",
        "series": [
            {
                "alias": row["alias"],
                "series_id": int(row["series_id"]),
                "quality_hash": row["quality_hash"],
                "quality_summary": dict(row.get("quality_summary") or {}),
                "acquisition_coverage_hashes": [
                    str(coverage["identity_key"])
                    for coverage in row.get("acquisition_coverage") or []
                ],
            }
            for row in selected_series
        ],
        "recorded_gap_count": len(recorded_gaps),
    }
    return build_frozen_market_data_read_binding(
        dataset_id=dataset.dataset_id,
        dataset_hash=dataset.dataset_hash,
        max_commit_seq=dataset.max_commit_seq,
        series=selected_series,
        subjects=subjects,
        recorded_gaps=recorded_gaps,
        quality={
            **quality_material,
            "quality_evidence_hash": semantic_hash(quality_material),
        },
    )


__all__ = [
    "prepare_book_calculation",
    "read_frozen_book_calculation",
    "prepare_frozen_dataset_from_requirements",
    "project_frozen_dataset",
    "resolve_frozen_dataset_read_binding",
    "matching_source_identity_keys",
    "read_requirement_records",
]
