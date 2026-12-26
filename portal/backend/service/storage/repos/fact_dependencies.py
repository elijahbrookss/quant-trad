"""Current placement proof for immutable canonical archive source edges."""
from collections import OrderedDict, defaultdict
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass
import json

from sqlalchemy import text
from sqlalchemy.orm import Session

from market_data.book_segments import PREFIX as BOOK_PREFIX
from market_data.fact_archive import _json_bytes, archive_evidence_hash
from .cold_history import cold_layout_active
from .fact_storage import (
    _catalog_manifest, CANONICAL_ROW_COLUMNS, CANONICAL_ROW_FROM, canonical_fact_storage_repository,
    ensure_payload_contracts,
)


# These registered source families retain their evidence in the canonical row
# and permanent source/acquisition metadata, not separate raw Parquet objects.
# Structured reserve reports include the provider response bundle in provenance.
SELF_CONTAINED_FACT_TYPES = frozenset({
    "candle.ohlcv", "derivatives.funding_rate", "derivatives.open_interest",
    "market.reference_price", "market.reserve_balance", "asset.reserve_state",
})
# Reduce repeated causal-window round trips without changing source
# admission, result, byte, statement-time, or page budgets.
_CAUSAL_WINDOW_REQUEST_BATCH_ROWS = 512


class CanonicalSourceByteBudgetExceeded(RuntimeError):
    """A source-size preflight refusal, before loading the source documents."""

    def __init__(self, *, logical_bytes: int, max_logical_bytes: int):
        self.logical_bytes = logical_bytes
        self.max_logical_bytes = max_logical_bytes
        super().__init__(
            "canonical_source_dependency_byte_budget_exceeded: "
            f"logical_bytes={logical_bytes} max_logical_bytes={max_logical_bytes}; "
            "reduce archive page size or raise the explicit logical-byte budget"
        )


@dataclass
class _CheckpointSourceEvidence:
    manifest: object
    rows: dict
    retained_bytes: int


class CheckpointSourceEvidenceCache:
    """Bounded sparse checkpoint rows after full-page validation.

    Current placement, manifest bytes, headers, contracts and authority are
    rechecked by the caller for every use.  Only defensive copies of selected
    rows survive; a new selected identity forces another full-page decode.
    The owner may carry this value-only cache across routine scheduler yields,
    but never a database session, lock, plan, verifier or final-reclaim proof.
    """

    def __init__(self, *, max_manifests, max_rows, max_retained_bytes,
                 compatibility_key=()):
        for name, value in (("max_manifests", max_manifests), ("max_rows", max_rows),
                            ("max_retained_bytes", max_retained_bytes)):
            if type(value) is not int or value <= 0:
                raise ValueError(f"canonical_checkpoint_cache_limit_invalid: field={name}")
        if type(compatibility_key) is not tuple:
            raise ValueError("canonical_checkpoint_cache_compatibility_key_invalid")
        self.max_manifests = max_manifests
        self.max_rows = max_rows
        self.max_retained_bytes = max_retained_bytes
        self.compatibility_key = compatibility_key
        self._entries = OrderedDict()
        self.row_count = 0
        self.retained_bytes = 0
        self.hit_count = 0
        self.miss_count = 0
        self.eviction_count = 0

    @staticmethod
    def _row_charge(row):
        # Match the repository's conservative retained-document accounting.
        return 6 * len(json.dumps(row, default=str).encode("utf-8"))

    def get(self, manifest, identities):
        entry = self._entries.get(manifest.manifest_id)
        if entry is None or entry.manifest != manifest:
            if entry is not None:
                self._discard(manifest.manifest_id)
            self.miss_count += 1
            return None
        wanted = set(identities)
        if not wanted.issubset(entry.rows):
            self.miss_count += 1
            return None
        self._entries.move_to_end(manifest.manifest_id)
        self.hit_count += 1
        return {identity: deepcopy(entry.rows[identity]) for identity in identities}

    def remember(self, manifest, rows):
        if not rows:
            return
        previous = self._entries.get(manifest.manifest_id)
        if previous is not None and previous.manifest != manifest:
            self._discard(manifest.manifest_id)
            previous = None
        merged = {} if previous is None else {key: deepcopy(value) for key, value in previous.rows.items()}
        merged.update((identity, deepcopy(row)) for identity, row in rows.items())
        retained_bytes = sum(self._row_charge(row) for row in merged.values())
        if len(merged) > self.max_rows or retained_bytes > self.max_retained_bytes:
            return
        if previous is not None:
            self._discard(manifest.manifest_id)
        while self._entries and (
                len(self._entries) >= self.max_manifests
                or self.row_count + len(merged) > self.max_rows
                or self.retained_bytes + retained_bytes > self.max_retained_bytes):
            self._discard(next(iter(self._entries)))
            self.eviction_count += 1
        if (len(self._entries) >= self.max_manifests
                or self.row_count + len(merged) > self.max_rows
                or self.retained_bytes + retained_bytes > self.max_retained_bytes):
            return
        self._entries[manifest.manifest_id] = _CheckpointSourceEvidence(
            manifest=manifest, rows=merged, retained_bytes=retained_bytes,
        )
        self.row_count += len(merged)
        self.retained_bytes += retained_bytes

    def _discard(self, manifest_id):
        entry = self._entries.pop(manifest_id, None)
        if entry is not None:
            self.row_count -= len(entry.rows)
            self.retained_bytes -= entry.retained_bytes

    def dispose(self):
        self._entries.clear()
        self.row_count = 0
        self.retained_bytes = 0


def _checkpoint(check_budget: Callable[[], None] | None) -> None:
    if check_budget is not None:
        check_budget()


def _cold_enabled(session) -> bool:
    # Runtime repositories use SQLAlchemy Sessions. Standalone evidence
    # validators may use read adapters without a serving-layout certificate.
    return isinstance(session, Session) and cold_layout_active(session)


def _window_matches(request, row):
    return (
        row["fact_type"] == request["fact_type"]
        and (request["series_id"] is None or row["series_id"] == request["series_id"])
        and (request["source_id"] is None or row["source_id"] == request["source_id"])
        and row["market_commit_seq"] <= request["root_commit"]
        and row["known_at"] <= request["known_at"]
        and row["observation_time"] >= request["range_start"]
        and (row["observation_time"] < request["range_end"]
             or (request["include_end"] and row["observation_time"] == request["range_end"]))
    )


def _cold_window_revisions(session, *, indexed, requests, cold, max_rows, max_logical_bytes, check_budget):
    pages = {}
    page_scopes = defaultdict(list)
    edge_count = 0
    logical_bytes = 0
    for offset in range(0, len(requests), 128):
        _checkpoint(check_budget)
        for root_id, series_id, manifest in cold.causal_window_pages(
            session, requests[offset:offset + 128], max_candidates=max_rows - edge_count,
        ):
            _checkpoint(check_budget)
            edge_count += 1
            manifest_id = manifest.manifest_id
            if manifest_id not in pages:
                pages[manifest_id] = manifest
                logical_bytes += manifest.logical_byte_count
                if logical_bytes > max_logical_bytes:
                    raise CanonicalSourceByteBudgetExceeded(
                        logical_bytes=logical_bytes, max_logical_bytes=max_logical_bytes,
                    )
            elif pages[manifest_id] != manifest:
                raise RuntimeError(f"canonical_window_cold_manifest_conflict: manifest_id={manifest_id}")
            page_scopes[manifest_id].append((root_id, series_id))

    selections = defaultdict(list)
    sources = {}
    matched_edges = 0
    for manifest_id, manifest in pages.items():
        _checkpoint(check_budget)
        scopes_by_series = defaultdict(list)
        for root_id, series_id in page_scopes[manifest_id]:
            scopes_by_series[series_id].append(root_id)
        for row in cold.reader.read_page(manifest):
            _checkpoint(check_budget)
            identity = row["id"]
            for root_id in scopes_by_series[row["series_id"]]:
                if not _window_matches(indexed[root_id], row):
                    continue
                matched_edges += 1
                if matched_edges > max_rows:
                    raise RuntimeError("canonical_window_source_budget_exceeded: reduce archive page size")
                selections[root_id].append(identity)
                if sources.setdefault(identity, row) is not row:
                    raise RuntimeError(f"canonical_window_duplicate_cold_source: fact_version_id={identity}")
    return sources, selections, logical_bytes


def _book_window_revisions(session, *, indexed, reader, max_rows, max_logical_bytes, check_budget):
    """Resolve overlapping managed windows once per segment under the caller's budget."""
    from . import book_segments
    from market_data.canonical_storage import record_to_storage_row

    requests = [r for r in indexed.values() if r["fact_type"] == "market.l2_book"
                and (r["include_end"] or r["range_start"] < r["range_end"])]
    if not requests or not isinstance(session, Session) or not book_segments.installed(session):
        return {}, {}, 0
    scopes = defaultdict(list)
    logical_bytes = candidates = 0
    for offset in range(0, len(requests), _CAUSAL_WINDOW_REQUEST_BATCH_ROWS):
        _checkpoint(check_budget)
        batch = requests[offset:offset + _CAUSAL_WINDOW_REQUEST_BATCH_ROWS]
        found = session.execute(text("""
            SELECT r.root_id, s.manifest_id, s.logical_byte_count, s.byte_count
            FROM jsonb_to_recordset(CAST(:requests AS jsonb)) AS r(
                root_id text, instrument_id text, series_id bigint, source_id bigint,
                range_start timestamptz, range_end timestamptz, include_end boolean)
            JOIN market.series series ON series.instrument_id=r.instrument_id
              AND series.fact_type='market.l2_book' AND (r.series_id IS NULL OR series.id=r.series_id)
            JOIN market.book_segments s ON s.series_id=series.id
              AND s.last_observation_at>=r.range_start
              AND (s.first_observation_at<r.range_end OR (r.include_end AND s.first_observation_at=r.range_end))
            JOIN market.book_segment_sessions b ON b.session_id=s.session_id
              AND (r.source_id IS NULL OR b.source_id=r.source_id)
            LIMIT :limit
        """), {"requests": _json_bytes(batch).decode("ascii"), "limit": max_rows - candidates + 1})
        for root, manifest, size, file_size in found:
            candidates += 1
            if candidates > max_rows:
                raise RuntimeError("canonical_window_book_candidate_budget_exceeded: reduce archive page size")
            if manifest not in scopes:
                if file_size > reader.limits.max_file_bytes:
                    raise RuntimeError("canonical_window_book_file_budget_exceeded")
                logical_bytes += size
                if logical_bytes > max_logical_bytes:
                    raise CanonicalSourceByteBudgetExceeded(
                        logical_bytes=logical_bytes, max_logical_bytes=max_logical_bytes)
            scopes[manifest].append(root)

    sources, selections = {}, defaultdict(list)
    edges = 0
    for manifest, roots in scopes.items():
        _checkpoint(check_budget)
        segment = book_segments.committed_segment(
            session, manifest_id=manifest, reader=True, store_factory=reader.object_store_factory)
        if segment is None:
            raise RuntimeError("canonical_window_book_segment_missing")
        for record in segment.records:
            _checkpoint(check_budget)
            # A segment can straddle both a decision clock and a commit fence.
            # Check each accepted event, including unnamed intermediate states.
            row = record_to_storage_row(record, series_dimensions=segment.dimensions)
            for root in roots:
                if not _window_matches(indexed[root], row):
                    continue
                edges += 1
                if edges > max_rows:
                    raise RuntimeError("canonical_window_source_budget_exceeded: reduce archive page size")
                identity = row["id"]
                if sources.setdefault(identity, row) is not row:
                    raise RuntimeError(f"canonical_window_duplicate_book_source: fact_version_id={identity}")
                selections[root].append(identity)
    return sources, selections, logical_bytes


def resolve_causal_window_revisions(session, *, requests, reader, max_rows, max_logical_bytes, check_budget=None):
    """Keep complete bounded canonical windows, including corrections/invalidations.

    Instrument and family are mandatory. Optional immutable series/source IDs
    narrow a declared scope; an omitted ID means conservative evidence, never
    a lookup through today's mutable stream configuration.
    """
    indexed = {item["root_id"]: item for item in requests}
    if len(indexed) != len(requests) or len(requests) > max_rows:
        raise RuntimeError("canonical_window_request_budget_or_identity_invalid")
    for item in requests:
        if (not item["instrument_id"] or not item["fact_type"] or item["range_start"] > item["range_end"]
                or type(item["root_commit"]) is not int or item["root_commit"] <= 0
                or type(item["include_end"]) is not bool
                or any(value is not None and (type(value) is not int or value <= 0)
                       for value in (item["series_id"], item["source_id"]))):
            raise RuntimeError(f"canonical_window_request_invalid: fact_version_id={item['root_id']}")
    selections = defaultdict(list)
    count = 0
    cold_requests = []
    cold = reader.cold_history(session) if _cold_enabled(session) else None
    for offset in range(0, len(requests), _CAUSAL_WINDOW_REQUEST_BATCH_ROWS):
        if check_budget is not None:
            check_budget()
        batch = [{**item, **{name: item[name].isoformat() for name in ("known_at", "range_start", "range_end")}}
                 for item in requests[offset:offset + _CAUSAL_WINDOW_REQUEST_BATCH_ROWS]]
        if cold is not None:
            cold_requests.extend(batch)
        # Resolve optional series expansion once, then share an exact routed
        # observation range across roots with the same immutable scope. The
        # code-owned reader derives physical storage days from conservative
        # observation bounds, retains the sealed legacy relation, and refuses
        # a directory horizon above 4,096 days. Adding one microsecond is exact
        # for PostgreSQL timestamptz and preserves the resolver's inclusive end,
        # including a zero-width inclusive request, without treating event or
        # known-at dates as physical placement.
        #
        # The metadata sentinel bounds optional series expansion before any
        # routed header read. Directory lookup and header selection remain in
        # this one statement, so both use the same READ COMMITTED snapshot.
        routed = session.execute(text("""
            WITH requested AS (
                SELECT * FROM jsonb_to_recordset(CAST(:requests AS jsonb)) AS item(
                    root_id text,instrument_id text,fact_type text,series_id bigint,source_id bigint,
                    root_commit bigint,known_at timestamptz,range_start timestamptz,range_end timestamptz,
                    include_end boolean)
            ), resolved AS MATERIALIZED (
                SELECT requested.*,series.id AS resolved_series_id
                FROM requested JOIN market.series AS series
                  ON series.instrument_id=requested.instrument_id
                 AND series.fact_type=requested.fact_type
                 AND (requested.series_id IS NULL OR series.id=requested.series_id)
                ORDER BY requested.root_id,series.id LIMIT :routing_limit
            ), routing AS MATERIALIZED (
                SELECT count(*)::bigint AS resolved_count FROM resolved
            ), scopes AS MATERIALIZED (
                SELECT resolved_series_id,fact_type,source_id,range_start,range_end,include_end,
                       max(root_commit) AS max_root_commit,max(known_at) AS max_known_at
                FROM resolved CROSS JOIN routing
                WHERE routing.resolved_count<=:max_routing
                  AND (range_start<range_end OR include_end)
                GROUP BY resolved_series_id,fact_type,source_id,range_start,range_end,include_end
            ), routed_sources AS MATERIALIZED (
                SELECT scopes.resolved_series_id,scopes.fact_type,
                       scopes.source_id AS scope_source_id,scopes.range_start,scopes.range_end,
                       scopes.include_end,source.id,source.source_id,source.market_commit_seq,
                       source.known_at,source.observation_time,source.observation_key,source.revision
                FROM scopes CROSS JOIN LATERAL market.read_fact_headers_in_range(
                    scopes.resolved_series_id,scopes.range_start,
                    scopes.range_end + CASE WHEN scopes.include_end THEN interval '1 microsecond'
                                             ELSE interval '0 microseconds' END
                ) AS source
                WHERE source.fact_type=scopes.fact_type
                  AND (scopes.source_id IS NULL OR source.source_id=scopes.source_id)
                  AND source.market_commit_seq<=scopes.max_root_commit
                  AND source.known_at<=scopes.max_known_at
            ), candidates AS MATERIALIZED (
                SELECT resolved.root_id,source.id,source.resolved_series_id,
                       source.observation_key,source.revision
                FROM resolved JOIN routed_sources AS source
                  ON source.resolved_series_id=resolved.resolved_series_id
                 AND source.fact_type=resolved.fact_type
                 AND source.scope_source_id IS NOT DISTINCT FROM resolved.source_id
                 AND source.range_start=resolved.range_start AND source.range_end=resolved.range_end
                 AND source.include_end=resolved.include_end
                 AND source.market_commit_seq<=resolved.root_commit
                 AND source.known_at<=resolved.known_at
                ORDER BY resolved.root_id,source.resolved_series_id,
                         source.observation_key,source.revision LIMIT :limit
            )
            SELECT candidates.root_id,candidates.id,false AS metadata,routing.resolved_count,
                   candidates.resolved_series_id,candidates.observation_key,candidates.revision
            FROM candidates CROSS JOIN routing
            UNION ALL
            SELECT NULL::text,NULL::text,true AS metadata,routing.resolved_count,
                   NULL::bigint,NULL::text,NULL::bigint FROM routing
            ORDER BY metadata,root_id,resolved_series_id,observation_key,revision
        """), {"requests": json.dumps(batch), "limit": max_rows - count + 1,
                 "routing_limit": max_rows + 1, "max_routing": max_rows}).all()
        metadata = [row for row in routed if row[2] is True]
        if len(metadata) != 1:
            raise RuntimeError("canonical_window_routing_metadata_invalid")
        if metadata[0][3] > max_rows:
            raise RuntimeError("canonical_window_routing_budget_exceeded: reduce archive page size")
        found = [(row[0], row[1]) for row in routed if not row[2]]
        count += len(found)
        if count > max_rows:
            raise RuntimeError("canonical_window_source_budget_exceeded: reduce archive page size")
        for root_id, identity in found:
            if root_id not in indexed:
                raise RuntimeError("canonical_window_source_scope_mismatch")
            selections[root_id].append(identity)
    cold_sources, cold_selections, cold_bytes = ({}, {}, 0)
    if cold is not None:
        cold_sources, cold_selections, cold_bytes = _cold_window_revisions(
            session, indexed=indexed, requests=cold_requests, cold=cold,
            max_rows=max_rows, max_logical_bytes=max_logical_bytes, check_budget=check_budget,
        )
    books, book_selections, book_bytes = _book_window_revisions(
        session, indexed=indexed, reader=reader, max_rows=max_rows,
        max_logical_bytes=max_logical_bytes - cold_bytes, check_budget=check_budget,
    )
    identities = sorted({identity for selected in selections.values() for identity in selected})
    sources = read_canonical_dependency_rows(session, identities, reader=reader,
        max_logical_bytes=max_logical_bytes - cold_bytes - book_bytes, check_budget=check_budget,
    )
    if set(sources) != set(identities):
        raise RuntimeError("canonical_window_source_missing")
    for identity, row in cold_sources.items():
        if identity in sources:
            original = dict(sources[identity])
            original.pop("storage_day", None)
            if _json_bytes(original) != _json_bytes(row):
                raise RuntimeError(f"canonical_window_source_overlap_mismatch: fact_version_id={identity}")
        sources[identity] = row
    if sources.keys() & books.keys():
        raise RuntimeError("canonical_window_book_identity_overlap")
    sources.update(books)
    for group in (cold_selections, book_selections):
        for root_id, selected in group.items():
            selections[root_id].extend(selected)
    edge_count = 0
    order = lambda identity: (sources[identity]["series_id"], sources[identity]["observation_key"],
                              sources[identity]["revision"])
    for root_id, selected in selections.items():
        selections[root_id] = selected = sorted(set(selected), key=order)
        edge_count += len(selected)
        if edge_count > max_rows:
            raise RuntimeError("canonical_window_source_budget_exceeded: reduce archive page size")
        request = indexed[root_id]
        for identity in selected:
            if check_budget is not None:
                check_budget()
            row = sources[identity]
            if not _window_matches(request, row):
                raise RuntimeError(f"canonical_window_source_scope_mismatch: fact_version_id={root_id} source_id={identity}")
    return sources, dict(selections)


def collect_source_history_archive_refs(session, *, rows, object_store):
    """Bind raw leaves of an already-resolved canonical source closure."""
    from market_data.archive import RawArchiveReadLimits
    from market_data.archive_verification import ArchiveVerificationBatch, ArchiveVerificationLimits
    from .fact_book_prefix import resolve_book_prefixes_for_read
    from .fact_flow_admission import collect_trade_history_archive_refs
    references = collect_trade_history_archive_refs(session,
        rows=[row for row in rows if row["fact_type"] in {"market.trade", "market.trade_flow"}], object_store=object_store)
    objects = ArchiveVerificationBatch(object_store,
        limits=ArchiveVerificationLimits(max_objects=10_000, max_bytes=4 * 1024**3))
    books = resolve_book_prefixes_for_read(session,
        rows=[row for row in rows if row["fact_type"] in {"market.l2_book", "market.bbo", "market.depth_observation"}],
        object_store=object_store, byte_verifier=objects, limits=RawArchiveReadLimits(),
        max_mapping_rows=50_000, max_objects=objects.limits.max_objects)
    for identity, reference in books.items():
        if references.setdefault(identity, reference) != reference:
            raise RuntimeError(f"canonical_history_dependency_conflict: target_id={identity}")
    if len(references) > objects.limits.max_objects:
        raise RuntimeError("canonical_history_object_budget_exceeded: reduce Dataset window")
    return references


def _segment_groups(session, identities, check_budget):
    from .book_segments import group_event_ids

    managed = [key for key in identities if key.startswith(BOOK_PREFIX)]
    if not managed:
        return identities, {}
    others = [key for key in identities if not key.startswith(BOOK_PREFIX)]
    return others, group_event_ids(session, managed, check_budget=check_budget)


def _segment_sizes(session, groups, check_budget, reader):
    """Budget one whole decode for each distinct managed input, on either tier."""
    ids = sorted(groups)
    for offset in range(0, len(ids), 1000):
        _checkpoint(check_budget)
        batch = ids[offset:offset + 1000]
        found = session.execute(text("""
            SELECT s.manifest_id,s.logical_byte_count,s.byte_count,s.digest,cardinality(s.members) AS events,
                   EXISTS (SELECT FROM market.cold_fact_retired_days d WHERE d.storage_day=s.storage_day) AS retired
            FROM market.book_segments s WHERE s.manifest_id=ANY(:ids)
        """), {"ids": batch}).mappings().all()
        if {row["manifest_id"] for row in found} != set(batch):
            raise RuntimeError("canonical_book_source_missing")
        for row in found:
            if row["byte_count"] > reader.limits.max_file_bytes or row["events"] > reader.limits.max_rows:
                raise RuntimeError("canonical_book_source_segment_budget_exceeded")
            yield row


def _measure_canonical_dependency_rows(session, identities, *, reader, max_logical_bytes, check_budget=None):
    """Charge the same hot documents and complete cold pages as hydration."""
    if not identities:
        return 0
    identities, segments = _segment_groups(session, identities, check_budget)
    logical_bytes = sum(row["logical_byte_count"] for row in _segment_sizes(session, segments, check_budget, reader))
    if logical_bytes > max_logical_bytes:
        raise CanonicalSourceByteBudgetExceeded(logical_bytes=logical_bytes, max_logical_bytes=max_logical_bytes)
    if not identities:
        return logical_bytes
    cold_pages = {}
    cold = reader.cold_history(session) if _cold_enabled(session) else None
    for offset in range(0, len(identities), 1000):
        if check_budget is not None:
            check_budget()
        batch = identities[offset:offset + 1000]
        if cold is not None:
            for location in cold.locations_by_ids(session, batch, require_all=False).values():
                manifest = location.manifest
                if manifest.manifest_id not in cold_pages:
                    cold_pages[manifest.manifest_id] = manifest
                    logical_bytes += manifest.logical_byte_count
                    if logical_bytes > max_logical_bytes:
                        raise CanonicalSourceByteBudgetExceeded(
                            logical_bytes=logical_bytes, max_logical_bytes=max_logical_bytes,
                        )
        logical_bytes += session.execute(text(f"""
            SELECT coalesce(sum(6::bigint * octet_length(to_jsonb(candidates)::text)),0)
            FROM (SELECT {CANONICAL_ROW_COLUMNS} {CANONICAL_ROW_FROM}
                  WHERE versions.id=ANY(:ids) AND hot.id IS NOT NULL) AS candidates
        """), {"ids": batch}).scalar_one()
        pages = session.execute(text("""
            SELECT DISTINCT manifests.* FROM market.fact_versions AS source
            LEFT JOIN market.fact_hot_payloads AS hot ON hot.storage_day=source.storage_day AND hot.id=source.id
            JOIN market.fact_archive_manifests AS manifests ON manifests.storage_day=source.storage_day
              AND (manifests.first_commit_seq,manifests.first_id)<=(source.market_commit_seq,source.id)
              AND (manifests.last_commit_seq,manifests.last_id)>=(source.market_commit_seq,source.id)
            WHERE source.id=ANY(:ids) AND hot.id IS NULL LIMIT :limit
        """), {"ids": batch, "limit": len(batch) + 1}).mappings().all()
        if len(pages) > len(batch):
            raise RuntimeError("canonical_source_dependency_archive_coverage_invalid")
        for page in pages:
            manifest = _catalog_manifest(page)
            if manifest.manifest_id not in cold_pages:
                cold_pages[manifest.manifest_id] = manifest
                logical_bytes += manifest.logical_byte_count
        if logical_bytes > max_logical_bytes:
            raise CanonicalSourceByteBudgetExceeded(
                logical_bytes=logical_bytes, max_logical_bytes=max_logical_bytes)
    return logical_bytes


def read_canonical_dependency_rows(session, identities, *, reader, max_logical_bytes, check_budget=None):
    """Size the bounded identity set before transferring hot JSON/decoding cold.

    Conservatively charge whole cold pages because hydration decodes those
    pages. An oversized source closure fails before loading its documents.
    """
    if not identities:
        return {}
    _measure_canonical_dependency_rows(
        session, identities, reader=reader, max_logical_bytes=max_logical_bytes, check_budget=check_budget,
    )
    return reader.read_rows_by_ids(session, identities)


def _checkpoint_source_groups(session, identities, max_objects, check_budget, *, reader):
    """Locate exact identities without decoding payloads; one cold page per group."""
    groups, manifests = defaultdict(list), {}
    authoritative_manifests = set()
    identities, segments = _segment_groups(session, identities, check_budget)
    if len(segments) > max_objects:
        raise RuntimeError("canonical_checkpoint_source_object_budget_exceeded")
    for row in _segment_sizes(session, segments, check_budget, reader):
        # A managed body never participates in the sparse legacy page cache.
        key = ("book", row["manifest_id"])
        groups[key] = sorted(segments[row["manifest_id"]])
        manifests[key] = row
        authoritative_manifests.add(key)
    cold = reader.cold_history(session) if _cold_enabled(session) else None
    for offset in range(0, len(identities), 1000):
        if check_budget is not None:
            check_budget()
        batch = identities[offset:offset + 1000]
        locations = session.execute(text(
            "SELECT id,storage_day FROM market.fact_identities WHERE id=ANY(:ids)"
        ), {"ids": batch}).mappings().all()
        # Retired days drop their headers before asynchronous identity
        # cleanup. An identity gives a routing day, not proof of a header.
        days = {row["id"]: row["storage_day"] for row in locations}
        if len(locations) != len(days) or not days.keys() <= set(batch):
            raise RuntimeError("canonical_checkpoint_source_identity_coverage_invalid")
        rows = session.execute(text("""
            SELECT source.id AS requested_id, source.storage_day AS requested_day, hot.id AS hot_id, manifests.*
            FROM market.fact_versions AS source
            LEFT JOIN market.fact_hot_payloads AS hot
              ON hot.storage_day=source.storage_day AND hot.id=source.id
            LEFT JOIN market.fact_archive_manifests AS manifests
              ON hot.id IS NULL AND manifests.storage_day=source.storage_day
             AND (manifests.first_commit_seq,manifests.first_id)<=(source.market_commit_seq,source.id)
             AND (manifests.last_commit_seq,manifests.last_id)>=(source.market_commit_seq,source.id)
            WHERE source.id=ANY(:ids) AND source.storage_day=ANY(:days)
            ORDER BY source.id,manifests.page_ordinal LIMIT :limit
        """), {"ids": sorted(days), "days": sorted(set(days.values())),
               "limit": len(days) + 1}).mappings().all() if days else []
        found = {row["requested_id"] for row in rows}
        if (len(rows) != len(found) or not found <= days.keys()
                or any(row["requested_day"] != days[row["requested_id"]] for row in rows)):
            raise RuntimeError("canonical_checkpoint_source_archive_coverage_invalid")
        missing = set(batch) - found
        if missing:
            if cold is None:
                raise RuntimeError("canonical_checkpoint_source_identity_coverage_invalid")
            claims = cold.placement_claims(session, sorted(missing), expected_staged_days=days)
            if claims.keys() != missing:
                raise RuntimeError("canonical_checkpoint_source_identity_coverage_invalid")
            for identity, (location, _) in claims.items():
                manifest = location.manifest
                previous = manifests.setdefault(manifest.manifest_id, manifest)
                if previous != manifest:
                    raise RuntimeError("canonical_checkpoint_source_archive_catalog_conflict")
                if len(manifests) > max_objects:
                    raise RuntimeError("canonical_checkpoint_source_object_budget_exceeded")
                groups[manifest.manifest_id].append(identity)
                authoritative_manifests.add(manifest.manifest_id)
        for row in rows:
            if row["hot_id"] is not None:
                groups[None].append(row["requested_id"])
                continue
            if row["id"] is None:
                raise RuntimeError("canonical_checkpoint_source_archive_coverage_invalid")
            manifest = _catalog_manifest(row)
            prior = manifests.setdefault(manifest.manifest_id, manifest)
            if len(manifests) > max_objects:
                raise RuntimeError("canonical_checkpoint_source_object_budget_exceeded")
            if prior != manifest:
                raise RuntimeError("canonical_checkpoint_source_archive_catalog_conflict")
            groups[manifest.manifest_id].append(row["requested_id"])
    return groups, manifests, authoritative_manifests


def read_checkpoint_dependency_rows(session, identities, *, reader, byte_verifier,
                                    max_logical_bytes, max_objects, check_budget=None,
                                    evidence_cache=None):
    """Bound retained selected rows plus one cold decode, not all backing pages.

    Only checkpoint admission uses this path. The caller retains its exact
    causal selection and lifecycle fence. Every backing object joins the same
    cumulative verification count/byte budget as raw/checkpoint dependencies.
    No page, identity or integrity check is skipped to fit the working set.
    """
    identities = sorted(set(identities))
    if not identities:
        return {}
    groups, manifests, authoritative_manifests = _checkpoint_source_groups(
        session, identities, max_objects, check_budget, reader=reader,
    )
    result, retained_bytes = {}, 0
    for manifest_id, batch in groups.items():
        if check_budget is not None:
            check_budget()
        remaining = max_logical_bytes - retained_bytes
        if isinstance(manifest_id, tuple):
            from .book_segments import object_key
            segment = manifests[manifest_id]
            if segment["logical_byte_count"] > remaining:
                raise CanonicalSourceByteBudgetExceeded(
                    logical_bytes=retained_bytes + segment["logical_byte_count"],
                    max_logical_bytes=max_logical_bytes)
            if segment["retired"]:
                byte_verifier.verify(object_key(segment["digest"]), segment["digest"],
                                     expected_bytes=segment["byte_count"])
        elif manifest_id is not None:
            manifest = manifests[manifest_id]
            if manifest.logical_byte_count > remaining:
                raise CanonicalSourceByteBudgetExceeded(
                    logical_bytes=retained_bytes + manifest.logical_byte_count,
                    max_logical_bytes=max_logical_bytes)
            byte_verifier.verify(manifest.object_key, manifest.object_sha256,
                                 expected_bytes=manifest.byte_count)
        selected = None
        if manifest_id is not None and manifest_id not in authoritative_manifests and evidence_cache is not None:
            selected = evidence_cache.get(manifest, batch)
            if selected is not None:
                # Reapply the complete page charge and current header/contract
                # proof. Dynamic contracts for unselected series are part of
                # the full-page proof too; only Parquet decode is reused.
                _measure_canonical_dependency_rows(
                    session, batch, reader=reader, max_logical_bytes=remaining, check_budget=check_budget,
                )
                ensure_payload_contracts(session, [
                    contract for bounds in manifest.series
                    for contract in bounds.payload_contracts
                ])
                reader.verify_cached_rows_by_ids(session, selected)
        if selected is None:
            # Recheck current placement and its whole-page charge immediately
            # before hydration. The common reader validates every cold row and
            # envelope even though only selected rows are retained.
            selected = read_canonical_dependency_rows(
                session, batch, reader=reader, max_logical_bytes=remaining,
                check_budget=check_budget,
            )
        if set(selected) != set(batch):
            raise RuntimeError("canonical_checkpoint_source_identity_coverage_invalid")
        for identity, row in selected.items():
            if check_budget is not None:
                check_budget()
            # Match the existing conservative hot-document multiplier. Only
            # selected rows survive a group; full decoded pages stay in reader.
            retained_bytes += 6 * len(json.dumps(row, default=str).encode("utf-8"))
            if retained_bytes > max_logical_bytes:
                raise CanonicalSourceByteBudgetExceeded(
                    logical_bytes=retained_bytes, max_logical_bytes=max_logical_bytes)
            result[identity] = row
        if manifest_id is not None and manifest_id not in authoritative_manifests and evidence_cache is not None:
            evidence_cache.remember(manifest, selected)
    return result


def certified_book_placements(session, manifests, check_budget):
    """Bind immutable membership, owner, raw custody and current tier at both fences."""
    from ...market.book_projection import VERIFIER_VERSION
    from .book_segments import require_directory_placement

    require_directory_placement(session)
    ids = sorted(manifests)
    found = {}
    for offset in range(0, len(ids), 1000):
        _checkpoint(check_budget)
        rows = session.execute(text("""
            SELECT s.manifest_id,s.digest,s.byte_count,a.object_key,a.object_sha256,a.byte_count AS raw_bytes,
                   encode(sha256(record_send(s)), 'hex') AS directory,
                   encode(sha256(record_send(b)), 'hex') AS owner,
                   encode(sha256(record_send(c)), 'hex') AS certificate,
                   d.storage_day IS NOT NULL AS retired, to_char(s.storage_day,'YYYY-MM-DD') AS storage_day,
                   c.receipt->'checkpoint_ids' AS checkpoint_ids,
                   h.tableoid::bigint AS body_relation,pg_relation_filenode(h.tableoid) AS body_filenode,
                   h.ctid::text AS body_pos,h.xmin::text AS body_tx
            FROM market.book_segments s
            JOIN market.book_segment_sessions b ON b.session_id=s.session_id AND b.series_id=s.series_id
            JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id
              AND c.digest=s.digest AND c.verifier_version=:version AND c.receipt->>'digest'=s.digest
            JOIN market.raw_archive_manifests a ON a.id=s.manifest_id AND a.session_id=s.session_id
              AND a.definition_id=b.definition_id AND a.connection_epoch=s.connection_epoch
              AND a.object_sha256=c.receipt->>'raw_sha256'
            LEFT JOIN market.book_segment_bodies h ON h.storage_day=s.storage_day AND h.manifest_id=s.manifest_id
            LEFT JOIN market.cold_fact_retired_days d ON d.storage_day=s.storage_day
            WHERE s.manifest_id=ANY(:ids) AND (d.storage_day IS NULL)=(h.manifest_id IS NOT NULL)
        """), {"ids": ids[offset:offset + 1000], "version": VERIFIER_VERSION}).mappings()
        for row in rows:
            found[row["manifest_id"]] = dict(row)
    if set(found) != set(ids):
        raise RuntimeError("canonical_book_source_certification_incomplete")
    return found


def _verify_segment_sources(session, groups, expected, objects, check_budget, handoff, manifest_id):
    from .book_segments import committed_segment, object_key

    witnesses = certified_book_placements(session, groups, check_budget)
    placements = []
    for key, ids in groups.items():
        _checkpoint(check_budget)
        witness = witnesses[key]
        if objects is not None:
            objects.verify(object_key(witness["digest"]), witness["digest"], expected_bytes=witness["byte_count"])
            objects.verify(witness["object_key"], witness["object_sha256"], expected_bytes=witness["raw_bytes"])
        # Decode one bounded authoritative segment and match all requested rows
        # to the exact hashes in the independently verified feature catalog.
        segment = committed_segment(session, manifest_id=key, store=objects.object_store if objects else None)
        if (segment is None or segment.digest != witness["digest"]
                or segment.evidence["checkpoint_ids"] != witness["checkpoint_ids"]):
            raise RuntimeError("canonical_book_source_missing")
        actual = {record.fact_version_id: record.row_hash for record in segment.records if record.fact_version_id in ids}
        if actual != {identity: expected[identity] for identity in ids}:
            raise RuntimeError("canonical_source_dependency_hash_mismatch: managed book")
        placements.append({"id": key, "tier": "managed_book", "placement": witness})
    if handoff is not None:
        handoff.capture_book_sources(manifest_id, sum(map(len, groups.values())), witnesses)
    return placements


def verify_canonical_source_placements(session, dependencies, *, objects=None, check_budget=None,
                                       handoff=None, manifest_id=None, source_verification=None):
    """Recheck exact source headers and cold bytes while lifecycle-fenced.

    The returned hash is ephemeral: compare it across the destructive handoff,
    never store it in immutable page receipts. Moving a verified source from hot
    to cold is legitimate and must not permanently invalidate its dependents.
    """
    expected = {item["fact_version_id"]: item["row_hash"] for item in dependencies}
    if len(expected) != len(dependencies):
        raise RuntimeError("canonical_source_dependency_duplicate")
    identities, segments = _segment_groups(session, sorted(expected), check_budget)
    placements = (_verify_segment_sources(session, segments, expected, objects, check_budget, handoff, manifest_id)
                  if segments else [])
    cold_catalog = None
    for offset in range(0, len(identities), 1000):
        if check_budget is not None:
            check_budget()
        batch = identities[offset:offset + 1000]
        # Permanent identities route the lookup; actual headers, hashes and
        # current hot/cold placement remain independently checked below.
        locations = session.execute(text(
            "SELECT id,storage_day FROM market.fact_identities WHERE id=ANY(:ids)"
        ), {"ids": batch}).mappings().all()
        location_days = {row["id"]: row["storage_day"] for row in locations}
        if len(locations) != len(location_days):
            raise RuntimeError("canonical_source_dependency_missing")
        days = sorted(set(location_days.values()))
        if check_budget is not None:
            check_budget()
        headers = session.execute(text("""
            SELECT versions.id, versions.row_hash, versions.storage_day,
                   hot.id IS NOT NULL AS hot_present
            """ + (", versions.market_commit_seq " if handoff is not None else "")
                   + (", versions.tableoid::bigint AS _handoff_oid,"
                      "hot.tableoid::bigint AS _handoff_hot_oid "
                      if handoff is not None else "") + """
            FROM market.fact_versions AS versions
            LEFT JOIN market.fact_hot_payloads AS hot
              ON hot.storage_day=versions.storage_day AND hot.id=versions.id
             AND hot.storage_day=ANY(:days)
            WHERE versions.id=ANY(:ids) AND versions.storage_day=ANY(:days)
            ORDER BY versions.id
        """), {"ids": sorted(location_days), "days": days}).mappings().all() if location_days else []
        header_ids = {item["id"] for item in headers}
        if (len(header_ids) != len(headers)
                or any(item["storage_day"] != location_days[item["id"]] for item in headers)):
            raise RuntimeError("canonical_source_dependency_missing")
        absent = set(batch) - header_ids
        if absent:
            if cold_catalog is None:
                if not _cold_enabled(session):
                    raise RuntimeError("canonical_source_dependency_missing")
                cold_catalog = canonical_fact_storage_repository.cold_history(session)
            if source_verification is None:
                claims = cold_catalog.placement_claims(session, sorted(absent), require_all=False)
            else:
                claims, tids = source_verification.claims(session, sorted(absent))
            if claims.keys() != absent:
                raise RuntimeError("canonical_source_dependency_missing")
            locations = {}
            for identity, (location, row_hash) in claims.items():
                _checkpoint(check_budget)
                if row_hash != expected[identity]:
                    raise RuntimeError(f"canonical_source_dependency_hash_mismatch: fact_version_id={identity}")
                manifest = location.manifest
                if objects is not None:
                    if source_verification is None:
                        objects.verify(manifest.object_key, manifest.object_sha256, expected_bytes=manifest.byte_count)
                    locations[identity] = location
                placements.append({
                    "id": identity, "tier": "canonical_cold", "ordinal": location.ordinal,
                    "manifest_id": manifest.manifest_id,
                    "manifest_hash": (source_verification.manifest_hash(manifest)
                                      if source_verification is not None else manifest.manifest_hash),
                })
            if locations:
                # The retirement proof must bypass any disposable SSD read cache.
                from market_data.cold_history import ColdHistoryReader
                verifier = ColdHistoryReader(
                    cold_catalog.reader.object_store, limits=cold_catalog.reader.limits,
                    ensure_contracts=cold_catalog.reader.ensure_contracts,
                )
                if source_verification is not None:
                    source_verification.verify(verifier, locations, expected, objects)
                else:
                    for identity, row in verifier.read_by_ids(locations).items():
                        if row["row_hash"] != expected[identity]:
                            raise RuntimeError(f"canonical_source_dependency_hash_mismatch: fact_version_id={identity}")
            if handoff is not None:
                handoff.capture_canonical_cold_sources(manifest_id, claims, tids, source_verification.manifest_hash)
        cold = [item["id"] for item in headers if not item["hot_present"]]
        pages = defaultdict(list)
        matches = []
        if cold:
            matches = session.execute(text("""
                SELECT source.id AS source_id, manifests.*
                """ + (", manifests.descriptor::text AS _handoff_descriptor " if handoff is not None else "") + """
                FROM market.fact_versions AS source
                JOIN market.fact_retention_partitions AS partition
                  ON partition.storage_day=source.storage_day AND partition.state IN ('verified','reclaimed')
                JOIN market.fact_archive_manifests AS manifests ON manifests.storage_day=source.storage_day
                  AND (manifests.first_commit_seq,manifests.first_id)<=(source.market_commit_seq,source.id)
                  AND (manifests.last_commit_seq,manifests.last_id)>=(source.market_commit_seq,source.id)
                WHERE source.id=ANY(:ids) AND source.storage_day=ANY(:days)
                ORDER BY source.id,manifests.page_ordinal LIMIT :limit
            """), {"ids": cold, "days": sorted({row["storage_day"] for row in headers if not row["hot_present"]}),
                    "limit": len(cold) + 1}).mappings().all()
            if len(matches) != len(cold):
                raise RuntimeError("canonical_source_dependency_archive_coverage_invalid")
            for item in matches:
                pages[item["source_id"]].append(item)
        for header in headers:
            if check_budget is not None:
                check_budget()
            identity = header["id"]
            if header["row_hash"] != expected[identity]:
                raise RuntimeError(f"canonical_source_dependency_hash_mismatch: fact_version_id={identity}")
            placement = {"id": identity, "storage_day": header["storage_day"].isoformat(), "tier": "hot"}
            if not header["hot_present"]:
                if len(pages[identity]) != 1:
                    raise RuntimeError(f"canonical_source_dependency_archive_coverage_invalid: fact_version_id={identity}")
                manifest = _catalog_manifest(pages[identity][0])
                if objects is not None:
                    objects.verify(manifest.object_key, manifest.object_sha256, expected_bytes=manifest.byte_count)
                placement.update(tier="cold", manifest_id=manifest.manifest_id, manifest_hash=manifest.manifest_hash)
            placements.append(placement)
        if handoff is not None:
            handoff.capture_sources(session, manifest_id, headers, matches)
    return archive_evidence_hash({"placements": sorted(placements, key=lambda item: item["id"])})
