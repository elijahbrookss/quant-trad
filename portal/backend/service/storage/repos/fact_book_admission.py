"""Bounded immutable book dependencies for canonical archive admission.

No latest-state aliases or mutable stream configuration are used. Canonical
source revisions and raw prefixes are separate obligations: one cannot stand
in for the other. Operational validity/product metadata remains in PostgreSQL.
"""
from __future__ import annotations

from collections import defaultdict
import json

from sqlalchemy import text

from market_data.book_archive import restore_book_checkpoint_parquet
from market_data.book_segments import PREFIX, event_id
from market_data.canonical_adapters import decode_bbo_feature_record, decode_depth_feature_record
from market_data.canonical_storage import record_from_storage_row
from market_data.fact_archive import FactArchiveLimits
from market_data.order_book import BOOK_RECONSTRUCTION_VERSION, L2ProductContract

from .fact_lineage import _witness, BOOK_SCOPE_FIELDS
from .fact_storage import PostgresCanonicalFactStorageRepository
from .fact_dependencies import _cold_enabled, read_canonical_dependency_rows, read_checkpoint_dependency_rows


BOOK_FACT_TYPES = frozenset({"market.l2_book", "market.bbo", "market.depth_observation"})


def resolve_book_source_revisions(session, *, rows, object_store, max_rows, max_logical_bytes,
                                  max_file_bytes=128 * 1024**2, check_budget=None):
    """Return every causally eligible exact L2 revision for declared book states.

    A derived record identifies an L2 position and state, not a delivery revision
    ID. Preserve all matching historical revisions, bounded by its own commit
    and known-at clocks, rather than silently selecting a current revision.
    """
    requests = []
    for row in rows:
        if row["fact_type"] not in BOOK_FACT_TYPES - {"market.l2_book"}:
            continue
        if check_budget is not None:
            check_budget()
        _, position = _witness(row)
        evidence = row["provenance"]["_qt_bbo_evidence" if row["fact_type"] == "market.bbo" else "_qt_depth_evidence"]
        requests.append({"root_id": row["id"], "feature_row": row, "series_id": evidence.get("source_l2_series_id"),
            "position": position, "state_hash": row["payload"]["source_state_hash"],
            "validity_interval_id": row["payload"]["validity_interval_id"],
            "product_definition_version_id": row["payload"]["product_definition_version_id"] if row["fact_type"] == "market.bbo" else None,
            "commit_seq": row["market_commit_seq"], "known_at": row["known_at"]})
    sources, _ = resolve_book_position_revisions(session, requests=requests, object_store=object_store,
        max_rows=max_rows, max_logical_bytes=max_logical_bytes, max_file_bytes=max_file_bytes, check_budget=check_budget)
    return [sources[identity] for identity in sorted(sources)]


def _hot_book_position_ids(session, indexed, *, max_rows, check_budget, budget_error):
    """Plan the dated headers once per batch, retaining each root's own clocks.

    The lateral limit keeps the lookup keyed to the requested series/position.
    Limit the whole batch before sorting. If either limit truncates the
    selection, the extra row rejects the batch before any result is used.
    """
    locators = [{name: item[name] for name in ("root_id", "series_id", "observation_key", "commit_seq")} |
                {"known_at": item["known_at"].isoformat()} for item in indexed.values()]
    selections = defaultdict(list)
    count = 0
    for offset in range(0, len(locators), 128):
        if check_budget is not None:
            check_budget()
        found = session.execute(text("""
            WITH matches AS (
                SELECT requested.root_id, source.id, source.market_commit_seq
                FROM jsonb_to_recordset(CAST(:requests AS jsonb)) AS requested(
                    root_id text,series_id bigint,observation_key text,commit_seq bigint,known_at timestamptz)
                CROSS JOIN LATERAL (
                    SELECT source.id,source.market_commit_seq FROM market.fact_versions AS source
                    WHERE source.series_id=requested.series_id AND source.fact_type='market.l2_book'
                      AND source.observation_key=requested.observation_key
                      AND source.market_commit_seq<=requested.commit_seq AND source.known_at<=requested.known_at
                    LIMIT :limit
                ) AS source
                LIMIT :limit
            )
            SELECT root_id,id FROM matches ORDER BY root_id,market_commit_seq,id
        """), {"requests": json.dumps(locators[offset:offset + 128]), "limit": max_rows - count + 1}).all()
        count += len(found)
        if count > max_rows:
            raise RuntimeError(f"{budget_error}: reduce archive page size")
        for root, identity in found:
            selections[root].append(identity)
    return selections, count


def resolve_book_position_revisions(session, *, requests, object_store, max_rows, max_logical_bytes,
                                    max_file_bytes=128 * 1024**2, check_budget=None):
    """Resolve named immutable book witnesses without constructing fake Facts.

    Shared by single-state book features and multi-state composites. A request's
    opaque root ID may identify a named role. Every causal revision at the exact
    position is retained; at least one must prove its declared state/validity.
    """
    if len(requests) > max_rows or len({item["root_id"] for item in requests}) != len(requests):
        raise RuntimeError("canonical_book_source_request_budget_or_identity_invalid")
    indexed = {}
    for item in requests:
        position = item["position"]
        if (type(item["series_id"]) is not int or item["series_id"] <= 0
                or type(item["commit_seq"]) is not int or item["commit_seq"] <= 0
                or any(type(position.get(name)) is not int or position[name] < minimum
                       for name, minimum in (("connection_epoch", 0), ("receive_ordinal", 1), ("event_ordinal", 0)))
                or any(not isinstance(position.get(name), str) or not position[name].strip()
                       for name in BOOK_SCOPE_FIELDS if name != "connection_epoch")):
            raise RuntimeError(f"canonical_book_source_identity_invalid: fact_version_id={item['root_id']}")
        key = ":".join(str(position[name]) for name in
                       ("definition_id", "session_id", "connection_epoch", "receive_ordinal", "event_ordinal"))
        indexed[item["root_id"]] = {**item, "observation_key": key}
    from .market_structure import _book_source_bindings, _book_source_id, _require_book_state_source
    # Session IDs outside the reserved namespace cannot have a managed owner.
    owners = _book_source_bindings(session, {
        item["position"]["session_id"] for item in indexed.values()
        if item["position"]["session_id"].startswith("mss_")
    })
    selections = defaultdict(list)
    legacy = {}
    for root, item in indexed.items():
        if item["position"]["session_id"] in owners:
            selections[root].append(_book_source_id(item["position"]))
        else:
            legacy[root] = item
    # Charge one managed edge per root, even when positions repeat.
    hot, count = _hot_book_position_ids(
        session, legacy, max_rows=max_rows - len(selections), check_budget=check_budget,
        budget_error="canonical_book_source_budget_exceeded",
    )
    count += len(selections)
    selections.update(hot)
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: object_store,
        limits=FactArchiveLimits(max_rows=max(10_000, max_rows), max_logical_bytes=max_logical_bytes,
                                max_file_bytes=max_file_bytes))
    candidates = defaultdict(set)
    if legacy and _cold_enabled(session):
        cold = reader.cold_history(session)
        # The caller holds the lifecycle fence for this resolution. Only an
        # empty lookup is independent of each root's clocks and remaining budget.
        empty_keys = set()
        for root, item in legacy.items():
            key = (item["series_id"], item["observation_key"])
            if key in empty_keys:
                continue
            ids = cold.key_candidate_ids(
                session, series_id=item["series_id"], key=item["observation_key"], max_candidates=max_rows - count,
            )
            if not ids:
                empty_keys.add(key)
            for identity in ids:
                if identity not in selections[root]:
                    candidates[root].add(identity)
                    count += 1
                    if count > max_rows:
                        raise RuntimeError("canonical_book_source_budget_exceeded: reduce archive page size")
    identities = sorted({identity for ids in selections.values() for identity in ids}
                        | {identity for ids in candidates.values() for identity in ids})
    sources = read_canonical_dependency_rows(session, identities,
        reader=reader, max_logical_bytes=max_logical_bytes, check_budget=check_budget)
    if set(sources) != set(identities):
        raise RuntimeError("canonical_book_source_missing")
    for root, ids in candidates.items():
        request = indexed[root]
        for identity in sorted(ids, key=lambda value: (sources[value]["market_commit_seq"], value)):
            row = sources[identity]
            if (row["series_id"] != request["series_id"] or row["observation_key"] != request["observation_key"]
                    or row["fact_type"] != "market.l2_book"):
                raise RuntimeError(f"canonical_book_source_scope_mismatch: fact_version_id={root} source_id={identity}")
            if row["market_commit_seq"] <= request["commit_seq"] and row["known_at"] <= request["known_at"]:
                selections[root].append(identity)
    if any(not selections[root] for root in indexed):
        raise RuntimeError("canonical_book_source_missing")
    for source in sources.values():
        if check_budget is not None:
            check_budget()
        record_from_storage_row(source)
    for request in indexed.values():
        position = request["position"]
        matched = []
        for identity in selections[request["root_id"]]:
            source = sources[identity]
            _, witness = _witness(source)
            if position["session_id"] in owners:
                owner, product = owners[position["session_id"]]
                if (source["source_id"] != owner["source_id"] or source["source_identity_key"] != owner["identity_key"]
                        or request["series_id"] != owner["series_id"]
                        or position["provider_product_id"] != product.provider_product_id
                        or source["payload"]["product_definition_version_id"] != product.product_definition_version_id):
                    raise RuntimeError("canonical_book_source_scope_mismatch")
                feature = request.get("feature_row")
                if feature is not None:
                    decode = decode_bbo_feature_record if feature["fact_type"] == "market.bbo" else decode_depth_feature_record
                    _require_book_state_source(
                        session, feature=decode(record_from_storage_row(feature)).fact,
                        series_id=request["series_id"], position=position,
                        validity_interval_id=request["validity_interval_id"], state_hash=request["state_hash"],
                        managed_sources={position["session_id"]: (owner, product, sources)},
                    )
            if (source["series_id"] != request["series_id"] or source["fact_type"] != "market.l2_book"
                    or source["observation_key"] != request["observation_key"]
                    or source["market_commit_seq"] > request["commit_seq"] or source["known_at"] > request["known_at"]
                    or any(witness.get(name) != position.get(name) for name in
                           (*BOOK_SCOPE_FIELDS, "receive_ordinal", "event_ordinal", "provider_sequence_num"))):
                raise RuntimeError(f"canonical_book_source_scope_mismatch: fact_version_id={request['root_id']} source_id={identity}")
            if (source["payload"]["after_state_hash"] == request["state_hash"]
                    and source["payload"]["validity_interval_id"] == request["validity_interval_id"]):
                if (request.get("product_definition_version_id") is not None and source["payload"]["product_definition_version_id"]
                        != request["product_definition_version_id"]):
                    raise RuntimeError(f"canonical_book_source_product_mismatch: fact_version_id={request['root_id']}")
                matched.append(identity)
        if not matched:
            raise RuntimeError(f"canonical_book_source_missing: fact_version_id={request['root_id']}")
    # Conservatively retain other causal revisions at the same declared
    # position too. They are evidence, not alternative current-state inputs.
    retained = {identity for ids in selections.values() for identity in ids}
    return {identity: sources[identity] for identity in sorted(retained)}, dict(selections)


def verify_book_metadata_and_checkpoints(session, *, rows, object_store, byte_verifier,
                                         max_objects, max_rows=50_000, max_logical_bytes=64 * 1024**2,
                                         max_file_bytes=128 * 1024**2,
                                         bound_checkpoint_ids=None, check_budget=None,
                                         source_evidence_cache=None):
    """Validate immutable L2 product/validity scope and existing checkpoints.

    Checkpoints are optional acceleration artifacts; a session with no saved
    checkpoint is valid. Existing admitted checkpoints must remain readable.
    Reverification uses its committed checkpoint set, not future publications.
    Return the retained source witnesses so the caller can verify their
    exact raw placements together with the page's full raw prefixes.
    """
    scopes = {}
    members = defaultdict(list)
    for row in rows:
        if row["fact_type"] != "market.l2_book":
            continue
        _, position = _witness(row)
        payload = row["payload"]
        if payload.get("reconstruction_version") != BOOK_RECONSTRUCTION_VERSION:
            raise RuntimeError(f"canonical_book_reconstruction_unsupported: fact_version_id={row['id']}")
        key = (row["series_id"], payload["validity_interval_id"], payload["product_definition_version_id"])
        members[key].append((row, position))
        prior = scopes.get(key)
        if prior and any(prior[1].get(name) != position.get(name) for name in BOOK_SCOPE_FIELDS):
            raise RuntimeError(f"canonical_book_validity_scope_conflict: fact_version_id={row['id']}")
        if prior is None or (position["receive_ordinal"], position["event_ordinal"]) > (
                prior[1]["receive_ordinal"], prior[1]["event_ordinal"]):
            scopes[key] = (row, position)
    if len(scopes) > max_objects:
        raise RuntimeError("canonical_book_metadata_budget_exceeded: reduce archive page size")
    dependencies = {}
    checkpoint_contexts = []
    checkpoint_requests = {}
    position_candidates = {}
    reader = PostgresCanonicalFactStorageRepository(object_store_factory=lambda: object_store,
        limits=FactArchiveLimits(max_rows=max(10_000, max_rows), max_logical_bytes=max_logical_bytes,
                                max_file_bytes=max_file_bytes))
    cold = reader.cold_history(session) if _cold_enabled(session) else None
    wanted = None if bound_checkpoint_ids is None else set(bound_checkpoint_ids)
    for (series_id, interval_id, product_id), (row, position) in scopes.items():
        if check_budget is not None:
            check_budget()
        opening = session.execute(text("""
            SELECT * FROM market.book_validity_interval_versions WHERE interval_id=:id AND revision=1
        """), {"id": interval_id}).mappings().one_or_none()
        if (opening is None or opening["series_id"] != series_id or opening["status"] != "open_valid"
                or opening["reconstruction_version"] != BOOK_RECONSTRUCTION_VERSION
                or opening["opening_session_id"] != position["session_id"]
                or opening["opening_connection_epoch"] != position["connection_epoch"]
                or (opening["opening_receive_ordinal"], opening["opening_event_ordinal"])
                   > (position["receive_ordinal"], position["event_ordinal"])):
            raise RuntimeError(f"canonical_book_validity_missing_or_mismatched: fact_version_id={row['id']} interval_id={interval_id}")
        product = session.execute(text("SELECT * FROM market.product_definition_versions WHERE id=:id"),
                                  {"id": product_id}).mappings().one_or_none()
        if product is None or product["provider_product_id"] != position["provider_product_id"]:
            raise RuntimeError(f"canonical_book_product_missing_or_mismatched: fact_version_id={row['id']} product_id={product_id}")
        contract = L2ProductContract(provider_product_id=product["provider_product_id"],
            product_definition_version_id=product_id, provider_size_unit=product["provider_size_unit"],
            price_increment=product["price_increment"], quantity_increment=product["base_increment"])
        for member, member_position in members[(series_id, interval_id, product_id)]:
            if ((opening["opening_receive_ordinal"], opening["opening_event_ordinal"])
                    > (member_position["receive_ordinal"], member_position["event_ordinal"])):
                raise RuntimeError(f"canonical_book_validity_position_mismatch: fact_version_id={member['id']}")
            for entry in member["payload"]["entries"]:
                if entry["provider_size_unit"] != product["provider_size_unit"]:
                    raise RuntimeError(f"canonical_book_product_unit_mismatch: fact_version_id={member['id']}")
        bound = "" if wanted is None else "AND checkpoints.id=ANY(:bound_ids)"
        checkpoints = session.execute(text(f"""
            SELECT checkpoints.* FROM market.book_checkpoint_manifests AS checkpoints
            WHERE checkpoints.series_id=:series AND checkpoints.validity_interval_id=:interval
              AND checkpoints.product_definition_version_id=:product
              AND checkpoints.session_id=:session AND checkpoints.connection_epoch=:epoch
              AND (checkpoints.receive_ordinal,checkpoints.event_ordinal)<=(:ordinal,:event)
              AND checkpoints.known_at<=:root_known_at {bound} AND NOT EXISTS (
                SELECT 1 FROM market.storage_lifecycle_events AS expired
                WHERE expired.action='archive_expire' AND expired.event_type='completed'
                  AND expired.target_kind='book_checkpoint' AND expired.target_id=checkpoints.id)
            ORDER BY checkpoints.id LIMIT :limit
        """), {"series": series_id, "interval": interval_id, "product": product_id,
               "session": position["session_id"], "epoch": position["connection_epoch"],
               "ordinal": position["receive_ordinal"], "event": position["event_ordinal"],
               "root_known_at": row["known_at"],
               "bound_ids": sorted(wanted or ()), "limit": max_objects - len(checkpoint_contexts) + 1}).mappings().all()
        if len(checkpoint_contexts) + len(checkpoints) > max_objects:
            raise RuntimeError("canonical_book_checkpoint_budget_exceeded: reduce archive page size")
        for checkpoint in checkpoints:
            if check_budget is not None:
                check_budget()
            ids = checkpoint["source_manifest_ids"]
            if (not isinstance(ids, list) or not ids or len(ids) > max_objects
                    or len(ids) != len(set(ids))):
                raise RuntimeError(f"canonical_book_checkpoint_sources_invalid: checkpoint_id={checkpoint['id']}")
            # Check exact delivery mappings, not min/max manifest ranges. An
            # expired original may have a verified compacted replacement in the
            # committed raw prefix. Original metadata itself is immutable.
            count = session.execute(text("""
                SELECT count(DISTINCT manifests.id)
                FROM market.raw_archive_manifests AS manifests
                JOIN market.raw_archive_record_mappings AS mappings ON mappings.manifest_id=manifests.id
                WHERE manifests.id=ANY(:ids) AND manifests.definition_id=:definition
                  AND manifests.session_id=:session AND manifests.connection_epoch=:epoch
                  AND mappings.session_id=:session AND mappings.connection_epoch=:epoch
                  AND mappings.receive_ordinal=:ordinal
                  AND EXISTS (SELECT 1 FROM market.raw_archive_ranges AS ranges
                              WHERE ranges.manifest_id=manifests.id AND ranges.provider_product_id=:product)
            """), {"ids": ids, "definition": position["definition_id"], "session": checkpoint["session_id"],
                   "epoch": checkpoint["connection_epoch"], "ordinal": checkpoint["receive_ordinal"],
                   "product": position["provider_product_id"]}).scalar_one()
            if count != len(ids):
                raise RuntimeError(f"canonical_book_checkpoint_source_mapping_missing: checkpoint_id={checkpoint['id']}")
            source_key = ":".join(str(value) for value in (position["definition_id"], checkpoint["session_id"],
                checkpoint["connection_epoch"], checkpoint["receive_ordinal"], checkpoint["event_ordinal"]))
            # The producer saves its raw-backed checkpoint before the matching
            # canonical book Fact can commit. Both clocks are bounded by the
            # page root. Exact position and state checks below keep proof of the
            # checkpoint itself independent of the later canonical acceptance.
            checkpoint_requests[checkpoint["id"]] = {
                "root_id": checkpoint["id"], "series_id": series_id, "observation_key": source_key,
                "commit_seq": row["market_commit_seq"], "known_at": row["known_at"],
            }
            if row["id"].startswith(PREFIX):
                identity = event_id(checkpoint["session_id"], checkpoint["connection_epoch"],
                                    checkpoint["receive_ordinal"], checkpoint["event_ordinal"])
                position_candidates[checkpoint["id"]] = {identity}
                if len(position_candidates) > max_rows:
                    raise RuntimeError("canonical_book_checkpoint_source_budget_exceeded: reduce archive page size")
            checkpoint_contexts.append((checkpoint, opening, position, contract))
    # A managed position has one exact candidate and no header or cold-key search.
    legacy = {key: item for key, item in checkpoint_requests.items() if key not in position_candidates}
    source_selections, _ = _hot_book_position_ids(
        session, legacy, max_rows=max_rows - len(position_candidates), check_budget=check_budget,
        budget_error="canonical_book_checkpoint_source_budget_exceeded",
    )
    if cold is not None and legacy:
        # Charge all three kinds of edge in the original checkpoint order.
        source_count = 0
        for checkpoint_id, request in checkpoint_requests.items():
            if check_budget is not None:
                check_budget()
            source_ids = source_selections[checkpoint_id]
            source_count += len(source_ids)
            if source_count > max_rows:
                raise RuntimeError("canonical_book_checkpoint_source_budget_exceeded: reduce archive page size")
            if checkpoint_id in legacy:
                position_candidates[checkpoint_id] = set(cold.key_candidate_ids(
                    session, series_id=request["series_id"], key=request["observation_key"],
                    max_candidates=max_rows - source_count,
                )) - set(source_ids)
            source_count += len(position_candidates[checkpoint_id])
            if source_count > max_rows:
                raise RuntimeError("canonical_book_checkpoint_source_budget_exceeded: reduce archive page size")
    sources = {row["id"]: row for row in rows}
    requested = ({identity for ids in source_selections.values() for identity in ids}
                 | {identity for ids in position_candidates.values() for identity in ids})
    additional = read_checkpoint_dependency_rows(session, sorted(requested - sources.keys()), reader=reader,
        byte_verifier=byte_verifier, max_logical_bytes=max_logical_bytes,
        max_objects=max_objects, check_budget=check_budget,
        evidence_cache=source_evidence_cache)
    for source in additional.values():
        record_from_storage_row(source)
    sources.update(additional)
    for checkpoint_id, candidates in position_candidates.items():
        request = checkpoint_requests[checkpoint_id]
        for identity in sorted(candidates):
            row = sources[identity]
            if (row["series_id"] != request["series_id"] or row["observation_key"] != request["observation_key"]
                    or row["fact_type"] != "market.l2_book"):
                raise RuntimeError(f"canonical_book_checkpoint_source_scope_mismatch: checkpoint_id={checkpoint_id}")
            if row["market_commit_seq"] <= request["commit_seq"] and row["known_at"] <= request["known_at"]:
                source_selections[checkpoint_id].append(identity)
    retained = set()
    for checkpoint, opening, position, contract in checkpoint_contexts:
        earlier = []
        matching_later = []
        earlier_match = False
        for identity in source_selections[checkpoint["id"]]:
            source = sources[identity]
            at_checkpoint = source["known_at"] <= checkpoint["known_at"]
            _, witness = _witness(source)
            if (any(witness.get(name) != position.get(name) for name in BOOK_SCOPE_FIELDS)
                    or any(witness.get(name) != checkpoint[name] for name in
                           ("receive_ordinal", "event_ordinal", "provider_sequence_num"))):
                if at_checkpoint:
                    raise RuntimeError(f"canonical_book_checkpoint_source_scope_mismatch: checkpoint_id={checkpoint['id']}")
                continue
            matches_state = (source["payload"]["after_state_hash"] == checkpoint["state_hash"]
                             and source["payload"]["validity_interval_id"] == checkpoint["validity_interval_id"]
                             and source["payload"]["product_definition_version_id"] == checkpoint["product_definition_version_id"])
            if at_checkpoint:
                earlier.append(identity)
                earlier_match |= matches_state
            elif matches_state:
                matching_later.append(identity)
        if not earlier_match and not matching_later:
            raise RuntimeError(f"canonical_book_checkpoint_source_state_missing: checkpoint_id={checkpoint['id']}")
        # Existing proofs retain their former source set. Add a later exact
        # witness only when earlier canonical state could not prove this checkpoint.
        retained.update(earlier)
        if not earlier_match:
            retained.update(matching_later)
        if check_budget is not None:
            check_budget()
        byte_verifier.verify(checkpoint["object_key"], checkpoint["object_sha256"], expected_bytes=checkpoint["byte_count"])
        restore_book_checkpoint_parquet(object_store.local_path(checkpoint["object_key"]), expected=checkpoint,
            opening=opening, definition_id=position["definition_id"], contract=contract, check_budget=check_budget)
        dependencies[checkpoint["id"]] = {"target_kind": "book_checkpoint", "target_id": checkpoint["id"],
            "object_key": checkpoint["object_key"], "object_sha256": checkpoint["object_sha256"]}
    if wanted is not None and set(dependencies) != wanted:
        raise RuntimeError("canonical_book_checkpoint_bound_coverage_missing")
    return ([dependencies[identity] for identity in sorted(dependencies)],
            [sources[identity] for identity in sorted(retained)])
