"""Read-only canonical retention inventory and pressure planning.

Plans are observations, never reusable deletion authority. This boundary reads
catalogs and filesystem capacity only: no mkdir, archive decode, seal, or DDL.
"""
from __future__ import annotations

from dataclasses import asdict
from datetime import date, timedelta
from pathlib import Path
from time import monotonic

from sqlalchemy import text

from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
from core.storage_mounts import (
    StorageMountError, inspect_filesystem, require_configured_archive_mount,
)
from portal.backend.db.fact_storage_schema import fact_partition_name
from ._shared import db
from .cold_history import cold_layout_active
from .fact_archival import (
    FACT_ARCHIVE_VERIFIER_VERSION, _partition_manifest_set_hash, _unverified_batch_suffix, _unverified_page,
)
from .fact_reclamation import unproven_reclamation_fact_types


def archive_admission_blockers(*, policy, filesystem, publication=True, book_publication=False):
    if filesystem["status"] != "available":
        return ["archive_mount_unavailable"]
    blockers = ["archive_mount_read_only"] if filesystem["read_only"] else []
    if not publication:
        return blockers
    largest = policy.max_page_logical_bytes
    if book_publication:
        from market_data.book_segments import MAX_BYTES
        largest = max(largest, MAX_BYTES)
    reserve = 4 * largest
    if filesystem["available_bytes"] < policy.archive_min_free_bytes:
        blockers.append("archive_free_reserve_reached")
    elif filesystem["available_bytes"] < policy.archive_min_free_bytes + reserve:
        blockers.append("archive_publication_headroom_insufficient")
    budget = policy.archive_filesystem_budget_bytes
    if budget is not None:
        if filesystem["used_bytes"] >= budget:
            blockers.append("archive_filesystem_budget_reached")
        elif filesystem["used_bytes"] + reserve > budget:
            blockers.append("archive_publication_budget_insufficient")
    return blockers


# One indexed seek per distinct family, including one overflow witness.
# LIMIT after DISTINCT would still inspect every Fact in a storage day.
FACT_STORAGE_FAMILIES_SQL = """
    WITH RECURSIVE families(fact_type, ordinal) AS (
        (SELECT fact_type, 1 FROM market.fact_versions
         WHERE storage_day=:day ORDER BY fact_type LIMIT 1)
        UNION ALL
        SELECT next_family.fact_type, families.ordinal + 1
        FROM families
        CROSS JOIN LATERAL (
            SELECT fact_type FROM market.fact_versions
            WHERE storage_day=:day AND fact_type > families.fact_type
            ORDER BY fact_type LIMIT 1
        ) AS next_family
        WHERE families.ordinal < 257
    )
    SELECT fact_type FROM families
    UNION SELECT 'market.l2_book' WHERE EXISTS (
        SELECT FROM market.book_segments WHERE storage_day=:day
    )
    ORDER BY fact_type LIMIT 257
"""

RETENTION_SIZE_INVENTORY_QUERY = text("""
    SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date AS database_day,
           pg_database_size(current_database()) AS database_bytes,
           pg_total_relation_size('market.fact_identities') AS global_identity_bytes,
           pg_total_relation_size('market.fact_header_series_days') AS series_day_directory_bytes,
           pg_total_relation_size('market.raw_archive_record_mappings') AS raw_mapping_bytes
""")
RETENTION_PARTITION_TREE_QUERY = text("""
    SELECT tree.relid, pg_total_relation_size(tree.relid) AS bytes
    FROM pg_partition_tree('market.fact_versions'::regclass) AS tree
    LIMIT :limit
""")
COLD_RETIREMENT_ORDER_BLOCKER = "cold_fact_retirement_requires_oldest_day"
VERIFICATION_PAGE_BLOCKER = "canonical_archive_partition_page_budget_exceeded"
VERIFICATION_OBJECT_BLOCKER = "archive_verification_object_budget_exceeded"
VERIFICATION_BYTE_BLOCKER = "archive_verification_byte_budget_exceeded"
_COLD_RETIREMENT_ORDER_QUERY = text("""
    SELECT (SELECT storage_day FROM market.fact_header_partitions ORDER BY storage_day LIMIT 1)
               AS oldest_header_day,
           market.fact_header_legacy_end_day() IS NOT NULL AS legacy_header_present
""")
RETENTION_PROGRESS_QUERY = text("""
    SELECT storage_day,state,expected_rows,manifest_set_hash FROM market.fact_retention_partitions
    WHERE state <> 'reclaimed' ORDER BY storage_day LIMIT :limit
""")
_COLD_RETENTION_PROGRESS_QUERY = text("""
    SELECT partition.storage_day,partition.state,partition.expected_rows,partition.manifest_set_hash
    FROM market.fact_retention_partitions AS partition
    WHERE partition.state <> 'reclaimed'
      AND NOT EXISTS (
          SELECT FROM market.cold_fact_retired_days AS retired WHERE retired.storage_day=partition.storage_day
      )
    ORDER BY partition.storage_day LIMIT :limit
""")
RETENTION_PHYSICAL_CHILDREN_QUERY = text("""
    SELECT child.relname,pg_total_relation_size(child.oid) AS bytes
    FROM pg_inherits JOIN pg_class AS child ON child.oid=inhrelid
    WHERE inhparent='market.fact_hot_payloads'::regclass
    ORDER BY child.relname LIMIT :limit
""")
RETENTION_PAGE_COUNTS_QUERY = text("""
    SELECT count(*) AS page_count,coalesce(sum(pages.row_count),0) AS archived_rows,
           coalesce(sum(pages.byte_count),0) AS canonical_page_bytes,
           count(receipts.manifest_id) AS verified_page_count
    FROM market.fact_archive_manifests AS pages
    LEFT JOIN market.fact_archive_verifications AS receipts
      ON receipts.manifest_id=pages.id AND receipts.verifier_version=:version
    WHERE pages.storage_day=:day
""")


class PostgresCanonicalFactRetentionRepository:
    def __init__(self, *, database=db):
        self.database = database

    def check_selected_verification_page(self, day, page, *, statement_timeout_ms):
        with self.database.session() as session:
            session.execute(text("SET TRANSACTION READ ONLY"))
            session.execute(text("SELECT set_config('statement_timeout',:value,true)"),
                            {"value": str(statement_timeout_ms)})
            _unverified_page(session, day, page)

    def selected_verification_batch_suffix(self, day, pages, *, statement_timeout_ms):
        with self.database.session() as session:
            session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            session.execute(text("SELECT set_config('statement_timeout',:value,true)"),
                            {"value": str(statement_timeout_ms)})
            return _unverified_batch_suffix(session, day, pages)

    def _inventory(self, policy: CanonicalFactRetentionPolicy, *, after_storage_day: date | None):
        deadline = monotonic() + policy.max_plan_seconds
        with self.database.session() as session:
            # A metadata snapshot does not need the mutation/pin fence. Concurrent
            # physical changes can invalidate sizes and require a fresh plan;
            # execution must always repeat its own fenced admission.
            session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            def query(statement, params=None):
                remaining_ms = int((deadline - monotonic()) * 1000)
                if remaining_ms <= 0:
                    raise RuntimeError("canonical_retention_plan_budget_exceeded: retry with a smaller candidate page or explicitly reviewed limits")
                session.execute(text("SELECT set_config('statement_timeout', :timeout, true)"),
                                {"timeout": str(min(policy.plan_statement_timeout_ms, remaining_ms))})
                return session.execute(statement, params or {})

            sizes = dict(query(RETENTION_SIZE_INVENTORY_QUERY).mappings().one())
            # A partitioned parent has no heap or index storage of its own.
            # Include every node once; each physical relation total includes its
            # indexes and TOAST. Header history survives hot-payload reclamation.
            headers = list(query(RETENTION_PARTITION_TREE_QUERY, {
                "limit": policy.max_inventory_partitions + 2,
            }).mappings())
            # The tree includes its root in addition to the configured children.
            if len(headers) > policy.max_inventory_partitions + 1:
                raise RuntimeError("canonical_retention_inventory_budget_exceeded: no partial storage total is reported")
            sizes["canonical_header_bytes"] = sum(int(row["bytes"]) for row in headers)
            cold_layout = cold_layout_active(session)
            # Use the global header registry, not the cursor-filtered payload
            # candidates. The writer still rechecks ordering under its fence.
            if cold_layout:
                sizes.update(query(_COLD_RETIREMENT_ORDER_QUERY).mappings().one())
            progress_query = _COLD_RETENTION_PROGRESS_QUERY if cold_layout else RETENTION_PROGRESS_QUERY
            partitions = [dict(row) for row in query(progress_query, {
                "limit": policy.max_inventory_partitions + 1,
            }).mappings()]
            physical = list(query(RETENTION_PHYSICAL_CHILDREN_QUERY, {
                "limit": policy.max_inventory_partitions + 1,
            }).mappings())
            if max(len(partitions), len(physical)) > policy.max_inventory_partitions:
                raise RuntimeError("canonical_retention_inventory_budget_exceeded: no partial storage total is reported")
            by_name = {row["relname"]: int(row["bytes"]) for row in physical}
            if set(by_name) != {fact_partition_name(row["storage_day"]) for row in partitions}:
                raise RuntimeError("canonical_retention_inventory_changed: progress and physical partitions disagree; retry and inspect cutover if persistent")
            from .book_segments import body_relation
            bodies = {row.relname: int(row.size) for row in query(text("""
                SELECT c.relname,pg_total_relation_size(c.oid) AS size
                FROM pg_inherits h JOIN pg_class c ON h.inhrelid=c.oid
                WHERE h.inhparent=to_regclass('market.book_segment_bodies') LIMIT :bound
            """), {"bound": policy.max_inventory_partitions+1})}
            sizes["hot_payload_bytes"] = sum(by_name.values()) + sum(bodies.values())
            sizes["hot_partition_count"] = len(partitions)
            for row in partitions:
                name = body_relation(row["storage_day"]).split(".")[1]
                row["managed_book"] = name in bodies
                row["hot_payload_bytes"] = by_name[fact_partition_name(row["storage_day"])] + bodies.pop(name, 0)
            if bodies:
                raise RuntimeError("canonical_retention_book_partition_unowned")
            candidates = [row for row in partitions
                          if after_storage_day is None or row["storage_day"] > after_storage_day]
            deferred = len(candidates) > policy.max_candidate_partitions
            candidates = candidates[:policy.max_candidate_partitions]
            from ...market.book_projection import VERIFIER_VERSION as book_version
            for row in candidates:
                row["fact_types"] = list(query(
                    text(FACT_STORAGE_FAMILIES_SQL), {"day": row["storage_day"]}
                ).scalars())
                row.update(query(RETENTION_PAGE_COUNTS_QUERY, {
                    "day": row["storage_day"], "version": FACT_ARCHIVE_VERIFIER_VERSION,
                }).mappings().one())
                if row["managed_book"]:
                    if row["state"] in {"sealed","verified"} and row["archived_rows"] == row["expected_rows"]:
                        row.update(query(text("""
                            SELECT count(*) AS spans, COALESCE(sum(s.byte_count),0) AS span_bytes,
                                   count(c.manifest_id) AS certified
                            FROM market.book_segments s
                            LEFT JOIN market.book_segment_certificates c ON c.manifest_id=s.manifest_id
                              AND c.digest=s.digest AND c.verifier_version=:v WHERE s.storage_day=:day
                        """), {"v": book_version, "day": row["storage_day"]}).mappings().one())
                if len(row["fact_types"]) > 256:
                    raise RuntimeError(f"canonical_retention_family_budget_exceeded: storage_day={row['storage_day']}")
            return {**sizes, "partitions": candidates, "cold_layout": cold_layout,
                    "next_after_storage_day": candidates[-1]["storage_day"] if deferred else None}

    @staticmethod
    def _filesystem(storage_root: Path):
        root = Path(storage_root).expanduser().resolve()
        try:
            # In dedicated-HDD mode validate both the configured UUID and the
            # requested path. Development mode still reports capacity without
            # creating a previously absent directory.
            admitted = require_configured_archive_mount(root, require_writable=False)
            evidence = admitted or inspect_filesystem(root, require_writable=False)
            return {"status": "available", "requested_path": str(root), **asdict(evidence)}
        except StorageMountError as exc:
            return {"status": "unavailable", "path": str(root), "error": str(exc)}

    def plan(self, *, policy: CanonicalFactRetentionPolicy, storage_root: Path,
             after_storage_day: date | None = None):
        if after_storage_day is not None and type(after_storage_day) is not date:
            raise ValueError("canonical_retention_cursor_invalid: expected a storage date")
        inventory = self._inventory(policy, after_storage_day=after_storage_day)
        filesystem = self._filesystem(storage_root)
        return self._build_plan(policy=policy, inventory=inventory, filesystem=filesystem)

    @staticmethod
    def _build_plan(*, policy, inventory, filesystem):
        today = inventory["database_day"]
        cold_layout = inventory.get("cold_layout", False)
        oldest_header_day = inventory["oldest_header_day"] if cold_layout else None
        legacy_header_present = cold_layout and inventory["legacy_header_present"]
        hot_budget = policy.hot_payload_budget_bytes
        hot_excess = max(0, inventory["hot_payload_bytes"] - hot_budget) if hot_budget is not None else None
        hot_pressure = hot_budget is not None and inventory["hot_payload_bytes"] >= hot_budget
        archive_budget = policy.archive_filesystem_budget_bytes
        archive_excess = None
        archive_blockers = archive_admission_blockers(policy=policy, filesystem=filesystem)
        if filesystem["status"] == "available" and archive_budget is not None:
            archive_excess = max(0, filesystem["used_bytes"] - archive_budget)
        actions = []
        for row in inventory["partitions"]:
            day = row["storage_day"]
            window = policy.hot_window_days(row["fact_types"])
            cutoff = today - timedelta(days=window)
            blockers = []
            if day >= today:
                blockers.append("active_or_future_storage_day")
            elif day >= cutoff:
                blockers.append("hot_window_not_elapsed")
            unsupported = unproven_reclamation_fact_types(row["fact_types"])
            if unsupported:
                blockers.append("canonical_dependency_proof_required")
            if row["state"] == "open":
                action = "seal_partition"
            elif row["state"] == "sealed":
                if row["archived_rows"] > row["expected_rows"]:
                    raise RuntimeError(f"canonical_retention_progress_invalid: storage_day={day} archived rows exceed sealed rows")
                action = ("stage_page" if row["archived_rows"] < row["expected_rows"]
                          else "verify_page" if row["verified_page_count"] < row["page_count"]
                          else "verify_partition")
            elif row["state"] == "verified":
                if row["archived_rows"] != row["expected_rows"]:
                    raise RuntimeError(f"canonical_retention_progress_invalid: storage_day={day} verified source coverage disagrees")
                stale = (row["verified_page_count"] != row["page_count"]
                         or row.get("certified", 0) != row.get("spans", 0)
                         or (row["page_count"] == 0 and not row.get("managed_book")
                             and row["manifest_set_hash"] != _partition_manifest_set_hash(day, 0, [])))
                action = "restart_verification" if stale else "reclaim_partition"
            else:
                raise RuntimeError(f"canonical_retention_progress_invalid: storage_day={day} state={row['state']}")
            # Unique manifest object keys give a cheap, exact lower bound.
            # Never count the same raw/checkpoint dependency per reference.
            # Passing this screen does not qualify the actual dependency set.
            page_bytes = int(row.get("canonical_page_bytes", 0))
            if action in {"verify_partition", "reclaim_partition"}:
                if row["page_count"] > policy.max_verification_pages:
                    blockers.append(VERIFICATION_PAGE_BLOCKER)
                if row["page_count"] + row.get("spans", 0) > policy.max_verification_objects:
                    blockers.append(VERIFICATION_OBJECT_BLOCKER)
                if page_bytes + row.get("span_bytes", 0) > policy.max_verification_bytes:
                    blockers.append(VERIFICATION_BYTE_BLOCKER)
            if action == "reclaim_partition" and (
                    legacy_header_present or (oldest_header_day is not None and day > oldest_header_day)):
                blockers.append(COLD_RETIREMENT_ORDER_BLOCKER)
            # Lack of HDD headroom blocks publication, not byte-preserving
            # reclamation of an already verified copy. Every action still
            # requires an available writable archive mount before execution.
            publishing_book = (action == "verify_partition" and row.get("spans", 0) > row.get("certified", 0))
            if publishing_book:
                blockers.extend(archive_admission_blockers(
                    policy=policy, filesystem=filesystem, book_publication=True))
            else:
                blockers.extend(item for item in archive_blockers if action in {"seal_partition", "stage_page"}
                                or item in {"archive_mount_unavailable", "archive_mount_read_only"})
            actions.append({
                "action": action, "storage_day": day.isoformat(), "state": row["state"],
                "fact_types": row["fact_types"], "unproven_fact_types": unsupported,
                "hot_window_days": window, "eligible_before": cutoff.isoformat(),
                "window_elapsed_on": (day + timedelta(days=window + 1)).isoformat(),
                "eligible": not blockers, "blockers": blockers,
                "requires_execution_recheck": True,
                "hot_payload_bytes": row["hot_payload_bytes"],
                "expected_rows": row["expected_rows"], "archived_rows": int(row["archived_rows"]),
                "page_count": int(row["page_count"]), "verified_page_count": int(row["verified_page_count"]),
                "manifest_set_hash": row.get("manifest_set_hash"),
                "canonical_page_bytes": page_bytes,
                "book_segments": row.get("spans", 0), "book_verified": row.get("certified", 0),
                "book_bytes": int(row.get("span_bytes", 0)),
            })
        if hot_pressure:
            actions.sort(key=lambda row: (row["action"] != "reclaim_partition", not row["eligible"], row["storage_day"]))
        pressure_actions = []
        if hot_pressure:
            pressure_actions.append("prioritize_verified_window_eligible_hot_reclamation")
        if archive_blockers:
            pressure_actions.append("restore_archive_mount_or_add_archive_headroom_before_publication")
        if hot_pressure or archive_blockers:
            pressure_actions.append("operator_review_required_if_safe_work_cannot_restore_headroom")
        cursor = inventory["next_after_storage_day"]
        return {
            "schema_version": "market.canonical_retention_plan.v1",
            "database_day": today.isoformat(), "policy": policy.to_dict(),
            "execution_available": True,
            "cold_layout": cold_layout,
            "oldest_header_day": oldest_header_day.isoformat() if oldest_header_day else None,
            "execution_enabled": policy.execution_enabled,
            "execution_blockers": [] if policy.execution_enabled else ["canonical_retention_execution_disabled"],
            "inventory": {name: inventory[name] for name in (
                "database_bytes", "canonical_header_bytes", "global_identity_bytes", "series_day_directory_bytes", "raw_mapping_bytes", "hot_payload_bytes", "hot_partition_count")},
            "archive_filesystem": filesystem,
            "pressure": {"hot_payload_excess_bytes": hot_excess,
                         "hot_payload_budget_reached": hot_pressure,
                         "archive_filesystem_excess_bytes": archive_excess,
                         "archive_write_blockers": archive_blockers, "actions": pressure_actions,
                         "may_override_hot_windows_or_evidence_checks": False,
                         "may_change_ingestion_policy": False},
            "actions": actions, "candidate_count": len(actions),
            "eligible_count": sum(row["eligible"] for row in actions),
            "next_after_storage_day": cursor.isoformat() if cursor else None,
            "candidate_scan_complete": cursor is None,
            "metadata_eligible_reclaim_bytes": sum(row["hot_payload_bytes"] for row in actions
                if row["eligible"] and row["action"] == "reclaim_partition"),
        }


canonical_fact_retention_repository = PostgresCanonicalFactRetentionRepository()


def require_hot_window_elapsed(session, partition, *, policy: CanonicalFactRetentionPolicy):
    """Repeat family/window admission under the partition owner's row lock."""
    day = partition["storage_day"]
    today = session.execute(text("SELECT (clock_timestamp() AT TIME ZONE 'UTC')::date")).scalar_one()
    families = session.execute(
        text(FACT_STORAGE_FAMILIES_SQL), {"day": day}
    ).scalars().all()
    if len(families) > 256:
        raise RuntimeError(f"canonical_retention_family_budget_exceeded: storage_day={day}")
    unsupported = unproven_reclamation_fact_types(families)
    if unsupported:
        raise RuntimeError(f"canonical_retention_dependency_proof_required: storage_day={day} fact_types={unsupported}")
    cutoff = today - timedelta(days=policy.hot_window_days(families))
    if day >= cutoff:
        raise RuntimeError(f"canonical_retention_hot_window_not_elapsed: storage_day={day} eligible_before={cutoff}")
    return cutoff
