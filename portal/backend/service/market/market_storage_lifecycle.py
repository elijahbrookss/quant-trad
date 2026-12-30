"""Scheduled, pin-safe storage lifecycle for continuous market data."""

from __future__ import annotations

import hashlib
import json
import logging
import re
import socket
import threading
from collections import defaultdict
from contextlib import ExitStack
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from time import monotonic
from typing import Any, Mapping, Optional, Sequence

from market_data.archive import (
    FilesystemRawArchiveObjectStore,
    publish_compacted_raw_archives,
)
from core.execution_control import ExecutionCancelledError, ExecutionControl, controlled_execution
from core.market_storage_lifecycle import (
    MARKET_STORAGE_LIFECYCLE_POLICY_VERSION,
    MarketStorageLifecyclePolicy,
)

from ..storage.repos.market_lifecycle import (
    MarketArchiveWitnessLimitExceeded,
    MarketStorageLifecycleBusyError,
    PostgresMarketStorageLifecycleRepository,
    lifecycle_operation_id,
    market_storage_lifecycle_repository,
)
from ..storage.repos.market_structure import (
    PostgresMarketStructureRepository,
    market_structure_repository,
)
from ..storage.repos.fact_retention import canonical_fact_retention_repository
from ..storage_management import StorageConflict
from .market_structure_service import DEFAULT_STORAGE_ROOT, MarketStructureService
from .canonical_retention import CanonicalFactRetentionExecutor
from ..storage.history_policy import require_saved_history_policy, saved_canonical_policy


logger = logging.getLogger(__name__)


def _utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class MarketStorageLifecycleService:
    """Plan bounded raw and canonical work under each owner's existing fence."""

    def __init__(
        self,
        *,
        lifecycle_repository: PostgresMarketStorageLifecycleRepository = (
            market_storage_lifecycle_repository
        ),
        market_repository: PostgresMarketStructureRepository = (
            market_structure_repository
        ),
        canonical_repository=canonical_fact_retention_repository,
        canonical_executor=None,
        use_saved_history_policy=False,
    ) -> None:
        self.lifecycle_repository = lifecycle_repository
        self.market_repository = market_repository
        self.canonical_repository = canonical_repository
        self.use_saved_history_policy = use_saved_history_policy
        self.canonical_executor = canonical_executor or CanonicalFactRetentionExecutor(
            repository=canonical_repository, use_saved_history_policy=use_saved_history_policy)

    def _canonical_policy(self, policy, storage_root):
        if not self.use_saved_history_policy:
            return policy
        canonical, _ = saved_canonical_policy(self.canonical_repository.database,
            policy=policy.canonical_retention, storage_root=storage_root)
        return replace(policy, canonical_retention=canonical)

    def plan(
        self,
        *,
        policy: MarketStorageLifecyclePolicy,
        now: Optional[datetime] = None,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        canonical_after_storage_day: date | None = None,
    ) -> dict[str, Any]:
        policy = self._canonical_policy(policy, storage_root)
        observed_at = _utc(now or datetime.now(UTC))
        canonical = self.canonical_repository.plan(
            policy=policy.canonical_retention, storage_root=storage_root,
            after_storage_day=canonical_after_storage_day,
        )
        return self._assemble_plan(policy=policy, observed_at=observed_at, canonical=canonical)

    def _assemble_plan(self, *, policy, observed_at, canonical, defer_witness_limits=False,
                       raw_admitted=True):
        compactions = (
            self._plan_compactions(policy=policy, now=observed_at)
            if raw_admitted and policy.archive_compaction_enabled
            else []
        )
        planning_failures = []
        try:
            archive_expirations = (
                self._plan_archive_expirations(policy=policy, now=observed_at)
                if raw_admitted and policy.archive_expiration_enabled
                else []
            )
        except MarketArchiveWitnessLimitExceeded as exc:
            if not defer_witness_limits:
                raise
            # No partial expiration plan becomes deletion authority. Independent
            # canonical archival may continue after the raw fence is released.
            archive_expirations = []
            planning_failures.append({
                "action": "archive_expiration_plan", "status": "failed", "error": str(exc),
            })
            logger.warning("market_archive_expiration_plan_limited | error=%s", exc)
        chunk_compressions: list[dict[str, Any]] = []
        chunk_expirations: list[dict[str, Any]] = []
        actions = [
            *compactions,
            *archive_expirations,
            *chunk_compressions,
            *chunk_expirations,
        ]
        return {
            "schema_version": "market.storage_lifecycle_plan.v1",
            "policy": policy.to_dict(),
            "observed_at": observed_at.isoformat(),
            "execution_enabled": policy.execution_enabled,
            "canonical_retention": canonical,
            "summary": {
                "action_count": len(actions),
                "eligible_count": sum(bool(item["eligible"]) for item in actions),
                "blocked_count": sum(not bool(item["eligible"]) for item in actions),
                "archive_compaction_count": len(compactions),
                "archive_expiration_count": len(archive_expirations),
                "canonical_candidate_count": len(canonical["actions"]),
                "canonical_execution_available": canonical["execution_available"],
                "chunk_compression_count": len(chunk_compressions),
                "chunk_expiration_count": len(chunk_expirations),
                "estimated_reclaim_bytes": sum(
                    int(item.get("estimated_reclaim_bytes") or 0)
                    for item in [*archive_expirations, *chunk_expirations]
                    if item["eligible"]
                ),
            },
            "archive_compactions": compactions,
            "archive_expirations": archive_expirations,
            "planning_failures": planning_failures,
            "chunk_compressions": chunk_compressions,
            "chunk_expirations": chunk_expirations,
        }

    def run(
        self,
        *,
        policy: MarketStorageLifecyclePolicy,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        execute: bool = False,
        owner_id: Optional[str] = None,
        now: Optional[datetime] = None,
        canonical_after_storage_day: date | None = None,
        cancelled=None,
        progress=None,
        _between_pages=None,
    ) -> dict[str, Any]:
        policy = self._canonical_policy(policy, storage_root)
        requested_execute = bool(execute)
        if requested_execute and not policy.execution_enabled:
            raise ValueError(
                "market_storage_lifecycle_execution_not_enabled: "
                "enable the policy only after reviewing a dry-run plan"
            )
        if not requested_execute:
            plan = self.plan(policy=policy, now=now, storage_root=storage_root,
                             canonical_after_storage_day=canonical_after_storage_day)
            return {
                "schema_version": "market.storage_lifecycle_run.v1",
                "status": "dry_run",
                "plan": plan,
                "outcomes": [],
                "failure_count": 0,
            }

        owner = str(
            owner_id
            or f"market-lifecycle:{socket.gethostname()}:{threading.get_native_id()}"
        )
        outcomes: list[dict[str, Any]] = []
        # Capacity/family scans are observations, not destructive authority.
        # Keep them outside the raw-expiry exclusive fence. Raw action planning
        # retains its previous lock scope; final canonical execution will own
        # its separate shared-verification/exclusive-handoff phases.
        canonical = self.canonical_repository.plan(
            policy=policy.canonical_retention, storage_root=storage_root,
            after_storage_day=canonical_after_storage_day,
        )
        raw_admitted = False
        with ExitStack() as raw_phase:
            try:
                raw_phase.enter_context(self.lifecycle_repository.lifecycle_lock(owner_id=owner))
            except MarketStorageLifecycleBusyError:
                # Only refused admission can defer the raw phase. Errors after
                # entry, including after a mutation or during unlock, still fail.
                plan = self._assemble_plan(
                    policy=policy, observed_at=_utc(now or datetime.now(UTC)),
                    canonical=canonical, raw_admitted=False,
                )
                plan["raw_phase"] = {"status": "deferred", "reason": "lifecycle_busy",
                                     "applied_action_count": 0}
                outcomes.append({"action": "raw_lifecycle_admission", "status": "deferred",
                                 "reason": "lifecycle_busy"})
            else:
                raw_admitted = True
                plan = self._assemble_plan(
                    policy=policy, observed_at=_utc(now or datetime.now(UTC)),
                    canonical=canonical, defer_witness_limits=True,
                )
                plan["raw_phase"] = {"status": "admitted"}
                outcomes.extend(plan["planning_failures"])
                store = None
                if any(item["eligible"] for item in [*plan["archive_compactions"], *plan["archive_expirations"]]):
                    store = FilesystemRawArchiveObjectStore(Path(storage_root).expanduser().resolve() / "objects")
                for item in plan["archive_compactions"]:
                    if item["eligible"]:
                        outcomes.append(
                            self._execute_compaction(item=item, store=store)
                        )
                for item in plan["archive_expirations"]:
                    if item["eligible"]:
                        outcomes.append(
                            self._execute_archive_expiration(item=item, store=store)
                        )
                for item in plan["chunk_compressions"]:
                    if item["eligible"]:
                        outcomes.append(self._execute_chunk_compression(item=item))
                for item in plan["chunk_expirations"]:
                    if item["eligible"]:
                        outcomes.append(self._execute_chunk_expiration(item=item))
        # The archive owner takes a SHARED raw-evidence fence and the reclaimer
        # later tries an EXCLUSIVE handoff. Never invoke either while the raw
        # lifecycle connection above still owns its exclusive session lock.
        # A busy admission applied no raw actions. Like an idle turn, a turn
        # earned by a later page takes its own admission and shared fences.
        canonical_run = {"status": "disabled", "outcomes": [], "failure_count": 0}
        if policy.canonical_retention.execution_enabled:
            canonical_run = self.canonical_executor.run(
                policy=policy.canonical_retention, storage_root=storage_root, execute=True,
                after_storage_day=canonical_after_storage_day,
                cancelled=cancelled, progress=progress,
                **({"_between_pages": _between_pages} if _between_pages
                   and not any(row.get("status") == "failed" for row in outcomes) else {}),
            )
            outcomes.extend(canonical_run["outcomes"])
        failures = [item for item in outcomes if item.get("status") == "failed"]
        status = "degraded" if failures else "completed" if raw_admitted else "deferred"
        logger.log(
            logging.ERROR if failures else logging.INFO,
            "market_storage_lifecycle_run_finished | owner_id=%s status=%s "
            "outcomes=%s failures=%s",
            owner,
            status,
            len(outcomes),
            len(failures),
        )
        return {
            "schema_version": "market.storage_lifecycle_run.v1",
            "status": status,
            "plan": plan,
            "outcomes": outcomes,
            "failure_count": len(failures),
            "canonical_retention": canonical_run,
        }

    def run_canonical_action(
        self,
        *,
        policy: MarketStorageLifecyclePolicy,
        storage_day: date,
        expected_action: str,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        execute: bool = False,
        cancelled=None,
        progress=None,
        verification_pages: int | None = None,
        verification_page=None,
        verification_batch=None,
        verification_bytes: int | None = None,
        verification_objects: int | None = None,
        manifest_set_hash: str | None = None,
    ) -> dict[str, Any]:
        """Run one exact canonical action without raw/history/recovery work."""
        policy = self._canonical_policy(policy, storage_root)
        return self.canonical_executor.run_selected(
            policy=policy.canonical_retention,
            storage_root=storage_root,
            storage_day=storage_day,
            expected_action=expected_action,
            execute=execute,
            cancelled=cancelled,
            progress=progress,
            verification_pages=verification_pages,
            **({"verification_page": verification_page} if verification_page is not None else {}),
            **{key: value for key, value in (
                ("verification_bytes", verification_bytes), ("verification_objects", verification_objects),
                ("manifest_set_hash", manifest_set_hash), ("verification_batch", verification_batch),
            ) if value is not None},
        )

    def _plan_compactions(
        self, *, policy: MarketStorageLifecyclePolicy, now: datetime
    ) -> list[dict[str, Any]]:
        minimum_age = timedelta(minutes=policy.compaction_min_age_minutes)
        rows = self.lifecycle_repository.list_compaction_manifests(
            older_than=now - minimum_age
        )
        grouped: dict[tuple[str, str, int, datetime], list[dict[str, Any]]] = (
            defaultdict(list)
        )
        for row in rows:
            received = _utc(row["first_received_at"])
            partition_hour = received.replace(minute=0, second=0, microsecond=0)
            # Wait for the receive-hour to settle instead of repeatedly rewriting
            # its replacement as new small segments arrive during the same hour.
            if partition_hour + timedelta(hours=1) + minimum_age > now:
                continue
            grouped[
                (
                    str(row["definition_id"]),
                    str(row["session_id"]),
                    int(row["connection_epoch"]),
                    partition_hour,
                )
            ].append(row)

        planned: list[dict[str, Any]] = []
        for key in sorted(grouped):
            candidates = sorted(
                grouped[key],
                key=lambda item: (int(item["first_receive_ordinal"]), str(item["id"])),
            )
            run: list[dict[str, Any]] = []
            run_bytes = 0
            for candidate in candidates:
                contiguous = not run or (
                    int(run[-1]["last_receive_ordinal"]) + 1
                    == int(candidate["first_receive_ordinal"])
                )
                fits = run_bytes + int(candidate["byte_count"]) <= policy.compaction_target_bytes
                if run and (not contiguous or not fits):
                    self._append_compaction_plan(
                        planned=planned,
                        rows=run,
                        policy=policy,
                        partition_hour=key[3],
                    )
                    run = []
                    run_bytes = 0
                run.append(candidate)
                run_bytes += int(candidate["byte_count"])
            self._append_compaction_plan(
                planned=planned,
                rows=run,
                policy=policy,
                partition_hour=key[3],
            )
            if len(planned) >= policy.max_compaction_groups_per_run:
                break
        return planned[: policy.max_compaction_groups_per_run]

    def _append_compaction_plan(
        self,
        *,
        planned: list[dict[str, Any]],
        rows: Sequence[Mapping[str, Any]],
        policy: MarketStorageLifecyclePolicy,
        partition_hour: datetime,
    ) -> None:
        if len(rows) < policy.compaction_min_objects:
            return
        source_ids = [str(row["id"]) for row in rows]
        target_id = "rams_" + hashlib.sha256(
            "|".join(source_ids).encode("utf-8")
        ).hexdigest()
        operation_id = lifecycle_operation_id(
            action="archive_compact",
            target_kind="raw_manifest_set",
            target_id=target_id,
            policy_version=MARKET_STORAGE_LIFECYCLE_POLICY_VERSION,
        )
        if self.lifecycle_repository.operation_completed(operation_id=operation_id):
            return
        planned.append(
            {
                "action": "archive_compact",
                "operation_id": operation_id,
                "target_kind": "raw_manifest_set",
                "target_id": target_id,
                "eligible": True,
                "blockers": [],
                "definition_id": str(rows[0]["definition_id"]),
                "session_id": str(rows[0]["session_id"]),
                "connection_epoch": int(rows[0]["connection_epoch"]),
                "partition_hour": partition_hour.isoformat(),
                "source_manifest_ids": source_ids,
                "source_object_keys": [str(row["object_key"]) for row in rows],
                "source_object_sha256": [str(row["object_sha256"]) for row in rows],
                "source_bytes": sum(int(row["byte_count"]) for row in rows),
                "source_record_count": sum(int(row["record_count"]) for row in rows),
            }
        )

    def _plan_archive_expirations(
        self, *, policy: MarketStorageLifecyclePolicy, now: datetime
    ) -> list[dict[str, Any]]:
        cutoffs = {
            "raw_trade": now - timedelta(days=policy.raw_trade_archive_days),
            "raw_l2": now - timedelta(days=policy.raw_l2_archive_days),
            "book_checkpoint": now
            - timedelta(days=policy.book_checkpoint_archive_days),
            "compacted_source": now
            - timedelta(hours=policy.compacted_source_grace_hours),
        }
        rows = self.lifecycle_repository.list_archive_expiration_candidates(
            raw_trade_cutoff=cutoffs["raw_trade"],
            raw_l2_cutoff=cutoffs["raw_l2"],
            checkpoint_cutoff=cutoffs["book_checkpoint"],
            compacted_source_cutoff=cutoffs["compacted_source"],
            limit=policy.max_archive_expirations_per_run,
        )
        planned: list[dict[str, Any]] = []
        for row in rows:
            channels = tuple(row.get("channels") or ())
            if row.get("replacement_manifest_id") and row.get("compacted_at"):
                reason = "compacted_source_replaced"
                cutoff = cutoffs["compacted_source"]
            elif str(row["target_kind"]) == "book_checkpoint":
                reason = "book_checkpoint_retention_elapsed"
                cutoff = cutoffs["book_checkpoint"]
            elif "level2" in channels:
                reason = "raw_l2_retention_elapsed"
                cutoff = cutoffs["raw_l2"]
            else:
                reason = "raw_trade_retention_elapsed"
                cutoff = cutoffs["raw_trade"]
            blockers = []
            if int(row.get("explicit_pin_count") or 0):
                blockers.append("explicit_retention_pin")
            if int(row.get("dataset_pin_count") or 0):
                blockers.append("frozen_dataset_pin")
            canonical_held = int(row.get("canonical_dependency_count") or 0) > 0
            if canonical_held:
                blockers.append("canonical_archive_dependency")
            backlog = row.get("canonical_backlog_present", False)
            if backlog is None and not canonical_held:
                raise RuntimeError(
                    "market_storage_lifecycle_backlog_unverified: "
                    f"kind={row['target_kind']} id={row['target_id']}"
                )
            if bool(backlog):
                blockers.append("canonical_hot_backlog")
            target_id = str(row["target_id"])
            operation_id = lifecycle_operation_id(
                action="archive_expire",
                target_kind=str(row["target_kind"]),
                target_id=target_id,
                policy_version=MARKET_STORAGE_LIFECYCLE_POLICY_VERSION,
            )
            planned.append(
                {
                    "action": "archive_expire",
                    "operation_id": operation_id,
                    "target_kind": str(row["target_kind"]),
                    "target_id": target_id,
                    "eligible": not blockers,
                    "blockers": blockers,
                    "reason": reason,
                    "cutoff_at": cutoff.isoformat(),
                    "effective_at": _utc(row["effective_at"]).isoformat(),
                    "object_key": str(row["object_key"]),
                    "object_sha256": str(row["object_sha256"]),
                    "estimated_reclaim_bytes": int(row["byte_count"]),
                    "replacement_manifest_id": (
                        str(row["replacement_manifest_id"])
                        if row.get("replacement_manifest_id")
                        else None
                    ),
                }
            )
        return planned

    def _execute_compaction(
        self,
        *,
        item: Mapping[str, Any],
        store: FilesystemRawArchiveObjectStore,
    ) -> dict[str, Any]:
        evidence = {
            "definition_id": item["definition_id"],
            "session_id": item["session_id"],
            "connection_epoch": item["connection_epoch"],
            "source_manifest_ids": list(item["source_manifest_ids"]),
        }
        operation_id = str(item["operation_id"])
        self.lifecycle_repository.append_event(
            operation_id=operation_id,
            action="archive_compact",
            event_type="planned",
            target_kind="raw_manifest_set",
            target_id=str(item["target_id"]),
            evidence=evidence,
        )
        try:
            active = self.market_repository.list_session_manifests(
                definition_id=str(item["definition_id"]),
                session_id=str(item["session_id"]),
            )
            active_by_id = {str(row["id"]): row for row in active}
            sources = [
                active_by_id[str(manifest_id)]
                for manifest_id in item["source_manifest_ids"]
            ]
            paths: list[Path] = []
            for source in sources:
                path = store.local_path(str(source["object_key"]))
                if not path.exists():
                    raise RuntimeError(
                        "market_archive_compaction_source_missing: "
                        f"manifest_id={source['id']}"
                    )
                observed = _file_sha256(path)
                if observed != str(source["object_sha256"]):
                    raise RuntimeError(
                        "market_archive_compaction_source_corrupt: "
                        f"manifest_id={source['id']}"
                    )
                paths.append(path)
            encoded, acknowledgement, records = publish_compacted_raw_archives(
                paths,
                object_store=store,
                temporary_directory=store.root.parent / "tmp",
            )
            commit = self.market_repository.commit_compacted_archive(
                definition_id=str(item["definition_id"]),
                encoded=encoded,
                acknowledgement=acknowledgement,
                records=records,
                source_manifest_ids=list(item["source_manifest_ids"]),
            )
            completed = {
                **evidence,
                "replacement_manifest_id": commit.manifest_id,
                "replacement_object_key": acknowledgement.object_key,
                "replacement_object_sha256": acknowledgement.sha256,
                "record_count": len(records),
                "content_fingerprint": encoded.content_fingerprint,
            }
            self.lifecycle_repository.append_event(
                operation_id=operation_id,
                action="archive_compact",
                event_type="completed",
                target_kind="raw_manifest_set",
                target_id=str(item["target_id"]),
                evidence=completed,
            )
            return {
                "action": "archive_compact",
                "operation_id": operation_id,
                "status": "completed",
                **completed,
            }
        except Exception as exc:  # noqa: BLE001 - persisted lifecycle evidence
            self._record_failure(item=item, error=exc, evidence=evidence)
            return self._failure_outcome(item=item, error=exc)

    def _execute_archive_expiration(
        self, *, item: Mapping[str, Any], store: FilesystemRawArchiveObjectStore,
    ) -> dict[str, Any]:
        try:
            with self.lifecycle_repository.archive_expiration_lock(
                target_kind=str(item["target_kind"]), target_id=str(item["target_id"]),
            ):
                return self._execute_locked_archive_expiration(item=item, store=store)
        except MarketStorageLifecycleBusyError as exc:
            self.lifecycle_repository.append_event(
                operation_id=str(item["operation_id"]), action="archive_expire", event_type="skipped",
                target_kind=str(item["target_kind"]), target_id=str(item["target_id"]),
                reason=str(exc), evidence={"object_key": item["object_key"]},
            )
            logger.info("market_archive_expiration_deferred | target_kind=%s target_id=%s reason=%s",
                        item["target_kind"], item["target_id"], exc)
            return {"action": "archive_expire", "operation_id": str(item["operation_id"]),
                    "status": "skipped", "reason": "canonical_reference_busy"}
        except Exception as exc:
            self._record_failure(item=item, error=exc, evidence={"object_key": item["object_key"]})
            return self._failure_outcome(item=item, error=exc)

    def _execute_locked_archive_expiration(
        self,
        *,
        item: Mapping[str, Any],
        store: FilesystemRawArchiveObjectStore,
    ) -> dict[str, Any]:
        operation_id = str(item["operation_id"])
        evidence = {
            "reason": item["reason"],
            "object_key": item["object_key"],
            "object_sha256": item["object_sha256"],
            "replacement_manifest_id": item.get("replacement_manifest_id"),
        }
        try:
            status = self.lifecycle_repository.archive_target_status(
                target_kind=str(item["target_kind"]),
                target_id=str(item["target_id"]),
            )
            if status["expired"]:
                return {
                    "action": "archive_expire",
                    "operation_id": operation_id,
                    "status": "already_completed",
                }
            if status["pinned"]:
                self.lifecycle_repository.append_event(
                    operation_id=operation_id,
                    action="archive_expire",
                    event_type="skipped",
                    target_kind=str(item["target_kind"]),
                    target_id=str(item["target_id"]),
                    cutoff_at=datetime.fromisoformat(str(item["cutoff_at"])),
                    reason="retention pin appeared after planning",
                    evidence={**evidence, "status": status},
                )
                return {
                    "action": "archive_expire",
                    "operation_id": operation_id,
                    "status": "skipped",
                    "reason": "pinned",
                }
            replacement_id = item.get("replacement_manifest_id")
            if replacement_id:
                replacement = self.lifecycle_repository.archive_target_status(
                    target_kind="raw_manifest",
                    target_id=str(replacement_id),
                )
                replacement_path = store.local_path(str(replacement["object_key"]))
                if replacement["expired"] or not replacement_path.exists():
                    raise RuntimeError(
                        "market_archive_expiration_replacement_unavailable: "
                        f"source={item['target_id']} replacement={replacement_id}"
                    )
                if _file_sha256(replacement_path) != str(
                    replacement["object_sha256"]
                ):
                    raise RuntimeError(
                        "market_archive_expiration_replacement_corrupt: "
                        f"replacement={replacement_id}"
                    )
            recovering = self.lifecycle_repository.operation_started(
                operation_id=operation_id
            )
            self.lifecycle_repository.append_event(
                operation_id=operation_id,
                action="archive_expire",
                event_type="planned",
                target_kind=str(item["target_kind"]),
                target_id=str(item["target_id"]),
                cutoff_at=datetime.fromisoformat(str(item["cutoff_at"])),
                reason=str(item["reason"]),
                evidence=evidence,
            )
            acknowledgement = store.delete_verified(
                object_key=str(item["object_key"]),
                expected_sha256=str(item["object_sha256"]),
                allow_missing=recovering,
            )
            completed = {
                **evidence,
                "deleted_bytes": acknowledgement.byte_count,
                "deleted_at": acknowledgement.deleted_at.isoformat(),
                "recovered_after_prior_plan": acknowledgement.already_absent,
            }
            self.lifecycle_repository.append_event(
                operation_id=operation_id,
                action="archive_expire",
                event_type="completed",
                target_kind=str(item["target_kind"]),
                target_id=str(item["target_id"]),
                cutoff_at=datetime.fromisoformat(str(item["cutoff_at"])),
                reason=str(item["reason"]),
                evidence=completed,
            )
            return {
                "action": "archive_expire",
                "operation_id": operation_id,
                "status": "completed",
                "target_id": item["target_id"],
                **completed,
            }
        except Exception as exc:  # noqa: BLE001 - persisted lifecycle evidence
            self._record_failure(item=item, error=exc, evidence=evidence)
            return self._failure_outcome(item=item, error=exc)

    def _execute_chunk_compression(
        self, *, item: Mapping[str, Any]
    ) -> dict[str, Any]:
        evidence = {
            "table_names": list(item["table_names"]),
            "range_start": item["range_start"],
            "range_end": item["range_end"],
        }
        self.lifecycle_repository.append_event(
            operation_id=str(item["operation_id"]),
            action="chunk_compress",
            event_type="planned",
            target_kind="hypertable_chunk",
            target_id=str(item["target_id"]),
            evidence=evidence,
        )
        try:
            result = self.lifecycle_repository.compress_chunk_group(
                table_names=list(item["table_names"]),
                range_start=datetime.fromisoformat(str(item["range_start"])),
                range_end=datetime.fromisoformat(str(item["range_end"])),
                operation_id=str(item["operation_id"]),
                target_id=str(item["target_id"]),
                evidence=evidence,
            )
            return {
                "action": "chunk_compress",
                "operation_id": item["operation_id"],
                **result,
            }
        except Exception as exc:  # noqa: BLE001 - persisted lifecycle evidence
            self._record_failure(item=item, error=exc, evidence=evidence)
            return self._failure_outcome(item=item, error=exc)

    def _execute_chunk_expiration(
        self, *, item: Mapping[str, Any]
    ) -> dict[str, Any]:
        evidence = {
            "table_names": list(item["table_names"]),
            "range_start": item["range_start"],
            "range_end": item["range_end"],
        }
        self.lifecycle_repository.append_event(
            operation_id=str(item["operation_id"]),
            action="chunk_expire",
            event_type="planned",
            target_kind="hypertable_chunk",
            target_id=str(item["target_id"]),
            evidence=evidence,
        )
        try:
            result = self.lifecycle_repository.expire_chunk_group(
                table_names=list(item["table_names"]),
                pin_table_name=str(item["pin_table_name"]),
                range_start=datetime.fromisoformat(str(item["range_start"])),
                range_end=datetime.fromisoformat(str(item["range_end"])),
                operation_id=str(item["operation_id"]),
                target_id=str(item["target_id"]),
                evidence=evidence,
            )
            return {
                "action": "chunk_expire",
                "operation_id": item["operation_id"],
                **result,
            }
        except Exception as exc:  # noqa: BLE001 - persisted lifecycle evidence
            self._record_failure(item=item, error=exc, evidence=evidence)
            return self._failure_outcome(item=item, error=exc)

    def _record_failure(
        self,
        *,
        item: Mapping[str, Any],
        error: Exception,
        evidence: Mapping[str, Any],
    ) -> None:
        logger.exception(
            "market_storage_lifecycle_action_failed | action=%s operation_id=%s "
            "target_kind=%s target_id=%s error=%s",
            item["action"],
            item["operation_id"],
            item["target_kind"],
            item["target_id"],
            error,
        )
        self.lifecycle_repository.append_event(
            operation_id=str(item["operation_id"]),
            action=str(item["action"]),
            event_type="failed",
            target_kind=str(item["target_kind"]),
            target_id=str(item["target_id"]),
            reason=f"{type(error).__name__}: {error}",
            evidence={**dict(evidence), "error_type": type(error).__name__},
        )

    @staticmethod
    def _failure_outcome(
        *, item: Mapping[str, Any], error: Exception
    ) -> dict[str, Any]:
        return {
            "action": item["action"],
            "operation_id": item["operation_id"],
            "target_id": item["target_id"],
            "status": "failed",
            "error": f"{type(error).__name__}: {error}",
        }


class MarketStorageLifecycleSupervisor:
    """Own the recurring lifecycle schedule without blocking acquisition."""

    def __init__(
        self,
        *,
        policy: MarketStorageLifecyclePolicy,
        service: Optional[MarketStorageLifecycleService] = None,
        storage_root: Path = DEFAULT_STORAGE_ROOT,
        owner_id: Optional[str] = None,
        recovery_runner=None,
        history_runner=None,
        retained_definitions: tuple[str, ...] = (),
    ) -> None:
        for name,runner in (("recovery",recovery_runner),("history",history_runner)):
            if runner is not None and not callable(runner):
                raise ValueError(f"market_storage_{name}_runner_invalid")
        self.recovery_runner = recovery_runner
        self.history_runner = history_runner
        self._enabled = policy.enabled or recovery_runner is not None or history_runner is not None
        self.policy = policy
        self.service = service or MarketStorageLifecycleService()
        # The dedicated worker discovers this fixed scope at startup. It
        # cannot authorize a transition or change delivery declarations.
        if (not isinstance(retained_definitions, tuple)
                or any(not isinstance(d, str) or not 1 <= len(d) <= 64 or d != d.strip()
                       or not d.isprintable() for d in retained_definitions)
                or len(set(retained_definitions)) != len(retained_definitions)):
            raise ValueError("market_storage_retained_definitions_invalid")
        if retained_definitions and not (policy.enabled and policy.execution_enabled
                and policy.canonical_retention.execution_enabled and self.service.use_saved_history_policy
                and self.service.canonical_executor.use_saved_history_policy):
            raise ValueError("market_storage_retained_admission_required")
        self._retained_definitions = retained_definitions
        self._retained_index = 0
        self._retained_failures: dict[str, str] = {}
        self.storage_root = Path(storage_root)
        self.owner_id = str(owner_id or f"market-lifecycle:{socket.gethostname()}")
        self._stop = threading.Event()
        self._snapshot_lock = threading.Lock()
        self._snapshot: dict[str, Any] = {
            "state": "disabled" if not self._enabled else "starting",
            "policy": policy.to_dict(),
            "last_run": None,
            "last_canonical_run": None,
            "last_error": None,
            "current_phase": None,
            "maintenance": {
                key: {"configured": runner is not None, "state": "starting"}
                for key, runner in (("history_movement", history_runner),
                                    ("local_recovery", recovery_runner))
            },
        }
        self._thread = threading.Thread(
            target=self._run,
            name="market-storage-lifecycle",
            daemon=True,
        )

    def start(self) -> None:
        if self._enabled:
            self._thread.start()

    def stop(self, *, timeout_seconds: float = 30.0) -> None:
        if not self._enabled:
            return
        self._stop.set()
        self._thread.join(timeout=max(1.0, timeout_seconds))
        if self._thread.is_alive():
            raise RuntimeError(
                f"market_storage_lifecycle_stop_timeout: owner_id={self.owner_id}"
            )

    def snapshot(self) -> dict[str, Any]:
        with self._snapshot_lock:
            return dict(self._snapshot)

    def run_once(self) -> dict[str, Any]:
        if self._retained_definitions and threading.current_thread() is not self._thread:
            raise MarketStorageLifecycleBusyError("market_storage_lifecycle_owner_busy")
        with self._snapshot_lock:
            if self._snapshot["state"] in {"starting", "disabled"}:
                self._snapshot["state"] = "running"
        self._retained_failures.clear()
        phase_results = {}
        phase_durations = {}
        failure = None
        followups = self.history_runner is not None or self.recovery_runner is not None
        retention_started_at = datetime.now(UTC)
        retention_started = monotonic()
        with self._snapshot_lock:
            self._snapshot["current_phase"] = {
                "name": "canonical_retention", "state": "running",
                "started_at": retention_started_at.isoformat(),
            }

        def retention_progress(update):
            if not isinstance(update, dict):
                return
            with self._snapshot_lock:
                current = self._snapshot.get("current_phase")
                if isinstance(current, dict) and current.get("name") == "canonical_retention":
                    self._snapshot["current_phase"] = {**current, "progress": dict(update),
                                                       "observed_at": datetime.now(UTC).isoformat()}
        try:
            if followups and not self.policy.enabled:
                result = {"schema_version": "market.storage_lifecycle_run.v1",
                          "status": "disabled", "plan": {"summary": {}},
                          "outcomes": [], "failure_count": 0}
            else:
                result = self.service.run(
                    policy=self.policy,
                    storage_root=self.storage_root,
                    execute=self.policy.execution_enabled,
                    owner_id=self.owner_id,
                    cancelled=self._stop.is_set, progress=retention_progress,
                    **({"_between_pages": self._between_pages} if self._retained_definitions else {}),
                )
        except MarketStorageLifecycleBusyError:
            if not followups:
                with self._snapshot_lock:
                    self._snapshot["current_phase"] = None
                raise
            result = {"schema_version": "market.storage_lifecycle_run.v1",
                      "status": "busy", "plan": {"summary": {}},
                      "outcomes": [], "failure_count": 0}
        except Exception as exc:
            if not followups:
                with self._snapshot_lock:
                    self._snapshot["current_phase"] = None
                raise
            # Follow-up work acquires independent admission only after the
            # failed retention context has released its transaction.
            logger.exception("market_storage_lifecycle_phase_failed | owner_id=%s", self.owner_id)
            failure = f"{type(exc).__name__}: {exc}"
            result = {"schema_version": "market.storage_lifecycle_run.v1",
                      "status": "degraded", "plan": {"summary": {}},
                      "outcomes": [], "failure_count": 1, "error": failure}
        phase_durations["canonical_retention"] = max(0.0, monotonic() - retention_started)
        raw_phase = result.get("plan", {}).get("raw_phase", {})
        canonical_result = result.get("canonical_retention", {})
        canonical_summary = self._phase_completed(
            "canonical_retention", result, phase_durations["canonical_retention"],
            raw_phase_status=raw_phase.get("status", "not_reported"),
            raw_phase_reason=raw_phase.get("reason"),
            canonical_status=canonical_result.get("status", "not_reported"),
            canonical_stop_reason=canonical_result.get("stop_reason"),
        )
        # A due recovery can take hours. Preserve the completed canonical phase
        # now; last_run continues to mean the whole supervisor pass completed.
        with self._snapshot_lock:
            self._snapshot["last_canonical_run"] = canonical_summary
        for key,name,runner,states,cancellation in (
            ("history_movement","history",self.history_runner,
             {"disabled","unconfigured","busy","idle","blocked","completed","cancelled"},
             "storage_move_cancelled"),
            ("local_recovery","recovery",self.recovery_runner,
             {"disabled","unconfigured","busy","not_due","blocked","completed"},
             "recovery_cancelled"),
        ):
            if runner is None:
                continue
            phase_started_at = datetime.now(UTC)
            phase_started = monotonic()
            if self._stop.is_set():
                outcome = {"state": "cancelled"}
            else:
                with self._snapshot_lock:
                    self._snapshot["maintenance"] = {
                        **self._snapshot["maintenance"],
                        key: {"configured": True, "state": "running",
                              "started_at": phase_started_at.isoformat()},
                    }
                    self._snapshot["current_phase"] = {
                        "name": key, "state": "running",
                        "started_at": phase_started_at.isoformat(),
                    }
                try:
                    outcome = runner(cancelled=self._stop.is_set)
                    if not isinstance(outcome, dict) or outcome.get("state") not in states:
                        raise RuntimeError(f"market_storage_{name}_result_invalid")
                except Exception as exc:
                    if self._stop.is_set() and str(exc) == cancellation:
                        outcome = {"state": "cancelled"}
                    else:
                        logger.exception("market_storage_%s_phase_failed | owner_id=%s", name,self.owner_id)
                        outcome = {"state": "failed", "error": f"{type(exc).__name__}: {exc}"}
                if outcome["state"] in {"blocked", "failed"}:
                    result["status"] = "degraded"
                    result["failure_count"] += 1
                    detail = outcome.get("error") or outcome.get("reason") or outcome["state"]
                    failure = f"{failure}; {name}: {detail}" if failure else f"{name}: {detail}"
            phase_durations[key] = max(0.0, monotonic() - phase_started)
            self._phase_completed(key, outcome, phase_durations[key])
            phase_results[key] = outcome
            result[key] = outcome
            with self._snapshot_lock:
                self._snapshot["maintenance"] = {
                    **self._snapshot["maintenance"],
                    key: {"configured": True, "state": outcome["state"],
                          "started_at": phase_started_at.isoformat(),
                          "checked_at": datetime.now(UTC).isoformat(),
                          "duration_seconds": phase_durations[key],
                          "outcome": dict(outcome)},
                }
        if self._retained_failures:
            # Keep the canonical result and its day retry state independent.
            result["status"] = "degraded"
            result["failure_count"] += len(self._retained_failures)
            failure = failure or next(iter(self._retained_failures.values()))
        with self._snapshot_lock:
            self._snapshot = {
                "state": "degraded" if failure or result["failure_count"] else "running",
                "policy": self.policy.to_dict(),
                "last_run": {
                    "status": result["status"],
                    "summary": result["plan"]["summary"],
                    "failure_count": result["failure_count"],
                    "canonical_retention": {name: result.get("canonical_retention", {}).get(name)
                        for name in ("status", "stop_reason", "next_after_storage_day", "failure_count",
                                     "retry_schedule")},
                    "finished_at": datetime.now(UTC).isoformat(),
                    "phase_durations_seconds": phase_durations,
                    **phase_results,
                },
                "last_error": failure,
                "last_canonical_run": self._snapshot.get("last_canonical_run"),
                "current_phase": None,
                "maintenance": self._snapshot["maintenance"],
            }
        return result

    @staticmethod
    def _phase_completed(phase, result, seconds, **fields):
        now = datetime.now(UTC)
        reason = result.get("reason")
        if reason is not None and not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", str(reason)):
            reason = "details_withheld"
        for key in ("raw_phase_reason", "canonical_stop_reason"):
            if fields.get(key) is not None and not re.fullmatch(r"[A-Za-z0-9_.-]{1,120}", str(fields[key])):
                fields[key] = "details_withheld"
        value = {
            "schema_version": "qt.storage_maintenance_phase.v1", "phase": phase,
            "status": result.get("status", result.get("state", "unknown")),
            "reason": reason, "duration_seconds": seconds,
            "failure_count": int(result.get("failure_count", 0))
                + int(result.get("state") in {"failed", "blocked"}),
            "finished_at": now.isoformat(), "finished_unixtime": now.timestamp(),
            **fields,
        }
        logger.info("storage_maintenance_phase_completed | %s",
                    json.dumps(value, sort_keys=True, allow_nan=False))
        return value

    @staticmethod
    def _retained_plan_admitted(plan):
        return (plan.get("execution_enabled") is True and plan.get("cold_layout") is True
                and plan.get("execution_available") is True
                and plan.get("pressure", {}).get("archive_write_blockers") == [])

    def _retained_witness(self, result):
        # Independent follow-ups may have degraded the aggregate status. Only
        # the actual raw and canonical visit establishes this opportunity.
        canonical = result.get("canonical_retention", {})
        plan = canonical.get("plan") or {}
        # "blocked" also covers older-day ordering, even when every
        # publication resource is available. Never override a write blocker.
        if (canonical.get("status") not in ("bounded", "scan_complete", "no_eligible_work", "blocked")
                or canonical.get("failure_count") != 0 or not self._retained_plan_admitted(plan)
                or any(outcome["status"] == "failed" for outcome in result.get("outcomes", ()))):
            return None
        return canonical.get("storage_policy")

    def _admit_retained_turn(self, witness):
        # Even an already-certified head or a pending timer needs fresh
        # automatic admission. End this transaction before taking source locks.
        executor = self.service.canonical_executor
        with executor.repository.database.session() as session:
            policy = require_saved_history_policy(
                session, witness=witness, policy=self.policy.canonical_retention, storage_root=self.storage_root)
            executor._require_archive(policy=policy, storage_root=self.storage_root,
                                      action="retained_delivery", book_publication=True)

    def _between_pages(self, plan, witness) -> None:
        if self._retained_plan_admitted(plan):
            self._retained_turn(witness)

    def _retained_turn(self, witness) -> bool:
        """One fair opportunity, never a loop or sleep inside a canonical visit."""
        if self._stop.is_set():
            return False
        definitions = self._retained_definitions
        definition = definitions[self._retained_index]
        self._retained_index = (self._retained_index + 1) % len(definitions)
        if definition in self._retained_failures:
            return False

        def check_stop():
            if self._stop.is_set():
                raise ExecutionCancelledError("market_storage_retained_stop_requested")

        with self._snapshot_lock:
            previous = self._snapshot["current_phase"]
            self._snapshot["current_phase"] = {
                "name": "retained_delivery", "state": "running", "definition_id": definition,
                "started_at": datetime.now(UTC).isoformat(),
            }
        try:
            control = ExecutionControl()
            control.limit(seconds=self.policy.canonical_retention.execution_statement_timeout_ms / 1000)
            control.register_check(self, check_stop)
            with controlled_execution(control, check_on_exit=False):
                self._admit_retained_turn(witness)
                books = MarketStructureService(repository=self.service.market_repository)
                receipt = books.advance_book_quotes(
                    definition_id=definition, storage_root=self.storage_root, publish_source=True,
                    _storage_policy_witness=witness)
            return receipt is not None
        except Exception as exc:
            if isinstance(exc, ExecutionCancelledError) and self._stop.is_set():
                return False
            if ((isinstance(exc, StorageConflict) and str(exc) == "storage_journal_busy")
                    or (isinstance(exc, MarketStorageLifecycleBusyError)
                        and str(exc).startswith("canonical_archive_partition_busy:"))):
                logger.info("market_retained_delivery_busy | definition_id=%s reason=%s", definition, exc)
                return False
            # A hard error parks just this definition through the idle interval.
            self._retained_failures[definition] = f"{type(exc).__name__}: retained_delivery {definition}"
            logger.exception("market_retained_delivery_failed | definition_id=%s", definition)
            with self._snapshot_lock:
                self._snapshot["state"] = "degraded"
                if not self._snapshot["last_error"]:
                    self._snapshot["last_error"] = self._retained_failures[definition]
            return False
        finally:
            with self._snapshot_lock:
                self._snapshot["current_phase"] = previous

    def _retained_turns(self, next_visit: float, witness) -> None:
        """Fill the wait between visits using the same rotation."""
        while len(self._retained_failures) < len(self._retained_definitions):
            progressed = False
            for _ in self._retained_definitions:
                if self._stop.is_set() or monotonic() >= next_visit:
                    return
                if self._retained_turn(witness):
                    progressed = True
            if not progressed:
                self._stop.wait(min(1.0, max(0, next_visit - monotonic())))

    def _run(self) -> None:
        with self._snapshot_lock:
            self._snapshot["state"] = "running"
        while not self._stop.is_set():
            wait = self.policy.interval_seconds
            try:
                result = self.run_once()
                if self._retained_definitions and (witness := self._retained_witness(result)):
                    due = monotonic() + wait
                    try:
                        self._retained_turns(due, witness)
                    finally:
                        wait = max(0, due - monotonic())
            except MarketStorageLifecycleBusyError as exc:
                logger.warning(
                    "market_storage_lifecycle_schedule_busy | owner_id=%s error=%s",
                    self.owner_id,
                    exc,
                )
            except Exception as exc:  # noqa: BLE001 - durable recurring worker
                logger.exception(
                    "market_storage_lifecycle_schedule_failed | owner_id=%s",
                    self.owner_id,
                )
                with self._snapshot_lock:
                    self._snapshot["state"] = "degraded"
                    self._snapshot["last_error"] = f"{type(exc).__name__}: {exc}"
            if self._stop.wait(wait):
                break
        with self._snapshot_lock:
            self._snapshot["state"] = "stopped"


market_storage_lifecycle_service = MarketStorageLifecycleService()


__all__ = [
    "MarketStorageLifecycleService",
    "MarketStorageLifecycleSupervisor",
    "market_storage_lifecycle_service",
]
