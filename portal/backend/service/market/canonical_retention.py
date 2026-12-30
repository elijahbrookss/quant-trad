"""Policy-bounded orchestration over the canonical archive/reclaim owners.

The cursor is only an in-process scheduling hint. Committed partition, page,
and verification records are the durable resume state and deletion authority
always comes from the existing fenced reclaimer's fresh evidence checks.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import date, timedelta
from math import inf, isfinite, nextafter
import logging
from pathlib import Path
from threading import Lock
from time import monotonic, perf_counter

from core.market_storage_lifecycle import CanonicalFactRetentionPolicy
from market_data.archive import FilesystemRawArchiveObjectStore
from market_data.archive_verification import ArchiveVerificationLimits
from market_data.fact_archive import FactArchiveLimits
from ..storage.repos.cold_retirement import prune_oldest_retired_identities
from ..storage.repos.fact_archival import (
    PostgresCanonicalFactArchiveRepository, SelectedVerificationPage, validate_selected_verification_batch,
)
from ..storage.repos.fact_reclamation import (
    FactReclamationLimits, PostgresCanonicalFactReclamationRepository, ReclamationHandoffBusy,
)
from ..storage.repos.fact_retention import (
    COLD_RETIREMENT_ORDER_BLOCKER, VERIFICATION_BYTE_BLOCKER, VERIFICATION_OBJECT_BLOCKER,
    VERIFICATION_PAGE_BLOCKER, archive_admission_blockers, canonical_fact_retention_repository,
    require_hot_window_elapsed,
)
from ..storage.repos.market_lifecycle import MarketStorageLifecycleBusyError
from ..storage.cold_stage_pressure import ColdStagePressure
from ..storage.history_policy import saved_canonical_policy, require_saved_history_policy

logger = logging.getLogger(__name__)
# Exact full-partition counts have their own allowance. Each count remains
# bounded by the current run and, during retirement, the exclusive handoff.
_COUNT_STATEMENT_TIMEOUT_MS = 60_000

_PAGE_PREREQUISITE_STATUSES = frozenset({"book_prefix_verified", "trade_prefix_verified"})
_MAX_PAGE_PREREQUISITE_COMMITS = 64
_SELECTED_SUCCESS = {
    "stage_page": "page_acknowledged",
    "verify_page": "page_verified",
    "verify_partition": "partition_verified",
    "reclaim_partition": "partition_reclaimed",
}


@dataclass
class _RetryState:
    storage_day: date
    first_failure_at: float
    last_failure_at: float
    next_eligible_at: float
    attempt_count: int
    reason: str


class CanonicalRetentionBudgetExceeded(RuntimeError):
    stop_reason = "time_budget"


class CanonicalRetentionStopRequested(CanonicalRetentionBudgetExceeded):
    stop_reason = "stop_requested"


class CanonicalFactRetentionExecutor:
    def __init__(self, *, repository=canonical_fact_retention_repository, use_saved_history_policy=False,
                 cold_stage_admission=None):
        self.repository = repository
        self.use_saved_history_policy = use_saved_history_policy
        self.cold_stage_admission = cold_stage_admission
        self._cursor = None
        self._retry_states = {}
        self._prefer_cold_prune = True
        self._prune_rows = 1
        self._run_lock = Lock()
        self._archive = None
        self._archive_action = None
        self._archive_scope = None
        self._retained_checkpoint_evidence = None
        self._retained_checkpoint_scope = None

    def _dispose_retained_checkpoint_evidence(self, *, reason):
        cache, self._retained_checkpoint_evidence = self._retained_checkpoint_evidence, None
        scope, self._retained_checkpoint_scope = self._retained_checkpoint_scope, None
        if cache is None:
            return
        logger.info(
            "canonical_checkpoint_source_evidence_retention_disposed | reason=%s "
            "scope=%s hits=%s misses=%s evictions=%s retained_rows=%s "
            "retained_charge_bytes=%s",
            reason, scope, getattr(cache, "hit_count", 0),
            getattr(cache, "miss_count", 0), getattr(cache, "eviction_count", 0),
            getattr(cache, "row_count", 0), getattr(cache, "retained_bytes", 0),
        )
        cache.dispose()

    def _dispose_archive(self, *, preserve_checkpoint=False, reason="archive_disposed"):
        archive, self._archive = self._archive, None
        self._archive_action = None
        scope, self._archive_scope = self._archive_scope, None
        if archive is not None:
            if preserve_checkpoint and scope is not None:
                take = getattr(archive, "take_checkpoint_source_evidence_cache", None)
                cache = take() if take is not None else None
                if cache is not None and getattr(cache, "row_count", 0) > 0:
                    self._dispose_retained_checkpoint_evidence(reason="retention_replaced")
                    self._retained_checkpoint_evidence = cache
                    self._retained_checkpoint_scope = scope
                    logger.info(
                        "canonical_checkpoint_source_evidence_retained | scope=%s "
                        "hits=%s misses=%s evictions=%s retained_rows=%s "
                        "retained_charge_bytes=%s",
                        scope, getattr(cache, "hit_count", 0),
                        getattr(cache, "miss_count", 0), getattr(cache, "eviction_count", 0),
                        getattr(cache, "row_count", 0), getattr(cache, "retained_bytes", 0),
                    )
                elif cache is not None:
                    cache.dispose()
            dispose = getattr(archive, "dispose_dependency_evidence", None)
            if dispose is not None:
                dispose()
        if not preserve_checkpoint:
            self._dispose_retained_checkpoint_evidence(reason=reason)

    def _retry_schedule(self, now):
        return [{
            "storage_day": state.storage_day.isoformat(),
            "attempt_count": state.attempt_count,
            "reason": state.reason,
            "age_seconds": max(0.0, now - state.first_failure_at),
            "next_eligible_in_seconds": max(0.0, state.next_eligible_at - now),
        } for state in sorted(self._retry_states.values(), key=lambda item: item.storage_day)]

    def _schedule_retry(self, *, day, reason, policy, now, count_attempt=True, handoff_busy=False):
        state = self._retry_states.get(day)
        # The worker selects due retries once at visit start. Allow only the
        # first counted refusal at handoff to return on the next ordinary
        # visit. Repeated contention pays the full cooldown, even if the
        # conflicting lock changes. A retry must rebuild fresh evidence.
        delay = 0 if handoff_busy and (state is None or not state.attempt_count) else policy.max_run_seconds
        if state is None:
            limit = max(1, policy.max_candidate_partitions)
            if len(self._retry_states) >= limit:
                newest = max(self._retry_states)
                if day >= newest:
                    logger.warning(
                        "canonical_retention_retry_queue_full | storage_day=%s limit=%s oldest_storage_day=%s",
                        day, limit, min(self._retry_states),
                    )
                    return
                del self._retry_states[newest]
            state = _RetryState(
                storage_day=day, first_failure_at=now, last_failure_at=now,
                next_eligible_at=now + delay,
                attempt_count=1 if count_attempt else 0, reason=reason,
            )
            self._retry_states[day] = state
        else:
            state.last_failure_at = now
            state.next_eligible_at = now + delay
            state.attempt_count += int(count_attempt)
            state.reason = reason
        logger.info(
            "canonical_retention_retry_scheduled | storage_day=%s attempt_count=%s "
            "retry_after_seconds=%s reason=%s",
            day, state.attempt_count, delay, reason,
        )

    def _clear_retry(self, day):
        state = self._retry_states.pop(day, None)
        if state is not None:
            logger.info(
                "canonical_retention_retry_cleared | storage_day=%s attempt_count=%s",
                day, state.attempt_count,
            )

    def _recheck_order_hint(self, reclaimed_day):
        # Only the earliest later hint might now be unblocked. Gaps in the
        # queue say nothing about the next authoritative day. Replan as usual.
        day = min((day for day in self._retry_states if day > reclaimed_day), default=None)
        hint = self._retry_states.get(day)
        if hint is None or hint.attempt_count or hint.reason != COLD_RETIREMENT_ORDER_BLOCKER:
            return
        now = monotonic()
        if hint.next_eligible_at > now:
            # Join behind all due retries, even on an identical clock tick.
            hint.next_eligible_at = nextafter(now, inf)
            logger.info("canonical_retention_order_recheck | reclaimed_day=%s storage_day=%s", reclaimed_day, day)

    def _require_archive(self, *, policy, storage_root, action, book_publication=False):
        filesystem = self.repository._filesystem(storage_root)
        blockers = archive_admission_blockers(policy=policy, filesystem=filesystem,
                                              publication=book_publication or action in {"seal_partition", "stage_page"},
                                              book_publication=book_publication)
        if blockers:
            raise RuntimeError(f"canonical_retention_archive_admission_failed: action={action} blockers={blockers}")

    def _execute_step(self, *, item, policy, storage_root, check_budget, remaining_seconds,
                      storage_policy_witness=None, prerequisite_commits=None,
                      expected_verification_pages=None, selected_verification_page=None,
                      expected_manifest_set_hash=None, automatic_cold=False):
        day = date.fromisoformat(item["storage_day"])
        action = item["action"]
        reusable = action in {"stage_page", "verify_page"}
        resolved_storage_root = Path(storage_root).expanduser().resolve()
        scope = (str(resolved_storage_root), day.isoformat(), action) if reusable else None
        # Evidence belongs only to consecutive work for the same page action
        # and day. Clear it before any incompatible transition: a refused
        # transition must not leave an old page proof available to later work.
        if self._archive is not None and (
                not reusable or self._archive_action != action or self._archive_scope != scope):
            self._dispose_archive(reason="action_or_scope_changed")
        if (self._retained_checkpoint_evidence is not None
                and self._retained_checkpoint_scope != scope):
            self._dispose_retained_checkpoint_evidence(reason="action_or_scope_changed")
        publishing = (action == "verify_partition" and item.get("book_segments", 0) > item.get("book_verified", 0))
        self._require_archive(policy=policy, storage_root=storage_root, action=action, book_publication=publishing)

        def guard(session, partition):
            check_budget()
            current_policy = policy
            if self.use_saved_history_policy:
                current_policy = require_saved_history_policy(session,
                    witness=storage_policy_witness, policy=policy, storage_root=storage_root)
            require_hot_window_elapsed(session, partition, policy=current_policy)
            self._require_archive(policy=current_policy, storage_root=storage_root, action=action,
                                  book_publication=publishing)

        # Reuse only the current run's staging repository. Its one-page buffer
        # avoids repeating hot hydration for each committed prefix interval.
        # A separate bounded sparse checkpoint cache may be adopted by the new
        # repository after a normal scheduler yield.
        def current_remaining_seconds():
            value = remaining_seconds() if callable(remaining_seconds) else remaining_seconds
            if type(value) not in {int, float} or not isfinite(value) or value <= 0:
                raise CanonicalRetentionBudgetExceeded(
                    "canonical_retention_run_budget_exceeded: resume committed progress next run"
                )
            return value

        archive = self._archive if reusable else None
        timeout = min(policy.execution_statement_timeout_ms,
                      max(1, int(current_remaining_seconds() * 1000)))
        if archive is None:
            archive = PostgresCanonicalFactArchiveRepository(
                database=self.repository.database,
                object_store=FilesystemRawArchiveObjectStore(resolved_storage_root / "objects"),
                temporary_directory=resolved_storage_root / "canonical-staging",
                limits=FactArchiveLimits(max_rows=policy.max_page_rows,
                    row_group_size=min(512, policy.max_page_rows),
                    max_logical_bytes=policy.max_page_logical_bytes,
                    max_file_bytes=2 * policy.max_page_logical_bytes),
                max_dependency_bytes=policy.max_verification_bytes,
                max_dependency_objects=policy.max_verification_objects,
                statement_timeout_ms=timeout,
                partition_guard=guard, check_budget=check_budget,
            )
            if self._retained_checkpoint_evidence is not None:
                cache, self._retained_checkpoint_evidence = self._retained_checkpoint_evidence, None
                self._retained_checkpoint_scope = None
                adopt = getattr(archive, "adopt_checkpoint_source_evidence_cache", None)
                adopted = False
                if adopt is None:
                    cache.dispose()
                else:
                    try:
                        adopted = adopt(cache)
                    except BaseException:
                        cache.dispose()
                        raise
                if not adopted:
                    # Refusal owns no evidence. Dispose here even when the
                    # repository already did so; cache disposal is idempotent.
                    cache.dispose()
                    logger.info(
                        "canonical_checkpoint_source_evidence_retention_disposed | "
                        "reason=incompatible_repository_limits scope=%s",
                        scope,
                    )
        archive.partition_guard = guard
        archive.statement_timeout_ms = timeout
        if reusable:
            enable_reuse = getattr(archive, "enable_dependency_evidence_reuse", None)
            if enable_reuse is not None:
                enable_reuse()
        self._archive = archive if reusable else None
        self._archive_action = action if reusable else None
        self._archive_scope = scope if reusable else None
        verification = ArchiveVerificationLimits(max_bytes=policy.max_verification_bytes,
            max_objects=policy.max_verification_objects, max_pages=policy.max_verification_pages)
        if action == "seal_partition":
            return {**archive.seal_partition(
                day, count_statement_timeout_ms=_COUNT_STATEMENT_TIMEOUT_MS,
                remaining_run_seconds=current_remaining_seconds,
            ), "status": "partition_sealed"}
        if action == "stage_page":
            prerequisites = prerequisite_commits if prerequisite_commits is not None else []
            for _ in range(_MAX_PAGE_PREREQUISITE_COMMITS):
                check_budget()
                archive.statement_timeout_ms = min(
                    policy.execution_statement_timeout_ms,
                    max(1, int(current_remaining_seconds() * 1000)),
                )
                result = archive.stage_next_page(day)
                if result.get("status") not in _PAGE_PREREQUISITE_STATUSES:
                    return {
                        **result,
                        "prerequisite_commit_count": len(prerequisites),
                        "prerequisite_commits": prerequisites,
                    }
                prerequisites.append({key: value for key, value in result.items() if key != "storage_day"})
            return {
                "storage_day": day,
                "status": "page_prerequisite_budget",
                "reason": "canonical_archive_page_prerequisite_budget",
                "prerequisite_commit_count": len(prerequisites),
                "prerequisite_commits": prerequisites,
            }
        if action == "verify_page":
            if selected_verification_page is None:
                return archive.verify_next_page(day)
            return archive.verify_next_page(day, selected_page=selected_verification_page)
        if action == "verify_partition":
            return archive.verify_partition(
                day, limits=verification, count_statement_timeout_ms=_COUNT_STATEMENT_TIMEOUT_MS,
                remaining_run_seconds=current_remaining_seconds,
                # The regular scheduler has the same freshly planned scope
                # as a selected operation. Preserve its day cursor as well.
                expected_page_count=(item.get("page_count") if expected_verification_pages is None
                                     else expected_verification_pages),
            )
        if action == "restart_verification":
            return archive.restart_partition_verification(day)
        if action == "reclaim_partition":
            stage_options = {"cold_stage_admission": self.cold_stage_admission} if self.cold_stage_admission else {}
            reclaimer = PostgresCanonicalFactReclamationRepository(archive_repository=archive, enabled=True,
                limits=FactReclamationLimits(
                    statement_timeout_ms=min(1000, timeout),
                    pinned_ranges_statement_timeout_ms=min(
                        policy.pinned_ranges_statement_timeout_ms, timeout),
                    max_handoff_seconds=policy.max_handoff_seconds,
                    count_statement_timeout_ms=_COUNT_STATEMENT_TIMEOUT_MS,
                ), remaining_run_seconds=current_remaining_seconds, retry_handoff_probe=automatic_cold,
                **stage_options)
            reclaim_scope = ({"expected_page_count": expected_verification_pages,
                              "expected_manifest_set_hash": expected_manifest_set_hash}
                             if expected_manifest_set_hash is not None else {})
            return reclaimer.reclaim_partition(day, eligible_before=date.fromisoformat(item["eligible_before"]),
                                                execute=True, verification_limits=verification, **reclaim_scope)
        raise ValueError(f"canonical_retention_action_invalid: action={action}")

    def run(self, *, policy: CanonicalFactRetentionPolicy, storage_root: Path,
            execute: bool = False, after_storage_day: date | None = None, cancelled=None,
            progress=None, _between_pages=None):
        if type(execute) is not bool or (after_storage_day is not None and type(after_storage_day) is not date):
            raise ValueError("canonical_retention_request_invalid")
        witness = None
        if self.use_saved_history_policy:
            policy, witness = saved_canonical_policy(self.repository.database,
                policy=policy, storage_root=storage_root)
        if not execute or not policy.execution_enabled:
            return {"schema_version": "market.canonical_retention_run.v1",
                    "status": "dry_run" if not execute else "disabled", "outcomes": [], "failure_count": 0,
                    "plan": self.repository.plan(policy=policy, storage_root=storage_root,
                                                 after_storage_day=after_storage_day)}
        if not self._run_lock.acquire(blocking=False):
            raise MarketStorageLifecycleBusyError("canonical_retention_worker_busy: retry later")
        result = None
        try:
            result = self._run(
                policy=policy, storage_root=storage_root,
                after_storage_day=after_storage_day, cancelled=cancelled,
                storage_policy_witness=witness, progress=progress, _between_pages=_between_pages,
            )
            return result
        finally:
            normal_page_yield = (
                result is not None
                and result.get("stop_reason") in {"time_budget", "step_budget"}
                and any(
                    item.get("action") in {"stage_page", "verify_page"}
                    for item in result.get("outcomes", ())
                )
            )
            # Durable catalog rows remain the only resume authority. A normal
            # scheduler yield may retain bounded immutable checkpoint rows; no
            # transaction, lock, plan, page buffer or raw evidence crosses it.
            self._dispose_archive(
                preserve_checkpoint=normal_page_yield,
                reason="run_exit",
            )
            self._run_lock.release()

    def run_selected(self, *, policy: CanonicalFactRetentionPolicy, storage_root: Path,
                     storage_day: date, expected_action: str, execute: bool = False,
                     cancelled=None, progress=None, verification_pages: int | None = None,
                     verification_page: SelectedVerificationPage | None = None,
                     verification_batch: tuple[SelectedVerificationPage, ...] | None = None,
                     verification_bytes=None, verification_objects=None, manifest_set_hash=None):
        """Execute one exact action or a bounded batch of exact page verifications.

        This is deliberately narrower than ``run``: it never advances a scan,
        consults retry hints or performs another lifecycle family. The normal
        planner, saved policy, admission checks and action repositories remain
        authoritative. A changed day/action/eligibility refuses before mutation.
        """
        if (type(execute) is not bool or type(storage_day) is not date
                or type(expected_action) is not str or expected_action not in _SELECTED_SUCCESS
                or ((expected_action == "verify_page") !=
                    (verification_page is not None or verification_batch is not None))
                or (verification_page is not None and verification_batch is not None)
                or (verification_page is not None and not isinstance(verification_page, SelectedVerificationPage))
                or (verification_pages is not None and (
                    expected_action not in {"verify_partition", "reclaim_partition"}
                    or type(verification_pages) is not int or not 1 <= verification_pages <= 100_000
                ))
                or (any(value is not None for value in (verification_bytes, verification_objects))
                    and verification_pages is None)
                or ((expected_action == "reclaim_partition" and verification_pages is not None)
                    != (manifest_set_hash is not None))
                or (manifest_set_hash is not None and (
                    not isinstance(manifest_set_hash, str) or len(manifest_set_hash) != 64
                    or any(char not in "0123456789abcdef" for char in manifest_set_hash)
                ))):
            raise ValueError("canonical_retention_selected_request_invalid")
        if verification_batch is not None:
            validate_selected_verification_batch(verification_batch)
        reviewed_limits = {}
        if verification_pages is not None:
            reviewed_limits["max_verification_pages"] = verification_pages
        if verification_bytes is not None:
            reviewed_limits["max_verification_bytes"] = verification_bytes
        if verification_objects is not None:
            reviewed_limits["max_verification_objects"] = verification_objects
        if reviewed_limits:
            policy = replace(policy, **reviewed_limits)
        witness = None
        if self.use_saved_history_policy:
            policy, witness = saved_canonical_policy(
                self.repository.database, policy=policy, storage_root=storage_root,
            )
        if verification_batch is not None and len(verification_batch) > min(
                policy.max_steps_per_run, policy.max_verification_pages):
            raise ValueError("canonical_retention_selected_batch_policy_limit")
        effective_limits = {key: getattr(policy, key) for key in (
            "max_verification_pages", "max_verification_bytes", "max_verification_objects",
        )}
        if not policy.execution_enabled:
            return {
                "schema_version": "market.canonical_retention_selected_run.v1",
                "status": "disabled",
                "storage_day": storage_day.isoformat(),
                "expected_action": expected_action,
                "outcomes": [],
                "failure_count": 0,
                "plan": self.repository.plan(
                    policy=policy, storage_root=storage_root,
                    after_storage_day=storage_day - timedelta(days=1),
                ),
            }
        if not execute:
            plan = self.repository.plan(
                policy=policy, storage_root=storage_root,
                after_storage_day=storage_day - timedelta(days=1),
            )
            pending = self.repository.selected_verification_batch_suffix(
                storage_day, verification_batch, statement_timeout_ms=policy.plan_statement_timeout_ms,
            ) if verification_batch is not None else None
            item = None if pending == () else self._selected_plan_item(
                plan=plan, storage_day=storage_day, expected_action=expected_action,
                verification_pages=verification_pages, manifest_set_hash=manifest_set_hash,
            )
            result = {
                "schema_version": "market.canonical_retention_selected_run.v1",
                "status": "dry_run",
                "storage_day": storage_day.isoformat(),
                "expected_action": expected_action,
                "outcomes": [],
                "failure_count": 0,
                "plan": plan,
                "selected_action": item,
            }
            if self.use_saved_history_policy:
                result["storage_policy"] = witness
            if verification_pages is not None:
                result["expected_verification_pages"] = verification_pages
                result["selected_verification_limits"] = effective_limits
            if manifest_set_hash is not None:
                result["expected_manifest_set_hash"] = manifest_set_hash
            if verification_page is not None:
                self.repository.check_selected_verification_page(
                    storage_day, verification_page, statement_timeout_ms=policy.plan_statement_timeout_ms,
                )
                result["expected_verification_page"] = asdict(verification_page)
            if verification_batch is not None:
                result["expected_verification_batch"] = [asdict(page) for page in verification_batch]
                result["already_verified_pages"] = len(verification_batch) - len(pending)
            return result
        if not self._run_lock.acquire(blocking=False):
            raise MarketStorageLifecycleBusyError("canonical_retention_worker_busy: retry later")
        try:
            # Selected canaries are an explicit operator boundary, not a
            # routine scheduler yield. They always start with fresh evidence.
            self._dispose_archive(reason="selected_action")
            result = self._run_selected(
                policy=policy, storage_root=storage_root, storage_day=storage_day,
                expected_action=expected_action, cancelled=cancelled,
                storage_policy_witness=witness, progress=progress,
                verification_pages=verification_pages, verification_page=verification_page,
                verification_batch=verification_batch,
                manifest_set_hash=manifest_set_hash,
            )
            if reviewed_limits:
                result["selected_verification_limits"] = effective_limits
            return result
        finally:
            self._dispose_archive()
            self._run_lock.release()

    @staticmethod
    def _selected_plan_item(*, plan, storage_day, expected_action, verification_pages=None,
                            manifest_set_hash=None, report_limit_failure=False):
        matches = [
            item for item in plan["actions"]
            if date.fromisoformat(item["storage_day"]) == storage_day
        ]
        if len(matches) != 1:
            raise RuntimeError(
                "canonical_retention_selected_action_changed: "
                f"storage_day={storage_day} expected_action={expected_action} "
                f"matching_actions={len(matches)}"
            )
        item = matches[0]
        # Selected executions report known whole-day limit failures in their
        # outcome. Dry runs, changed pins and other blockers still refuse here.
        blockers = set(item.get("blockers", []))
        limit_only = (
            report_limit_failure and expected_action in {"verify_partition", "reclaim_partition"}
            and blockers and blockers <= {VERIFICATION_PAGE_BLOCKER, VERIFICATION_OBJECT_BLOCKER,
                                          VERIFICATION_BYTE_BLOCKER}
        )
        if item["action"] != expected_action or (not item["eligible"] and not limit_only):
            raise RuntimeError(
                "canonical_retention_selected_action_changed: "
                f"storage_day={storage_day} expected_action={expected_action} "
                f"actual_action={item['action']} eligible={item['eligible']} "
                f"blockers={item.get('blockers', [])}"
            )
        if verification_pages is not None and item.get("page_count") != verification_pages:
            raise RuntimeError(
                f"canonical_retention_selected_page_scope_changed: storage_day={storage_day} "
                f"expected_pages={verification_pages} actual_pages={item.get('page_count')}"
            )
        if manifest_set_hash is not None and item.get("manifest_set_hash") != manifest_set_hash:
            raise RuntimeError(f"canonical_retention_selected_manifest_set_changed: storage_day={storage_day}")
        return item

    def _run_selected(self, *, policy, storage_root, storage_day, expected_action,
                      cancelled, storage_policy_witness=None, progress=None, verification_pages=None,
                      verification_page=None, verification_batch=None, manifest_set_hash=None):
        started = monotonic()
        deadline = started + policy.max_run_seconds

        def observe(**fields):
            if progress is None:
                return
            try:
                progress({"schema_version": "market.canonical_retention_progress.v1", **fields})
            except Exception:
                logger.warning("canonical_retention_progress_observer_failed", exc_info=True)

        def check_budget():
            if cancelled is not None and cancelled():
                raise CanonicalRetentionStopRequested(
                    "canonical_retention_stop_requested: no selected action started"
                )
            if monotonic() >= deadline:
                raise CanonicalRetentionBudgetExceeded(
                    "canonical_retention_run_budget_exceeded: no selected action retry"
                )

        def remaining_run_seconds():
            check_budget()
            return deadline - monotonic()

        observe(stage="planning", completed_steps=0,
                after_storage_day=(storage_day - timedelta(days=1)).isoformat())
        check_budget()
        planning_started = perf_counter()
        plan_policy = replace(
            policy,
            max_plan_seconds=min(policy.max_plan_seconds, max(1, int(deadline - monotonic()))),
        )
        plan = self.repository.plan(
            policy=plan_policy, storage_root=storage_root,
            after_storage_day=storage_day - timedelta(days=1),
        )
        planning_seconds = perf_counter() - planning_started
        check_budget()
        pending = self.repository.selected_verification_batch_suffix(
            storage_day, verification_batch, statement_timeout_ms=min(
                policy.plan_statement_timeout_ms, max(1, int(remaining_run_seconds() * 1000))),
        ) if verification_batch is not None else (verification_page,)
        item = self._selected_plan_item(
            plan=plan, storage_day=storage_day, expected_action=expected_action,
            verification_pages=verification_pages, manifest_set_hash=manifest_set_hash,
            report_limit_failure=True,
        ) if pending else None
        outcomes, status, failure_count = [], "completed", 0
        for page in pending:
            observe(stage="executing", completed_steps=len(outcomes), storage_day=storage_day.isoformat(),
                    action=expected_action)
            outcome = self._selected_step(
                item=item, policy=policy, storage_root=storage_root, storage_day=storage_day,
                expected_action=expected_action, check_budget=check_budget, remaining_run_seconds=remaining_run_seconds,
                storage_policy_witness=storage_policy_witness, verification_pages=verification_pages,
                verification_page=page, manifest_set_hash=manifest_set_hash,
            )
            if verification_batch is not None:
                outcome["selected_page_ordinal"] = page.page_ordinal
                if outcome.get("actual_status") in _PAGE_PREREQUISITE_STATUSES:
                    outcome["status"] = "deferred"
                    outcome["reason"] = outcome.pop("error")
            outcomes.append(outcome)
            if outcome["status"] != _SELECTED_SUCCESS[expected_action]:
                status = outcome["status"]
                failure_count = int(outcome.get("actual_status") != "book_segments_published")
                break
        finished = monotonic()
        result = {
            "schema_version": "market.canonical_retention_selected_run.v1",
            "status": status,
            "stop_reason": ("selected_action_complete" if status == "completed"
                            else "selected_action_stopped"),
            "storage_day": storage_day.isoformat(),
            "expected_action": expected_action,
            "plan": plan,
            "outcomes": outcomes,
            "failure_count": failure_count,
            "planning_pages": 1,
            "planning_seconds": planning_seconds,
            "elapsed_seconds": finished - started,
            "resume_authority": "committed_partition_pages_and_verifications",
            "prerequisite_commit_count": sum(
                outcome.get("prerequisite_commit_count", int(outcome.get("actual_status") in _PAGE_PREREQUISITE_STATUSES))
                for outcome in outcomes
            ),
        }
        if self.use_saved_history_policy:
            result["storage_policy"] = storage_policy_witness
        if verification_pages is not None:
            result["expected_verification_pages"] = verification_pages
        if verification_page is not None:
            result["expected_verification_page"] = asdict(verification_page)
        if verification_batch is not None:
            completed = len(outcomes) - failure_count
            result["expected_verification_batch"] = [asdict(page) for page in verification_batch]
            result["already_verified_pages"] = len(verification_batch) - len(pending)
            result["newly_verified_pages"] = completed
            result["next_reviewed_page_ordinal"] = pending[completed].page_ordinal if failure_count else None
        if manifest_set_hash is not None:
            result["expected_manifest_set_hash"] = manifest_set_hash
        observe(stage="finished", completed_steps=len(outcomes), status=status,
                storage_day=storage_day.isoformat(), action=expected_action)
        logger.info(
            "canonical_retention_selected_run_finished | storage_day=%s action=%s "
            "status=%s planning_seconds=%.6f elapsed_seconds=%.6f",
            storage_day, expected_action, status, planning_seconds,
            result["elapsed_seconds"],
        )
        return result

    def _selected_step(self, *, item, policy, storage_root, storage_day, expected_action, check_budget,
                       remaining_run_seconds, storage_policy_witness, verification_pages, verification_page,
                       manifest_set_hash):
        scope = {"action": expected_action, "storage_day": storage_day.isoformat()}
        try:
            check_budget()
            if not item["eligible"]:
                # Preserve the selected verifier's page-scope diagnostic without
                # starting publication, checkpoint work or retirement.
                blockers = item["blockers"]
                error = ", ".join(blockers)
                if expected_action == "verify_partition" and VERIFICATION_PAGE_BLOCKER in blockers:
                    error = f"canonical_archive_verify_page_scope_invalid: {error}"
                return {**scope, "status": "failed", "error": error}
            with_pins = {}
            if verification_page is not None:
                with_pins["selected_verification_page"] = verification_page
            if manifest_set_hash is not None:
                with_pins["expected_manifest_set_hash"] = manifest_set_hash
            outcome = self._execute_step(
                item=item, policy=policy, storage_root=storage_root,
                check_budget=check_budget, remaining_seconds=remaining_run_seconds,
                storage_policy_witness=storage_policy_witness, prerequisite_commits=[],
                expected_verification_pages=(item.get("page_count") if expected_action == "verify_partition"
                                             else verification_pages),
                **with_pins,
            )
            if outcome.get("status") == _SELECTED_SUCCESS[expected_action]:
                return {**outcome, **scope}
            if expected_action == "verify_partition" and outcome.get("status") == "book_segments_published":
                return {**outcome, **scope, "status": "deferred", "actual_status": outcome["status"],
                        "reason": "canonical_retention_book_progress",
                        "prerequisite_commit_count": outcome["segments"]}
            return {
                **outcome, **scope, "status": "failed", "actual_status": outcome.get("status"),
                "error": (
                    "canonical_retention_selected_outcome_changed: "
                    f"storage_day={storage_day} expected_action={expected_action} "
                    f"expected_status={_SELECTED_SUCCESS[expected_action]} actual_status={outcome.get('status')}"
                ),
            }
        except (CanonicalRetentionBudgetExceeded, MarketStorageLifecycleBusyError) as exc:
            logger.warning(
                "canonical_retention_selected_step_deferred | storage_day=%s action=%s reason=%s",
                storage_day, expected_action, exc,
            )
            return {**scope, "status": "deferred", "reason": str(exc)}
        except Exception as exc:
            logger.exception(
                "canonical_retention_selected_step_failed | storage_day=%s action=%s",
                storage_day, expected_action,
            )
            return {**scope, "status": "failed", "error": str(exc)}

    def _run(self, *, policy, storage_root, after_storage_day, cancelled, storage_policy_witness=None,
             progress=None, _between_pages=None):
        started = monotonic()
        deadline = started + policy.max_run_seconds
        cursor = after_storage_day if after_storage_day is not None else self._cursor
        explicit_cursor = after_storage_day is not None
        retry_day = None
        retry_attempted = False
        retry_followthrough = False
        budget_followthrough = {}
        staged_day = None
        staging_reason = None
        fresh_day = None
        publication_day = None
        publication_at = None
        if not explicit_cursor and self._retry_states:
            due = [state for state in self._retry_states.values()
                   if state.next_eligible_at <= started]
            if due:
                # Only the oldest due day can earn priority for committed
                # progress. Otherwise a succession of younger final pages
                # could indefinitely delay the handoff that unblocks them.
                oldest_due = min(due, key=lambda item: item.storage_day)
                if oldest_due.reason in {"cold_page_admitted", "book_segments_published", "whole_day_ready"}:
                    retry_day = oldest_due.storage_day
                else:
                    retry_day = min(due, key=lambda item: (item.next_eligible_at, item.storage_day)).storage_day
                cursor = retry_day - timedelta(days=1)
            elif cursor is None:
                # Skip cooling failures while still allowing later work. The
                # oldest due retry overrides this hint on a later natural run.
                cursor = min(self._retry_states)
        outcomes, initial_plan = [], None
        stop_reason = "step_budget"
        scans = 0
        planning_seconds = 0.0

        def observe(**fields):
            if progress is None:
                return
            try:
                progress({"schema_version": "market.canonical_retention_progress.v1", **fields})
            except Exception:
                logger.warning("canonical_retention_progress_observer_failed", exc_info=True)

        def check_budget():
            if cancelled is not None and cancelled():
                raise CanonicalRetentionStopRequested("canonical_retention_stop_requested: resume committed progress next run")
            if monotonic() >= deadline:
                raise CanonicalRetentionBudgetExceeded("canonical_retention_run_budget_exceeded: resume committed progress next run")

        def remaining_run_seconds():
            check_budget()
            return deadline - monotonic()

        cleanup_timeout_phase = None

        def prune_one():
            nonlocal cleanup_timeout_phase
            if cleanup_timeout_phase is not None:
                return False
            # A decision owns bounded independent commits. A cancellation can
            # only roll back the current transaction, never earlier removals.
            self._prefer_cold_prune = False
            began = monotonic()
            total, commits = 0, 0
            summary = None
            while commits < 32 and total < 10_000:
                rows = min(self._prune_rows, 10_000 - total)
                batch_start = monotonic()
                try:
                    cleanup = prune_oldest_retired_identities(
                        self.repository.database, deadline=check_budget, max_rows=rows)
                except MarketStorageLifecycleBusyError:
                    logger.info("canonical_cold_identity_cleanup_deferred | reason=lifecycle_busy")
                    break
                except Exception as exc:
                    original = getattr(exc, "orig", None)
                    sqlstate = getattr(original, "pgcode", None)
                    if getattr(exc, "connection_invalidated", False):
                        raise
                    statement = getattr(exc, "statement", "") or ""
                    phase = ("probe" if statement.lstrip().startswith("WITH chosen AS MATERIALIZED (") else
                             "delete" if "DELETE FROM market.fact_identities" in statement else "fence")
                    if sqlstate == "57014" and (
                        getattr(getattr(original, "diag", None), "message_primary", None)
                        == "canceling statement due to statement timeout"
                    ):
                        # The first-ID seek can traverse cold, deleted entries.
                        # The candidate query runs before either writer lock.
                        # At the floor, retry once while those pages may be warm.
                        retry = (cleanup_timeout_phase is None and phase == "probe"
                                 and rows == self._prune_rows == 1
                                 and min(deadline, began + 4) - monotonic() >= 2)
                        cleanup_timeout_phase = phase
                        self._prune_rows = max(1, rows // 2)
                        if retry:
                            check_budget()
                            logger.warning("canonical_cold_identity_cleanup_probe_retry | sqlstate=57014 rows=1")
                            continue
                    elif sqlstate != "55P03":
                        raise
                    logger.warning(
                        "canonical_cold_identity_cleanup_deferred | sqlstate=%s phase=%s rows=%s next_rows=%s",
                        sqlstate, phase, rows, self._prune_rows,
                    )
                    break
                if cleanup is None:
                    break
                total += cleanup["rows_removed"]
                commits += 1
                # A later batch can hit the deadline or a stop request.
                # Report each commit immediately within the same cleanup step.
                if summary is None:
                    summary = {**cleanup, "action": "prune_cold_identities"}
                    outcomes.append(summary)
                summary.update(rows_removed=total, committed_batches=commits,
                               day_complete=cleanup["day_complete"])
                now = monotonic()
                logger.info(
                    "canonical_cold_identity_cleanup_committed | storage_day=%s removed=%s complete=%s seconds=%.6f",
                    cleanup["storage_day"], cleanup["rows_removed"], cleanup["day_complete"], now - batch_start,
                )
                if cleanup_timeout_phase is not None or cleanup["day_complete"] or now - began >= 4:
                    break
                # Grow only on a full, fast batch with substantial margin under
                # the one-second statement cap. Never grow on a lock refusal.
                if now - batch_start < 0.1 and rows == cleanup["rows_removed"] == self._prune_rows:
                    self._prune_rows = min(1024, rows * 2)
            return summary is not None

        remaining_steps = policy.max_steps_per_run
        rewound_for_retirement = False
        while remaining_steps:
            remaining_steps -= 1
            planning_started = perf_counter()
            planning_outcome = "failed"
            try:
                observe(stage="planning", completed_steps=len(outcomes), planning_pages=scans,
                        after_storage_day=cursor.isoformat() if cursor else None)
                check_budget()
                plan_policy = replace(policy, max_plan_seconds=min(policy.max_plan_seconds,
                                                                   max(1, int(deadline - monotonic()))))
                plan = self.repository.plan(policy=plan_policy, storage_root=storage_root, after_storage_day=cursor)
                scans += 1
                initial_plan = initial_plan or plan
                check_budget()
                planning_outcome = "completed"
            except CanonicalRetentionBudgetExceeded as exc:
                stop_reason = exc.stop_reason
                break
            finally:
                planning_elapsed = perf_counter() - planning_started
                planning_seconds += planning_elapsed
                logger.info(
                    "canonical_retention_phase | phase=planning outcome=%s seconds=%.6f scan=%s "
                    "after_storage_day=%s",
                    planning_outcome, planning_elapsed, scans, cursor,
                )
            cold_cleanup = plan.get("cold_layout") and not explicit_cursor
            fresh_visit = (not retry_attempted and retry_day in self._retry_states
                           and self._retry_states[retry_day].reason == "whole_day_ready")
            prune_attempted = cold_cleanup and self._prefer_cold_prune and not fresh_visit
            if prune_attempted:
                try:
                    if prune_one():
                        continue
                except CanonicalRetentionBudgetExceeded as exc:
                    stop_reason = exc.stop_reason
                    break
            candidates = [item for item in plan["actions"] if item["eligible"]]
            item = None
            if retry_day is not None and not retry_attempted:
                retry_plan_item = next((candidate for candidate in plan["actions"]
                                        if date.fromisoformat(candidate["storage_day"]) == retry_day), None)
                item = retry_plan_item if retry_plan_item is not None and retry_plan_item["eligible"] else None
                if item is not None:
                    retry_attempted = True
                    logger.info(
                        "canonical_retention_retry_selected | storage_day=%s attempt_count=%s",
                        retry_day, self._retry_states[retry_day].attempt_count,
                    )
                elif retry_plan_item is None:
                    # Another committed owner may already have completed and
                    # removed the target. A fresh exact scan is authoritative.
                    retry_attempted = True
                    self._clear_retry(retry_day)
                else:
                    # A changed fresh plan cannot be bypassed. Delay another
                    # attempt and continue unrelated eligible work this run.
                    retry_attempted = True
                    blockers = retry_plan_item["blockers"]
                    self._schedule_retry(
                        day=retry_day,
                        reason=(COLD_RETIREMENT_ORDER_BLOCKER if blockers == [COLD_RETIREMENT_ORDER_BLOCKER]
                                else "fresh_plan_not_eligible"),
                        policy=policy, now=monotonic(), count_attempt=False,
                    )
                    oldest = plan.get("oldest_header_day")
                    if not rewound_for_retirement and oldest and COLD_RETIREMENT_ORDER_BLOCKER in blockers:
                        oldest_day = date.fromisoformat(oldest)
                        if cursor is not None and oldest_day <= cursor:
                            # The exact retry scan skipped the day that can
                            # unblock retirement. Replan once without spending
                            # a work step; the elapsed-time limit still applies.
                            rewound_for_retirement = True
                            cursor = oldest_day - timedelta(days=1)
                            oldest_retry = self._retry_states.get(oldest_day)
                            if oldest_retry is not None and oldest_retry.next_eligible_at <= started:
                                retry_day, retry_attempted = oldest_day, False
                            else:
                                retry_day = None
                            remaining_steps += 1
                            continue
            if item is None and not explicit_cursor:
                candidates = [
                    candidate for candidate in candidates
                    if date.fromisoformat(candidate["storage_day"]) not in self._retry_states
                    # Cleanup can wrap the scan. Only keep working on the
                    # selected day if its last step actually succeeded.
                    or (retry_followthrough and date.fromisoformat(candidate["storage_day"]) == retry_day)
                ]
            if not candidates:
                next_day = plan["next_after_storage_day"]
                cursor = date.fromisoformat(next_day) if next_day else None
                if cursor is None:
                    # Only after fresh discovery runs out, spend otherwise
                    # idle capacity on one day with committed progress. Keep
                    # the normal due-retry priority and every failure cooldown.
                    if cold_cleanup and retry_day is None and not retry_attempted and not rewound_for_retirement:
                        progress_day = min(
                            (state for state in self._retry_states.values()
                             if state.reason == "partition_followthrough"),
                            key=lambda state: (state.next_eligible_at, state.storage_day), default=None,
                        )
                        if progress_day is not None:
                            retry_day = progress_day.storage_day
                            cursor = retry_day - timedelta(days=1)
                            remaining_steps += 1  # Fresh plan still required before executing.
                            continue
                    if cold_cleanup and not prune_attempted:
                        try:
                            if prune_one():
                                continue
                        except CanonicalRetentionBudgetExceeded as exc:
                            stop_reason = exc.stop_reason
                            break
                    stop_reason = "scan_complete"
                    if plan["actions"]:
                        waiting = {"active_or_future_storage_day", "hot_window_not_elapsed"}
                        stop_reason = ("no_eligible_work" if all(set(row["blockers"]) <= waiting
                                                               for row in plan["actions"]) else "blocked")
                    break
                continue
            item = item or candidates[0]
            if cold_cleanup:
                self._prefer_cold_prune = True
            day = date.fromisoformat(item["storage_day"])
            # Revisit this day's durable progress on success/budget suspension;
            # skip a failed/busy day this cycle so it cannot starve later days.
            cursor = day - timedelta(days=1)
            prerequisite_commits = []

            def retain_prerequisite_progress(outcome):
                if prerequisite_commits:
                    outcome["prerequisite_commit_count"] = len(prerequisite_commits)
                    outcome["prerequisite_commits"] = list(prerequisite_commits)
                return outcome

            try:
                observe(stage="executing", completed_steps=len(outcomes),
                        storage_day=day.isoformat(), action=item["action"])
                result = self._execute_step(item=item, policy=policy, storage_root=storage_root,
                                           check_budget=check_budget, remaining_seconds=remaining_run_seconds,
                                           storage_policy_witness=storage_policy_witness,
                                           prerequisite_commits=prerequisite_commits,
                                           automatic_cold=bool(cold_cleanup))
                outcomes.append({**result, "action": item["action"], "storage_day": day.isoformat()})
                observe(stage="step_finished", completed_steps=len(outcomes),
                        storage_day=day.isoformat(), action=item["action"],
                        status=result.get("status"))
                # A later day cannot retire before this one. Put actual
                # verification progress back behind retries due at visit end.
                # Only hidden admission and final-page work get priority.
                if result["status"] in {"cold_page_admitted", "book_segments_published"} or (
                        cold_cleanup and result["status"] == "page_verified"
                        and item["storage_day"] == plan.get("oldest_header_day")):
                    staged_day, staging_reason = day, result["status"]
                if cold_cleanup and result["status"] == "page_acknowledged":
                    # One extra turn can reuse the same raw/checkpoint working
                    # set. Queue it at the first commit so already due retries
                    # stay ahead. The extra turn cannot renew itself.
                    retry = self._retry_states.get(day)
                    if item["archived_rows"] + result["row_count"] >= item["expected_rows"]:
                        publication_day = None
                    elif day != publication_day and (retry is None or retry.reason != "page_acknowledged"):
                        publication_day, publication_at = day, monotonic()
                if result["status"] in {"partition_reclaimed", "already_reclaimed"}:
                    cursor = day
                    self._clear_retry(day)
                    if cold_cleanup and result["status"] == "partition_reclaimed":
                        self._recheck_order_hint(day)
                    budget_followthrough.pop(day, None)
                    if day == retry_day:
                        retry_followthrough = False
                elif day == retry_day and day in self._retry_states:
                    retry_followthrough = True
                else:
                    self._clear_retry(day)
                    if not explicit_cursor:
                        budget_followthrough[day] = "partition_followthrough"
                logger.info("canonical_retention_step_finished | storage_day=%s action=%s status=%s",
                            day, item["action"], result["status"])
                # A final current-byte pass cannot carry evidence over a
                # visit boundary. Give it a fresh visit after the last page.
                # The next plan and reclaimer still re-resolve the full day.
                if cold_cleanup and (
                        (result["status"] == "cold_page_admitted" and result.get("last_hidden_page"))
                        or (result["status"] == "page_verified" and item.get("page_count")
                            and item.get("verified_page_count", 0) + 1 == item["page_count"])):
                    fresh_day = day
                    break
            except CanonicalRetentionBudgetExceeded as exc:
                outcomes.append(retain_prerequisite_progress(
                    {"action": item["action"], "storage_day": day.isoformat(),
                     "status": "deferred", "reason": str(exc)}
                ))
                if day in self._retry_states:
                    self._schedule_retry(
                        day=day, reason=exc.stop_reason, policy=policy,
                        now=monotonic(), count_attempt=False,
                    )
                    if day == retry_day:
                        retry_followthrough = False
                if not explicit_cursor and day != retry_day and exc.stop_reason == "time_budget":
                    budget_followthrough.setdefault(day, exc.stop_reason)
                stop_reason = exc.stop_reason
                break
            except MarketStorageLifecycleBusyError as exc:
                self._dispose_archive()
                outcomes.append(retain_prerequisite_progress(
                    {"action": item["action"], "storage_day": day.isoformat(),
                     "status": "deferred", "reason": str(exc)}
                ))
                self._schedule_retry(
                    day=day, reason=("cold_stage_pressure" if isinstance(exc, ColdStagePressure) else "lifecycle_busy"),
                    policy=policy, now=monotonic(),
                    handoff_busy=(cold_cleanup and item["action"] == "reclaim_partition"
                                  and isinstance(exc, ReclamationHandoffBusy)),
                )
                if day == retry_day:
                    retry_followthrough = False
                logger.info("canonical_retention_step_deferred | storage_day=%s action=%s reason=%s", day, item["action"], exc)
                cursor = day
            except Exception as exc:
                sqlstate = getattr(getattr(exc, "orig", None), "pgcode", None)
                if sqlstate == "57014":
                    # The archive owner has already rolled back. A statement
                    # cancelled at the run boundary must retain this day's
                    # resume cursor; a query timeout with budget left is still
                    # a real failure, as are non-cancellation errors.
                    try:
                        check_budget()
                    except CanonicalRetentionBudgetExceeded as budget:
                        outcomes.append(retain_prerequisite_progress(
                            {"action": item["action"], "storage_day": day.isoformat(),
                             "status": "deferred", "reason": str(budget)}
                        ))
                        if day in self._retry_states:
                            self._schedule_retry(
                                day=day, reason=budget.stop_reason, policy=policy,
                                now=monotonic(), count_attempt=False,
                            )
                            if day == retry_day:
                                retry_followthrough = False
                        if not explicit_cursor and day != retry_day and budget.stop_reason == "time_budget":
                            budget_followthrough.setdefault(day, budget.stop_reason)
                        stop_reason = budget.stop_reason
                        logger.info("canonical_retention_step_deferred | storage_day=%s action=%s reason=%s sqlstate=57014",
                                    day, item["action"], stop_reason)
                        break
                if sqlstate == "55P03":
                    self._dispose_archive(reason="relation_busy")
                    outcomes.append(retain_prerequisite_progress(
                        {"action": item["action"], "storage_day": day.isoformat(),
                         "status": "deferred", "reason": "canonical_retention_relation_busy"}
                    ))
                    # 55P03 also covers lock timeouts. Only the handoff's
                    # market SHARE and ACCESS EXCLUSIVE probes qualify. Keep
                    # placement guards (public or ACCESS SHARE) cooling.
                    statement = getattr(exc, "statement", None)
                    self._schedule_retry(
                        day=day, reason="relation_busy", policy=policy, now=monotonic(),
                        handoff_busy=(cold_cleanup and item["action"] == "reclaim_partition"
                                      and isinstance(statement, str)
                                      and statement.startswith(("LOCK TABLE ONLY market.", "LOCK TABLE market."))
                                      and statement.endswith((" IN SHARE MODE NOWAIT",
                                                              " IN ACCESS EXCLUSIVE MODE NOWAIT"))),
                    )
                    if day == retry_day:
                        retry_followthrough = False
                    logger.info("canonical_retention_step_deferred | storage_day=%s action=%s reason=relation_busy", day, item["action"])
                else:
                    self._dispose_archive(reason="step_failed")
                    outcomes.append(retain_prerequisite_progress(
                        {"action": item["action"], "storage_day": day.isoformat(),
                         "status": "failed", "error": str(exc)}
                    ))
                    self._schedule_retry(
                        day=day, reason=f"{type(exc).__name__}:{sqlstate or 'none'}", policy=policy,
                        now=monotonic(),
                    )
                    if day == retry_day:
                        retry_followthrough = False
                    logger.exception("canonical_retention_step_failed | storage_day=%s action=%s", day, item["action"])
                cursor = day
            else:
                # Only between successful page transactions. The final page
                # breaks above for a fresh whole-day visit. Fund one bounded
                # turn, the next plan and a full statement on the same clock.
                if (_between_pages and remaining_steps and cold_cleanup and storage_policy_witness
                        and result["status"] in {"page_acknowledged", "page_verified", "cold_page_admitted"}
                        # A canceled pre-lock read stops cleanup only. The
                        # retry may instead have timed out behind a writer fence.
                        and cleanup_timeout_phase in (None, "probe")
                        and (retry_day is None or retry_attempted)
                        and not any(row["status"] in {"failed", "deferred"} for row in outcomes)
                        and not (cancelled and cancelled())
                        and deadline - monotonic() >= policy.max_plan_seconds
                        + 2 * policy.execution_statement_timeout_ms / 1000):
                    _between_pages(plan, storage_policy_witness)
        if retry_followthrough and retry_day in self._retry_states:
            self._schedule_retry(
                day=retry_day, reason="partition_followthrough", policy=policy,
                now=monotonic(), count_attempt=False,
            )
        if not explicit_cursor and stop_reason in {"step_budget", "time_budget"}:
            queued, unrepresented = [], []
            for resume_day, reason in sorted(budget_followthrough.items()):
                # A later genuine failure/busy refusal already owns this hint.
                # Never replace its reason, age or failure-attempt accounting.
                if resume_day in self._retry_states:
                    continue
                self._schedule_retry(day=resume_day, reason=reason, policy=policy,
                                     now=monotonic(), count_attempt=False)
                (queued if resume_day in self._retry_states else unrepresented).append(resume_day)
            if unrepresented:
                # A full queue cannot leave unfinished work behind the scan.
                before = min(unrepresented) - timedelta(days=1)
                cursor = min(cursor, before) if cursor is not None else before
            elif queued:
                # Durable state still owns the actual resume point. This hint
                # lets fresh discovery advance while unfinished work cools.
                cursor = max(cursor, max(queued)) if cursor is not None else max(queued)
            # A refusal can become due before the next worker tick. Do
            # not put a publication turn ahead of it, even for another day.
            if publication_day and any(
                    hint.reason not in {"partition_followthrough", "time_budget", "page_acknowledged"}
                    for hint in self._retry_states.values()):
                publication_day = None
            # Committed progress can resume at the next natural worker tick.
            state = self._retry_states.get(fresh_day or staged_day or publication_day)
            if state is not None and state.reason in {"partition_followthrough", "time_budget"}:
                if fresh_day or staged_day:
                    state.reason = "whole_day_ready" if fresh_day else staging_reason
                    state.next_eligible_at = monotonic()
                else:
                    state.reason = "page_acknowledged"
                    state.next_eligible_at = publication_at
                logger.info("canonical_retention_staging_continue | storage_day=%s reason=%s",
                            state.storage_day, state.reason)
        self._cursor = cursor
        failures = sum(item["status"] == "failed" for item in outcomes)
        prerequisite_commits = sum(item.get("prerequisite_commit_count", 0) for item in outcomes)
        finished = monotonic()
        result = {"schema_version": "market.canonical_retention_run.v1",
                  "status": "degraded" if failures else "bounded" if stop_reason.endswith("budget") else stop_reason,
                  "stop_reason": stop_reason, "plan": initial_plan, "outcomes": outcomes, "failure_count": failures,
                  "planning_pages": scans, "planning_seconds": planning_seconds,
                  "elapsed_seconds": finished - started,
                  "next_after_storage_day": cursor.isoformat() if cursor else None,
                  "resume_authority": "committed_partition_pages_and_verifications",
                  "prerequisite_commit_count": prerequisite_commits,
                  "retry_schedule": self._retry_schedule(finished)}
        if self.use_saved_history_policy:
            result["storage_policy"] = storage_policy_witness
        observe(stage="finished", completed_steps=len(outcomes), status=result["status"],
                next_after_storage_day=result["next_after_storage_day"])
        logger.info("canonical_retention_run_finished | status=%s steps=%s scans=%s prerequisite_commits=%s failures=%s next_after_storage_day=%s",
                    result["status"], len(outcomes), scans, prerequisite_commits, failures,
                    result["next_after_storage_day"])
        return result
