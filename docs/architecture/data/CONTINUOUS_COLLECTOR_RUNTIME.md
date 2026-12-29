---
component: continuous-collector-runtime
subsystem: data
layer: service
doc_type: architecture
status: active
tags:
  - market-data
  - collectors
  - continuous
  - supervision
  - recovery
  - capacity
  - retention
  - timescaledb
code_paths:
  - src/core/storage_writer_fence.py
  - portal/backend/run_backend.py
  - tests/test_market_data/test_storage_writer_fence.py
  - portal/backend/service/market/canonical_retention.py
  - src/core/settings.py
  - src/data_providers/structured_facts.py
  - src/market_data/instrument_enrollment.py
  - src/data_providers/providers/chainlink.py
  - src/data_providers/streams/runtime.py
  - src/core/market_storage_lifecycle.py
  - src/market_data/archive.py
  - src/market_data/stream_enrollment.py
  - portal/backend/service/market/collector_definition_enrollment_service.py
  - portal/backend/service/market/collector_supervisor.py
  - tests/test_market_data/test_continuous_collector_supervisor.py
  - tests/test_market_data/test_collector_shutdown_signal.py
  - tests/test_market_data/test_storage_online_collector_drain_db.py
  - portal/backend/service/market/collector_safety.py
  - portal/backend/service/market/collector_service.py
  - portal/backend/service/market/continuous_stream_collector.py
  - portal/backend/service/market/continuous_stream_runtime.py
  - portal/backend/service/market/market_storage_lifecycle.py
  - portal/backend/service/market/market_structure_service.py
  - portal/backend/service/storage/repos/market_lifecycle.py
  - portal/backend/service/storage/repos/fact_retention.py
  - portal/backend/service/storage/repos/fact_references.py
  - portal/backend/service/storage/repos/market_structure.py
  - portal/backend/workers/market_data_collector.py
  - portal/backend/workers/retained_book_handoff.py
  - tests/test_market_data/test_retained_book_handoff.py
  - tests/test_market_data/test_book_handoff_db.py
  - portal/backend/workers/market_data_collector_health.py
  - portal/backend/workers/single_node_initializer.py
  - portal/backend/controller/market_data.py
  - cli/main.py
  - scripts/reporting/docker_capacity_sampler.sh
  - scripts/reporting/host_capacity_sampler.ps1
  - scripts/db/manual_enable_market_storage_lifecycle_v1.sql
  - scripts/db/manual_migration_book_operational_rollups_v1.sql
  - config/defaults.yaml
  - docker/grafana/provisioning/dashboards/capacity-database-growth.json
  - docker/grafana/provisioning/alerting/collector-safety.yml
  - docker/docker-compose.yml
  - docker/docker-compose.server.yml
  - config/market_data/coinbase_perpetual_instruments.v1.json
  - scripts/automation/server_deploy.sh
---
# Continuous Collector Runtime

## Purpose

The continuous collector runtime owns provider streams that must remain active
indefinitely. It is a generic supervised worker boundary, not a trade-specific
daemon. Provider/domain implementations register adapters against explicit
stream definitions; unsupported or ambiguous definitions fail loudly without
stopping healthy collectors.

The scheduled open-interest, funding, and manifest-bound structured Fact
collectors use the same worker process and operator lifecycle, with the
scheduler's bounded attempt/lease contract rather than a socket session. The first
structured adapter polls a Chainlink MVR reserve bundle and emits canonical
`asset.reserve_state.v1`; it is not a separate Chainlink research subsystem.
The first continuous adapters implement Coinbase `market_trades` plus
`heartbeats` and Coinbase `level2` plus `heartbeats`. Future trade, book, news,
or alternate-provider collectors register a transport adapter and a projection
adapter rather than adding provider or channel switches to the supervisor,
runtime, or definition repository.

Scheduled structured definitions are installed disabled by default. Their
manifest pins schema, subject, dimensions, provider mapping, endpoint
environment reference, cadence, staleness, and adapter configuration. The
normal scheduler owns restart, fencing, retries, attempt logs, and gap evidence.
Repeated latest-state reads are idempotent; changed provider reports append new
canonical observations and never overwrite history.

The runtime has no default provider, analyzer, or projection. A transport
adapter owns connection, authentication, subscription, parser, and
observed-channel binding. A projection adapter creates its epoch analyzer and
owns canonical translation, domain state, recovery, and projection-specific
counters. Registration must resolve exactly one supervisor
adapter composing those two capabilities. L2 is therefore a normal continuous
collector whose book projection additionally owns reconstruction validity and
checkpoint evidence. Per-epoch projection state and analysis are opaque to the
runtime; the finalizer returns them only to the adapter that created them.

Authentication is definition material, not a property of the collector
lifecycle. Coinbase documents `market_trades`, `level2`, and `heartbeats` as
public channels, so the single-node manifests enroll them with public auth mode
and the transport sends no JWT. A separately reviewed enrollment may select
`auth_mode: authenticated`; only that branch resolves credentials and signs
each subscription. The locked Coinbase SDK supports the CDP-recommended
Ed25519 format as well as legacy ECDSA, and provider-specific onboarding proves
local JWT signing before saving a downloaded key file.

The full server composition runs TimescaleDB, the backend control plane, both
operator frontends, this collector worker, database administration, and the
Grafana/Loki/Alloy observability surface. It uses commit-tagged application
images, private database networking, loopback-only host publication, durable
NVMe PostgreSQL, an explicit host archive mount, health-gated startup, and a
five-minute collector drain window. The `tsdb` container has an isolated 1 GiB
`/dev/shm` allocation so bounded PostgreSQL parallel work has explicit dynamic
shared-memory headroom instead of Docker's small default. This is runtime
capacity, not durable storage, a PostgreSQL schema change, or permission for
unbounded query fan-out.

IBKR Gateway remains profile-gated because broker credentials and trading
surfaces require separate admission. The deployment helper promotes an exact
reviewed Git commit and retains prior commit-tagged images for compatible
rollback; it does not make the agent or Git checkout a workload supervisor. A
merge does not deploy this capacity setting. It takes effect only when an
operator promotes the reviewed release and Compose recreates `tsdb`; that
container replacement preserves the PostgreSQL named volume and runs no schema
migration.

Alloy is the native-server topology's only normal Docker-to-Loki shipper. Local
development instead uses its supported Promtail service. The two must never
scrape the same collector or application-container streams. Collector processes
write structured logs to stdout/stderr and do not activate a direct or
in-process Loki hot-path fallback when a shipper is absent.

## Runtime Contract

One enabled definition maps to one supervisor task and one fenced stream claim.
The generic policy in `src/data_providers/streams/runtime.py` bounds:

- segment age and byte size;
- in-flight finalization segments;
- lease and heartbeat cadence;
- reconnect backoff, stale-heartbeat detection, and continuous-disconnect
  budget.

Acquisition writes every provider frame to a fsynced local WAL before parsing.
It rotates sealed segments while the provider socket remains active and sends
them through a bounded asynchronous finalization queue. Archive upload, manifest
mapping, canonical trade publication, coverage revision, and completed-bucket
materialization occur off the acquisition loop. A full queue or spool limit is
a visible hard failure; memory or disk backlog cannot grow without bound.

A live socket checks its lease at each heartbeat. If publication holds the
lease row, waiting can fill the transport queue and prevent reading a Pong.
Only the receive loop may defer that renewal until its next check. This requires
a fresh read-committed match of the complete claim with more than half the
lease duration and more than two heartbeat intervals remaining on the database
clock. A deferral grants no new time or write authority. Otherwise the locked
renewal is required and must reject expiry after waiting. Bounded validation,
drain, recovery, release and all writes retain their blocking fences.

Before acquisition starts, the runtime performs one exact definition-scoped
spool scan off the event-loop thread. It then enforces the byte bound from a
thread-safe, constant-time ledger. A segment updates that ledger only after a
durable append succeeds or after an acknowledged spool is durably deleted, so
the receive path never traverses historical spool directories. A low-frequency
off-thread scan detects drift; its result replaces the ledger only when no
tracked filesystem mutation overlapped the scan. Corrected drift is logged, and
uncertain accounting fails closed until a clean reconciliation succeeds.

A frame that fails local spool admission, rotation or append fails the collector
even if shutdown was requested. Preserve the open file for normal recovery.
The byte ledger can reconcile after a failed flush while a complete record is
still unconfirmed. Only recovery may remove an empty open segment, after
checking its path, identity and header-only contents. Before discarding an
already acknowledged predecessor, the finalizer can reconcile uncertain
accounting once. Cleanup still requires the normal mutation guard. Failure
leaves the acknowledged spool in place. An empty tail gives no evidence
that an earlier segment closed its book interval.

Inspect complete records without repairing partial tails during discovery.
Under the resumed lease, record any incomplete byte counts at recovery start
before repairing the files. For legacy L2, a committed book update without
a processing receipt can still rewind. A surviving acknowledgement or
publication receipt requires reconciliation before this definition may
resume. Keep the files and the original receipt. Replaying under a new event
ordinal could certify a different terminal state.

For a managed L2 session the admission already binds the raw content, original
clocks and terminal decision. Reproduce the committed decisions and match
the accepted rows before discarding a surviving spool. The last file on disk
does not determine whether the committed segment closed the book. Neither
format may skip rows on missing, ambiguous or conflicting evidence.

Supervisor shutdown must propagate an incomplete collector drain. Task exceptions,
cancellations, drain timeouts and unresolved failures during restart backoff are
retained by definition and leave the supervisor failed. A later successful run
that drains normally clears that definition's failure. Unsupported definitions
remain quarantined independently; their registration errors do not turn healthy
collector shutdown into a publication failure. A failed supervisor thread also
causes stop() to raise, including repeated stop calls after the thread has ended.
The worker still stops lifecycle maintenance and its heartbeat, then reports its
existing shutdown-failed exit code 5 instead of clean exit 0. It never deletes WAL
in response to this failure. A process exit is not storage-switch authority.

Reconnect creates a new connection epoch on the same logical session. The
disconnect budget resets only after a provider message arrives, not after a
successful socket handshake. Sequence, subscription, heartbeat, snapshot, and
coverage evidence remain epoch-scoped.
The transport returns the epoch of a successfully established connection, and
the runtime advances its accepted epoch only after validating that return value.
A failed connection attempt therefore cannot move either side of the accepted
epoch boundary.

Projection-quality rejection is distinct from transport failure. For example,
Coinbase can emit a mixed trade update whose maker sides include
`UNKNOWN_ORDER_SIDE`. The trade projection archives the exact frame, admits
the BUY/SELL siblings, folds the rejected trades into one typed quality event,
invalidates the affected flow-coverage interval, and acknowledges the segment.
It never guesses a side, drops the raw record, or terminates the generic stream
runtime on that known provider sentinel. Retained-spool recovery applies the
same rule idempotently, so one semantically unusable trade cannot become a
permanent restart loop. A projection-invalidated coverage revision is closed at
the last mapped receive ordinal and effective time even when the spool segment
is nonterminal. Its closing evidence records `projection_invalidated`; it does
not invent a transport-disconnect event. The epoch state stays until its terminal
segment, so a later valid batch cannot erase the earlier invalidation.

Coinbase may also publish a schema-valid Level 2 `snapshot` whose `updates`
array is empty. The runtime archives that frame and records an exact
`book_invalid` quality boundary at the provider message clock, but it does not
create a snapshot Fact, BBO, depth, response feature, checkpoint, or valid
coverage. The reconstructed book remains unavailable until a later complete
snapshot opens a new validity interval. Retained-spool recovery applies the
same deterministic rule, so the empty frame cannot permanently block reconnect.
Malformed Level 2 update arrays and empty update events remain explicit
`decode_error` evidence rather than being silently reinterpreted as snapshots
or no-ops.

When an acknowledged live segment ends with an invalid Level 2 book or
updates awaiting an initial snapshot, the projection requests a fresh
snapshot through the existing reconnect path. Control-only startup segments
do not trigger this request.
Only the active connection epoch can act on its request, with reconnect
enabled and after the current frame is spooled. A later acknowledged valid
segment withdraws a pending request. Terminal and recovery segments cannot
request reconnects. The runtime records `projection_resync_required`, seals
the tail and retains the disconnect boundary. Only a fresh complete snapshot
can restore coverage. Updates across the invalid interval remain suppressed.

A running stream limits these requests to one per five minutes, below the
six-disconnect storm threshold over fifteen minutes. Capture and lease
renewal continue during that guard. Transport failures still follow their
own reconnect policy.

Operator telemetry uses the Level 2 reconstruction for the same series,
definition, session and connection epoch as the latest archived provider
activity. A fresh heartbeat on a new connection cannot carry forward a valid
book from its predecessor. The feed remains delayed until the matching
reconstruction is `valid`. Container liveness remains a
separate process/supervisor signal so one delayed feed does not restart healthy
sibling collectors.

After a terminal segment is archived, mapped, canonicalized, and its terminal
coverage revision is committed, the finalizer retires that connection epoch's
projection state. Memory is therefore bounded by active/finalizing epochs, not
the lifetime reconnect count.

Trade-flow finalization uses the existing hot coverage hold to keep raw-reference
admission independent of the connection's accumulated mapping count. The writer
resolves the requested coverage revision and checks its opening/last raw mappings
under the normal manifest-lock and expiry protocol. First admission without a hot
holder still checks the full bounded reference set. This removes a recurring
`canonical_raw_reference_budget_exceeded` failure on long connections without
raising the mapping limit, weakening retention, changing bucket values or
introducing another recovery path. See the [reference lifetime boundary](GENERALIZED_FACT_DATA_PLANE.md).

Level 2 operator totals are also bounded by one rebuildable
`market.book_operational_rollups` row per series. Snapshot, update-batch, and
mutation counts advance from the canonical Fact commit suffix inside the same
fenced transaction as ingestion. An always-on database insert trigger advances
checkpoint count in the checkpoint transaction only when its immutable insert
succeeds, including through an older application writer. A new L2 definition
cannot exist without its series-owned counter row: L2 series registration
creates or reuses that row in the same transaction, and definition enrollment
only asserts it. An existing store must run the explicit
single-worker seed migration with writers stopped. Missing rows or trigger
or exact trigger/function-contract drift fail loudly. The generic Fact writer
rejects L2 book Facts, the privileged
lane requires a stream fence and forbids corrections, and each suffix fold must
equal the current transaction's inserted count. A bounded latest-Fact
high-water check catches bypasses and old-code rollback writes, while the
durable checkpoint trigger prevents backdated inserts from evading the exact
count; the latest checkpoint guard verifies its marker. Every fenced mutation
also binds the claim's source, series, provider, venue, product, channels, and
configuration back to the stored definition. Checkpoint lineage accepts only
acknowledged source manifests from that definition, session, connection epoch,
and product whose receive range contains the checkpoint cut. These counters
accelerate status only and never become archive, replay, or dataset truth.

## Stop, Restart, And Recovery

A normal stop closes the provider connection, seals the final segment, drains
all archive/database finalizers, records terminal evidence, and only then
releases the fencing lease.

The worker's generic supervisor drain budget defaults to 270 seconds through
`workers.collectors.shutdown_drain_timeout_seconds`, leaving a nominal 30-second
margin inside the single-node container's five-minute stop grace period.
Scheduler wakeup and later heartbeat cleanup use that margin. The first
supervisor stop request sets one deadline. Polling and task shutdown share
that time. A repeated stop cannot extend the drain.

A managed book publication owns the next session event number until its
transaction finishes. If a connection, disconnect or stop event waits behind
it, the capture task renews its lease at the configured heartbeat interval.
Waiting allocates no event number and never retries a database write.
Renewal continues through terminal drain so a replacement owner cannot
overlap unfinished canonicalization. Before recording interruption, capture
settles any session event already submitted to a thread. A timed-out lock
attempt writes nothing. Unfinished spool evidence remains for replay.
Lease release failure is a task failure with correlated context. Any
supervisor, lifecycle or worker-heartbeat shutdown failure makes the worker
exit nonzero after bounded cleanup. These rules apply to every registered
continuous projection.

After an interruption, the next owner scans durable spool segments before
opening a new session. It:

1. validates and reclaims the original session under a fresh lease generation;
2. truncates only an incomplete final JSONL tail and records the byte count;
3. publishes the immutable archive and mappings idempotently;
4. invokes the registered projection adapter to rebuild canonical output;
5. closes or invalidates prior coverage at its last already-proven event;
6. records recovery lifecycle evidence and releases the recovery claim.

Recovery, session handoff and interruption check the configured working
mount and scan only the selected definition. A new definition may have no
directory yet. An unreadable subtree, unexpected link or unavailable mount
blocks the transition. Even a zero-byte open or sealed segment is pending.

A segment that disappears between that scoped discovery and
open fails that definition's recovery with the definition, path, and recovery
phase; disappearance is not proof that another owner archived the segment.
Corrupt headers and definition-identity mismatches likewise fail loudly.

The next provider connection must establish a new coverage interval. Collector
downtime is therefore visible and never bridged by invented completeness.
Trade recovery republishes immutable trades. L2 recovery verifies a typed book
checkpoint, replays acknowledged raw deltas, reconciles the exact state and
validity interval, then records the restart discontinuity. If that proof is not
possible, the book remains invalid until a fresh provider snapshot establishes
a new valid interval.

The retained-spool boundary is authoritative during recovery. A process can be
interrupted after its canonical book transaction advances the disposable
reconstruction watermark but before the local spool acknowledgement is written.
L2 recovery therefore selects the latest verified checkpoint strictly before
the first retained record, replays only earlier acknowledged archives, and then
re-applies every retained segment idempotently. It does not try to reconcile a
pre-tail reducer against a watermark that can already include that same tail.
When the immutable book Fact already exists, recovery reuses its persisted
acceptance clock; an interrupted post-book feature stage can therefore be
repaired without manufacturing a correction to the canonical source Fact.
When the first complete snapshot follows a long stretch of invalid book or
control frames, its raw dependency starts at the beginning of that connection.
The collector verifies the raw prefix in small committed intervals using the
same archive receipts as retention. Each retry starts after the last verified
receive ordinal for that definition, session, connection epoch and product. Publication
still checks the direct raw references and every uncovered position before it
acknowledges the local spool.
This rule belongs to the L2 projection adapter; lease, WAL, queue, lifecycle,
and restart orchestration remain provider- and projection-neutral.

Derived BBO and depth source validation uses the canonical L2 observation key
to reach the existing `(series_id, observation_key, revision)` index before it
checks provenance, validity, and state hashes. Source proof remains strict, but
continuous finalization no longer performs a JSON-expression scan for every
derived observation. Sustained admission still depends on measured
capture-to-canonicalization lag and bounded spool growth, not merely free disk.

## Storage Lifecycle

With the default `storage.maintenance_owner=collector`, the collector worker
also owns a provider-independent storage-lifecycle
supervisor. It plans bounded work on an hourly default cadence and never blocks
the acquisition loop. Planning and execution share one typed policy; the safe
default is `execution_enabled: false`, so deployment produces plans without
mutation until an operator reviews the output and explicitly enables execution.
Archive windows, canonical hot windows, compaction thresholds, batch limits, and
the execution gate are configuration values with environment bindings shared
by the backend API and collector worker; moving to a different volume or cloud
deployment does not require a code change.

Raw lifecycle execution takes one global PostgreSQL advisory fence. Dataset freeze
and explicit archive-pin transactions take the corresponding shared fence, so
an object or Timescale chunk cannot pass its final pin check while a new pin is
being committed. Operations are idempotent and append `planned`, `completed`,
`skipped`, or `failed` evidence to `market.storage_lifecycle_events`.

The active raw lifecycle has two action types:

- `archive_compact` combines a contiguous, same-session/same-epoch raw manifest
  set into verified Parquet/ZSTD without taking or interrupting the live stream
  lease. A group becomes eligible after its first-receive UTC hour ends plus
  `compaction_min_age_minutes`; each source must also satisfy the existing
  last-received age check. This delays compaction of an accumulating hour instead
  of repeatedly rewriting its replacements as small segments arrive. Delayed
  manifest publication can still require a later merge; this is not an
  exactly-once compaction guarantee. Source bytes remain readable while waiting
  and until the post-compaction grace period expires. Eligibility changes do not
  change object formats, lineage, operation IDs, pins, or expiration rules.
- `archive_expire` rechecks dataset and explicit pins, verifies source and any
  replacement checksums, fsyncs filesystem deletion, then records immutable
  completion evidence. A manifest remains visible as `expired` and replay fails
  with that explicit state.

Expiration additionally protects hot canonical backlog and permanent cold
dependency holds. Its final status check/unlink holds a narrow manifest row lock
that conflicts with new canonical reference publication. Busy targets defer to
a later run; an expiry completion prevents subsequent publication of a new
reference to that expired copy. Other objects do not take a global ingestion
fence. Canonical no-ops remain envelope-only. The complete lifetime protocol and
its bounded mapping work are described in
[Generalized Fact Data Plane](GENERALIZED_FACT_DATA_PLANE.md#hot-backlog-and-reference-lifetime).

Legacy `chunk_compress`/`chunk_expire` arrays remain empty. Their retired
family-table policy keys are rejected and must not operate on generalized Facts.
`scripts/db/manual_enable_market_storage_lifecycle_v1.sql` is historical
family-table cutover evidence, not the activation procedure for today's schema.
No Timescale automatic-retention job can replace QT's evidence/pin checks.

Canonical daily hot-payload planning is included separately in these same
operator responses. Configuration is under
`market_data_lifecycle.canonical_retention`: a default 30-complete-day placement
window, exact per-family overrides, optional hot-payload/archive-filesystem byte
budgets, a free-space reserve, and bounded candidate inventory. The longest
family window protects each mixed day, including late-arriving revisions.
Every field has a `QT_MARKET_DATA_LIFECYCLE_CANONICAL_*` environment binding.
Continue a bounded inspection using `lifecycle-plan
--canonical-after-storage-day YYYY-MM-DD` and the returned cursor. Full storage
totals are separate from paginated candidate details.

Canonical scans and execution run outside the raw exclusive fence. The
orchestrator advances bounded seal/stage/verify/reclaim steps, using committed
page/receipt progress after restarts. It has a separate default-false canonical
execution flag; the existing raw execution flag alone does not activate it.
An older verifier's admitted partition first takes a `restart_verification`
step: all hot data and old receipts remain, and current page/partition checks
must finish before any reclamation.
The supervisor passes stop requests and exposes the canonical result/cursor in
its last-run snapshot. Unsupported dependency families still block their whole
physical day; complete closure and production proof remain activation gates. See
[Generalized Fact Data Plane](GENERALIZED_FACT_DATA_PLANE.md#canonical-retention-planning)
for cutoff, budget, pressure, verification, and physical-reclamation contracts.

Operator surfaces are:

- `qt data market-structure lifecycle-plan` for a non-mutating candidate and
  blocker report;
- `qt data market-structure lifecycle-run` for the same dry run;
- `qt data market-structure lifecycle-run --execute` only after the policy gate
  is enabled (canonical work also requires its separate execution flag);
- `qt data market-structure lifecycle-run --canonical-after-storage-day YYYY-MM-DD`
  to resume a bounded canonical candidate scan; without `--execute` this stays dry;
- `qt data market-structure lifecycle-events` for immutable raw-object deletion,
  compaction, compression, skip, and failure evidence. Canonical phase progress
  remains in its partition/page/receipt tables and structured run outcomes.
- `qt data collectors create-structured` for a reviewed scheduled structured
  Fact definition; `--enabled` is required to grant collection authority.

## Operator Lifecycle

`qt data market-structure` retains code-reviewed setup, proof, and safety
operations:

- `continuous-validate` starts the implementation path for a bounded
  60-second to seven-day proof;
- `continuous-evidence` derives proof status from canonical session, archive,
  mapping, quality, and coverage rows;
- `enroll` applies a validated product/stream fleet manifest;
- `safety-halt`, `safety-acknowledge`, and `safety-status` operate persistent
  global, fleet, and stream latches.

Normal lifecycle control is provider-neutral and goes through
`qt data collectors start|stop|restart|pause|resume`. The same operations are
used by Frontend V2 and MCP, preserve request/actor/reason context, and append
immutable operation evidence. No surface edits the stream adapter or runtime
configuration while operating it.

The BIP, ETP, and SLP trade and L2 enrollments are continuous: their runtime has
no `stop_at`. A restart reconstructs desired tasks
from the database and cannot bypass an active safety latch. Reapplying an
enrollment changes reviewed configuration but does not overwrite an operator's
later stopped or paused lifecycle state.

A reviewed stream enrollment may declare a positive integer
`max_inflight_segments` alongside its spool and segment byte limits. Omission
keeps the four-slot default and preserves existing manifest material/hashes;
an explicit value becomes part of the manifest hash and is retained by product
templates. This is reviewed capacity configuration, not a new lifecycle action
or arbitrary runtime-JSON editor.

To change the queue, stop or pause through the canonical collector controls,
wait for successful drain and loss of the live lease, apply the reviewed
manifest, then explicitly start or resume. The definition repository refuses a
queue change while desired running or a live lease remains. Reapplication is
idempotent and never resumes a paused collector. Restoring a prior limit uses
the same sequence and advances configuration generation; it does not erase
operation history. A manifest value alone does not admit a maintenance duration:
queue occupancy, spool arrivals, memory, cancellation and rollback still need
their measured resource budget.

Stored runtime-policy rows keep their existing format. Older enrollment loaders
can use the preserved original manifests; they reject manifests containing the
new optional field. Fleet enrollment commits each definition separately. If an
apply fails, keep the selected collectors paused, inspect each definition's
manifest hash, queue value and generation, and reapply the same reviewed
manifest to finish. Resume only after every selected definition matches.

## Resource Authority

Resource detection is scoped. Container CPU/memory and Docker engine storage
can be detected inside the runtime. On native Linux, the engine filesystem is
authoritative for its backing volume. On Docker Desktop/WSL, that same sample is
only virtual-guest capacity and must not be presented or admitted as physical
host headroom.

`docker_capacity_sampler.sh` emits `capacity_scope`, `capacity_authority`,
`physical_host_visible`, `runtime_kind`, and `resource_id` with each sample.
The Docker storage mount is configurable with `QT_DOCKER_STORAGE_ROOT`; no host
drive is encoded in the application.

On Windows Docker Desktop, the optional
`scripts/reporting/host_capacity_sampler.ps1` reads Docker's
`CustomWslDistroDir`, locates the Docker data VHDX, derives its backing volume,
and emits physical free/used/reserve bytes, allocated VHDX growth, and projected
days to reserve. It falls back only to bounded Docker/WSL metadata locations and
fails visibly when discovery is unavailable. Promtail ingests its bounded daily
NDJSON files through the supported local-development Loki path; the
native-server topology continues to use Alloy rather than double scraping with
Promtail. Its opt-in
`-InstallScheduledTask` mode installs a user-level, at-logon, restart-on-failure
task; application startup never mutates host scheduling implicitly.

Cloud deployments should provide the equivalent `physical_host_filesystem` or
`cloud_volume` authority from the mounted data volume/provider. Automatic
detection is valid only when the runtime can observe the real backing resource;
otherwise the state is `unavailable`, never an optimistic estimate.

## Collector Safety Authority

Each enrollment pins a `CollectorSafetyPolicy`. Qualification derives adapter
support, exact product registration, writable storage, actual filesystem free
bytes, current spool utilization, and applicable persistent latches. Operators
do not supply an optimistic storage budget to make a stream eligible.

Free bytes and projected archive growth refer to the archive filesystem.
Spool utilization counts the stream's open and sealed bytes under its configured
working root, which defaults to the archive root. The supervisor reads the
current writer's reconciled byte count for the same definition and control
generation. A stream with no active owner is measured from its files off the
capture loop. An uncertain writer instead uses its existing reconciliation
guard. A scan that fails or overlaps a mutation cannot replace tracked bytes.
A pending measurement permits only the existing task to finish recovery. A new
owner must wait for any drain and a fresh check. If the mount or the measurement
is unavailable, the stream drains or waits for fresh qualification. Unknown
bytes alone do not create or clear a persistent halt.
Measured warnings and critical thresholds still apply. The writer still checks
capacity before every append and requires reconciliation after uncertain writes.

Warning thresholds append immutable safety evidence and trigger Grafana without
stopping collection. The first sample for each stream, policy and warning
reason set owns its five-minute window across polls and restarts. A critical
reading after acknowledgement gets a fresh halt and pause tied to that
evaluation and control generation. Critical thresholds append evidence, latch
the stream, disable desired work, and let the normal collector shutdown drain archives and
canonicalization before the lease is released. Local spool exhaustion remains
an immediate fail-closed condition.

Safety state is a database projection derived from append-only warning, halt,
and acknowledgement events. The applicable `global:*`, fleet, and stream scopes
are checked on every supervisor pass, so process/container restart cannot clear
a halt. A distinct operator acknowledgement is required to release a scope.
Replaying a request checks its original intent and leaves the current latch
unchanged. An acknowledgement that supplies `evidence.halt_event_id` must match
the scope's current halt when it commits. A mismatch rejects the request and
its event together. Acknowledgement alone never resumes a paused stream.

## Server Promotion Evidence

Compatible server updates may use the explicitly triggered, CI-gated promotion
helper described in [ADR 0068](../decisions/0068-rehearse-explicit-server-promotion.md).
The actual-core disposable rehearsal verifies clean collector stop and renewed
heartbeat with enrollment disabled. It does not certify active provider-stream
continuity; collector leases, finalizers, gap evidence, and release-specific
post-cutover acquisition checks retain their existing authority.

The container health probe reads the latest live heartbeat for its own hostname
through a bounded, read-only `PG_DSN` connection. The returned row retains both
start and heartbeat timestamps so restart verification can distinguish a new
worker from the prior process. It does not initialize or provision
schema; the worker retains startup schema validation. Missing/stale heartbeats and
a failed continuous supervisor fail the probe. Maintenance readiness separately
requires its completed outcomes and recovery-copy evidence.


The existing storage-lifecycle supervisor accepts optional history-movement and
local-recovery runners after retention releases its transaction/fence. They use
the same recurring thread, in that order; no second timer is introduced. History
handles at most one eligible day per pass so recovery has a turn between moves.
An exception or busy retention phase does not suppress these attempts, and a
history failure does not suppress recovery. Each phase has a separate outcome in
the worker's lifecycle snapshot. Configured phases publish in-progress state before
calling their runner and timestamp their returned outcome afterward. The
existing collector heartbeat persists these observations for Storage settings;
an active heartbeat alone is not evidence of a successful maintenance pass.
Failures returned by retention remain degraded even if the following phases
succeed. Shutdown cancellation reaches active work
and skips later phases. A maintenance-only configuration never executes disabled
retention.

The collector entrypoint supplies these runners only when the optional central
storage.maintenance_limits_path setting names an explicit operating-limits file
(QT_STORAGE_MAINTENANCE_LIMITS_PATH). Default configuration leaves the connection
absent. The file contains resource limits only; placement and enablement remain
in the saved Storage policy. Invalid configured files fail startup instead of
silently selecting fallback budgets. Both runners receive the same database,
archive root and shutdown callback used by the existing loop.

The configured worker must run in the verified PostgreSQL storage namespace
with qualified resource limits and PostgreSQL 15 tools. The runtime image
provides PostgreSQL 15 utilities, but the ordinary server collector mounts and
permissions are not yet qualified for this layout and cannot substitute
similar-looking filesystem paths. This is local implementation and disposable
validation, not activation of backups or storage policy on a server.

With explicit storage-maintenance limits, the same lifecycle service binds
canonical payload archival to the saved Storage recent-days window and movement
switch. Legacy canonical per-type hot windows do not override that saved window.
The existing deployment execution gates still apply. Archive/reclaim transactions
recheck the policy under the storage-management lock, so a pause or revision
change after planning prevents mutation under stale authority. This connection
does not change raw-object expiry rules or add a timer.

### Retained delivery in isolation

The dedicated worker reads its fixed delivery scope once after database
readiness and before worker registration. An ordinary enrollment, a
source-only session or a layout without delivery receipts gives no
retained authority. An explicit retained handoff keeps the existing output
commitments. This path is qualified only in isolation. Production activation
remains withheld under [ADR 0086](../decisions/0086-manage-l2-by-session-position.md).

A reviewed retained declaration must match the original immutable
successor contract and its closed predecessor. Check the reviewed
session and lease against the terminal event, definition generation,
source, series and delivery inputs. The original successor generation
must still match. A missing receipt table for a declared stream, a
changed binding or an unsupported delivery contract blocks startup. A later
collector pause changes its control generation and leaves the existing
delivery promise intact. Current leases do not select the pending owner.

A retained request and its terminal transaction require dedicated
maintenance ownership, a shared archive group and saved movement enabled.
A busy storage journal refuses the attempt. The collector cannot establish
a separate worker's deployment or execution settings. Before handoff,
confirm its compatible build, enabled lifecycle and canonical execution,
registered storage and adequate headroom.
After handoff, restart it in its normal protected window to pick up the
committed definition. An already running worker keeps its old scope.
A restart never issues a release. The worker resolves the actual pending session
on every turn. With a retained scope, only that supervisor thread can
enter `run_once`, even at startup. Maintenance begins the visit.

After a committed page acknowledgement, verification or hidden staging
step, one retained decision may run before the next fresh canonical plan.
Raw maintenance must have released its exclusive lock or deferred at
entry with `lifecycle_busy` and zero actions. A reader can prevent expiry
while still allowing shared source checks. The deferral stays visible
and earns no turn itself. The same rule applies during the idle interval.
No archive transaction stays open. Require another ordinary step available
and enough remaining visit time for the turn, a full plan and one full
statement. Each turn uses one statement budget. The visit clock keeps
running. A stop request or handoff to a fresh whole-day visit skips
the opportunity. The retry order stays intact.

A deferred or failed canonical action prevents further retained turns
inside this visit. The same applies to an identity cleanup statement
timeout (`57014`) except during the candidate read before writer locks.
That read can time out scanning an already emptied day. Cleanup yields
for the visit after any [permitted retry](GENERALIZED_FACT_DATA_PLANE.md).
A later committed page can still earn its usual turn.
If the retry times out during locking, deletion or confirmation, the
turn stays blocked. If cleanup finds the lifecycle lock busy or receives
a lock refusal (`55P03`) without a prior timeout, only that attempt yields.
Cleanup keeps its next ordinary opportunity.

Failed raw or canonical work, an unavailable or disabled cold plan and
archive-write blockers preclude delivery during that interval. A clean
scan, a budget yield or day-level retirement limits can still leave room
for [retained book decisions](MARKET_STRUCTURE_DATA_PLANE.md). An
independently refused recovery remains visible without vetoing these
turns. Neither an old witness nor a successful visit is permission to
publish. Before each automatic turn, require the same saved revision and
hash, enabled movement, writable target, reserve and current publication
headroom. Release that admission transaction before taking source locks.

The same thread handles one decision per definition in rotation, outside
the maintenance transactions. The rotation continues across visits and
into the wait after configured follow-ups. Only during this wait, a full
round without progress pauses polling for up to one second. When the
next visit falls due, finish the in-flight turn and return to maintenance
before taking another. Shutdown interrupts owned SQL and requests
cancellation at checkpoints.

A busy archive day or storage journal leaves the owner eligible for its
next turn. Other errors degrade the worker and defer that definition to
the next visit. Discovery always reopens the committed binding and receipt.
The cursor affects fairness only. A restart needs no queue recovery.
The heartbeat identifies an active `retained_delivery` turn separately
from ordinary retention. Acquisition leases and spool acknowledgement
remain independent. A long indivisible action or follow-up can still
delay delivery. Qualify aggregate throughput and lag before activation.

### Live working files and finished archives

The continuous runtime and bounded stream-capture path can keep live spool and
raw and book-checkpoint encoding scratch on SSD while publishing immutable
objects to HDD.
MARKET_STRUCTURE_WORKING_ROOT selects the existing live working directory;
QT_MARKET_DATA_WORKING_EXPECTED_UUID identifies its filesystem. Archive root and
identity remain MARKET_STRUCTURE_STORAGE_ROOT and QT_MARKET_DATA_EXPECTED_UUID.
These filesystem settings remain owned by core.storage_mounts, alongside the
existing archive mount configuration; they are not additional portal placement
controls.

Without an explicit working root, spool/scratch paths and archive admission
retain their existing behavior. In dedicated archive mode, an explicit working
root requires its own UUID. Startup checks both mounts; spool creation and reads
(including crash-tail repair) enforce the working boundary. A missing/wrong mount
never creates a fallback directory. Raw and book-checkpoint publication admit staging on the
configured working filesystem or the archive filesystem; a failed working-mount
check cannot fall back to archive admission. Canonical historical staging and
existing raw compaction placement remain unchanged.

For a preserving cutover, retain the old working-root path and move/verify only
the intended archived objects before changing the archive root. Existing spool
paths and raw record identities remain valid. Private file ownership must also
be qualified across API, initializer and collector processes; the root separation
does not itself establish production permissions or authorize a server change.


The opt-in storage collector-drain fixture additionally crosses the explicit
v1-to-v2 database/archive switch with retained trade WAL, both before and after
canonical commit with a lost acknowledgement. Recovery retains the SSD spool
root and uses the HDD object root, then accepts a new frame through candidate
v2 ingestion. This fixture checks preservation and idempotent recovery, not host
switch authorization or recovery compatibility for every projection. See
[ADR0073](../decisions/0073-prepare-storage-migrations-with-live-collection.md).


### Explicit maintenance process ownership

For the preserving SSD/HDD transition, `storage.maintenance_owner=dedicated`
omits the storage supervisor from the collector. The internal database-owned
`storage_maintenance` worker hosts that same supervisor, runners and cancellation
path. Collection retains its original private SSD owner and publishes an explicit
external-maintenance context instead of a second maintenance schedule. Storage
reads the dedicated worker heartbeat through its existing status projection;
collector health excludes maintenance-role heartbeats. The default composition
and provider/stream shutdown contracts are unchanged. See
[Storage Management](../persistence/STORAGE_MANAGEMENT.md#database-owned-maintenance-composition)
for the ownership requirements and unfinished deployment/recovery qualification.

## Explicit source storage preparation interlock

The existing backend, collector and initializer entrypoints accept the internal
operator input `QT_STORAGE_SOURCE_FENCE_ROOT` for the current co-located archive
and working directory. They acquire a nonblocking shared Linux directory lock
before publishing or spawning work and keep it until process exit. Backend
children inherit the same open descriptor, so an orphan cannot silently release
the source interlock when its supervisor exits. The guarded backend also uses
the existing database-readiness check before spawning children.

An operator can acquire the exclusive side only after admitted source publishers
retire. A missing, aliased, split or changed root and an exclusive hold refuse
startup. This does not create a marker, change permissions, move data, migrate
schema, or authorize a switch. Without the explicit input, ordinary startup is
unchanged. This cooperative boundary must be combined with exact source-image,
fleet, mount and database admission; arbitrary external processes and Docker
bot containers are not covered by this process descriptor.

This backport preserves the deployed research revision and v1 storage layout.
Its activation requires a separately qualified preserving release; no production
recipe, collector state or storage data is changed by adding the code. See
[ADR0074](../decisions/0074-retain-source-writer-interlock-during-storage-preparation.md).


The existing release script also refuses every mutating action when a storage
hold, preparation, request, worker or final marker exists, including a corrupt
file, expired/canceled receipt, directory or dangling symlink. Process death or
loss of the deployment flock cannot erase this durable refusal. Read-only
release status reports the hold without printing private receipt contents.
This reuses the migration branch's existing refusal; it does not introduce a
new state file, parse a receipt into authority, or enable the new storage layout.

## Prospective managed L2 sessions

[ADR 0086](../decisions/0086-manage-l2-by-session-position.md) preserves
all existing deliveries until the reviewer resolves every live commitment
for the selected stream. The base fleet manifest still declares L2, best
quotes, depth and market response. Neither enrollment nor a normal restart
authorizes a change.

The internal supervisor method `request_book_handoff` accepts one externally
approved `BookDeliveryRelease`. Supply the review reference, base manifest
hash, exact definition, control and lease generations, current session,
source series and three output IDs. Specify `delivery="retained"` to keep
all four series. The existing source-only declaration still requires
explicit resolution of every released commitment. Reconcile every
consuming workflow before supplying this input. A reference identifies the review.
The method cannot authenticate it or decide whether delivery may stop.
No QT CLI, environment flag, default or public request endpoint issues it.
Missing, additional or mismatched output declarations block the transition.

Both delivery modes check the global, fleet and stream safety latches
before queuing a request. Each fresh managed session, including a successor
after restart, checks again at commit. A short, nonwaiting share lock on
the safety state table covers even a scope with no prior row. An overlapping
latch write can defer the handoff. An active applicable halt rolls back the
entire transition. The existing owner can still drain its captured spool.

Before queuing either request, check the live subscription under the
current lease, active cold authority and placement of the segment directory
and certificates. Retained requests also require decision receipts and all
six series on one instrument, including trades and one-second flow.
Terminal handoff checks the final predecessor evidence and current ownership. A stale session cannot consume the request.
At the next spooled frame, only the selected task closes its transport.
It retains the lease through the old feature writes, terminal acknowledgement
and queue drain. A pause, changed owner, unconfirmed terminal boundary or
pending spool prevents handoff. Under the existing cold authority,
`handoff_closed_book` applies the reviewed `output_series`, advances
the selected definition's generation, records the reviewed release in
the session contract and replaces the lease in one transaction. The runtime
consumes the returned claim directly. The new connection starts with no
valid book. Record the coverage gap until a fresh valid snapshot. The
existing acknowledged resync path treats a fallback heartbeat position
as transport progress only.

### Submitting one reviewed release to the running owner

Use retained delivery for every unresolved consumer. A source-only release
requires a prior decision covering all three future outputs on this exact
definition. Keep every earlier delivery, frozen version and historical key.
Current book validity, raw capture and source certification continue in
both modes. Only retained sessions create recurring feature obligations.
A calculated feature cannot stand in for a promised publication.

The dedicated-maintenance deployment uses one local input for both modes. The existing collector checks one exact name under
`/run` on its scheduled turns while a legacy book task is running. No directory
scan or extra database poll runs. The continuous tasks and safety supervisor
keep their own loops. A fresh process ignores all previous names.

After [ADR 0086](../decisions/0086-manage-l2-by-session-position.md) qualification
and separate operational approval, pin the running collector container, image
and reviewed predecessor. Its active lease must have a recorded live
subscription. A recovery owner can replay the same session under a reused
lease number and still cannot accept a handoff. Take `worker_id` and `challenge` from its current
`book_request_ready`. The challenge distinguishes process lifetimes. Anyone
who can read logs can see it. Access to publish as container root under the
protected directory is the authorization boundary.

Both requests name `worker_id`, `challenge`, the attested `source_revision`
and `source_tree_hash`, and `release`. Supply every field of
[`BookDeliveryRelease`](../../../src/market_data/stream_enrollment.py)
inside `release`, including an explicit `delivery` and the three output IDs.

* For `retained`, include `trade_series_id` and `flow_1s_series_id` at the
  top level. All six series must match.
* For `source_only`, omit those two top-level fields. Extra fields or
  missing delivery fail closed. The committed session keeps its existing
  source-only serialization, which omits the delivery field. Compare the
  entire stored declaration before reporting success.

Serialize as `json.dumps(data, sort_keys=True, separators=(",", ":"))`
plus one LF. Pin the SHA-256 of these exact bytes as `reviewed_sha256`
during approval, independently of the file used for submission.

With the reviewed file and full container ID, an authorized operator can
publish atomically as UID 0 with primary GID 1000. This requires no added
capabilities, shared host directory or ownership change.

```sh
docker exec -i --user 0:1000 "$collector_id" sh -eu -c '
    case "$1" in *[!0-9a-f]*) exit 2 ;; esac
    test "${#1}" -eq 32
    target=/run/qt-retained-$1.json
    staging=$(mktemp /run/.qt-retained.XXXXXXXX)
    trap "rm -f -- $staging" EXIT
    dd bs=4097 count=1 iflag=fullblock status=none > "$staging"
    test -s "$staging"
    test "$(wc -c < "$staging")" -le 4096
    digest=$(sha256sum "$staging")
    test "${digest%% *}" = "$2"
    chmod 0440 "$staging"
    mv -nT "$staging" "$target"
    test ! -e "$staging"
' sh "$challenge" "$reviewed_sha256" < "$reviewed_json"
```

A request must stay unchanged through submission within the 30-second worker
liveness window from its last write. A busy scheduled job can delay that read.
A refusal consumes the name. Review the reason before submitting fresh bytes
under a new challenge. Match the digest in `book_request_queued` to the
reviewed file. Only the terminal database transaction transfers authority.
A confirmed matching declaration observed on the active task produces
`book_request_committed` and allows another independently reviewed request.
For retained delivery, confirm the dedicated worker settings before
submission. After a verified binding, restart that worker in its protected
window to pick up the new retained scope. A source-only binding adds no
retained scope. Once the final legacy task leaves, file checks stop.

Remove the inert input as container root after the result. If the outcome
is unclear, keep further requests on hold. Inspect the durable binding,
predecessor completion, coverage through a fresh valid snapshot and any promised
output progress. An unresolved queued transition stays blocked in
that process. Neither deleting the file nor restarting can undo a binding.

### Duties after the session boundary

Pair materialization resolves the registered one-second BBO inputs, futures
basis and derivative-state outputs, and the exact spot mapping already known
at the decision time. It can reuse historical BBO after release. It never
asks the provider to provision a symbol, changes a stream definition or
fills an absent BBO. Missing or conflicting bindings stop the request.
Only the requested derived facts can be published.

Keep explicit pair setup separate and offline. Serialize it with enrollment
and collector controls. It is a multi-step provisioning operation for new or
stopped, unowned ordinary pairs. It refuses partial configurations, aliases
and supervised definitions before writing either side. Its preflight does
not lock out another administrator.

Keep the old feature series keys for historical tape replay. Reapplying
the same base enrollment preserves the release. Restart recovers the
bound spool and follows only the managed predecessor. Once bound, even
an empty session requires a compatible release for rollback. After a
retained handoff, a build that rejects retained contracts cannot resume
the collector or the dedicated worker. Keep a compatible build available.

For either managed mode, acknowledge the spool only after the exact
segment, operational state, decision record and completion commit.
Feature publication runs separately under the dedicated owner. Ordinary
ordered arrivals use bounded in-memory duplicate evidence. After commit,
ambiguous earlier deliveries can reopen the corresponding original raw
evidence. A restart may replay the committed prefix. Reject a changed retry
or any attempt to reinterpret an already bound session.

When restoring a managed spool or closing an interrupted session, renew
the existing recovery lease at completed replay spans when the heartbeat
is due. Replay still checks the exact prefix and restores the reducer.
It can discard intermediate states used only for research. A stalled
read gets no independent renewal. Expiry or ownership loss blocks the
old worker from acknowledging the spool or recording an interruption.
