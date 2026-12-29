---
component: collector-operations-control-plane
subsystem: data
layer: service
doc_type: architecture
status: active
tags:
  - market-data
  - collectors
  - operations
  - lifecycle
  - diagnostics
  - audit
  - frontend
code_paths:
  - src/market_data/collector_operations.py
  - portal/backend/db/market_data_models.py
  - portal/backend/service/market/collector_operations_service.py
  - portal/backend/service/market/collector_definition_enrollment_service.py
  - portal/backend/service/storage/repos/collector_operations.py
  - portal/backend/service/market/collector_service.py
  - portal/backend/service/market/collector_supervisor.py
  - portal/backend/service/market/continuous_stream_collector.py
  - portal/backend/workers/market_data_collector.py
  - portal/backend/controller/market_data.py
  - cli/main.py
  - cli/mcp_server.py
  - portal/frontend/src/features/collectors
  - portal/frontend/src/v2
---
# Collector Operations Control Plane

## Boundary

```text
Frontend V2 / qt / MCP
  -> canonical Collector API
  -> CollectorOperationsService
  -> scheduled worker or continuous supervisor
  -> provider adapters
  -> canonical Facts and operational evidence
```

The service operates registered collectors. It does not register adapters,
schemas, sources, subjects, credentials, or definitions. Those remain code and
reviewed-pack concerns. Definition enrollment is a separate confirmed admin
boundary; it can add a provider product only through executable adapters and
contracts already registered by the deployed release.

Persistence alone does not make a definition operational. The registry admits
only definitions whose provider, adapter, configuration schema, Fact schemas,
and runtime kind are recognized by the deployed code. Durable rows outside
that registry are reported as `unregistered_definition_count` and omitted from
fleet health rather than being mistaken for failed collectors. This keeps
historical evidence visible without giving old test or retired definitions new
runtime authority.

## Identity and configuration

A canonical collector identity contains:

- stable definition ID and kind (`scheduled_fact` or `continuous_stream`);
- provider/venue and registered adapter;
- canonical Fact schema IDs;
- canonical instrument/subject identities;
- cadence or stream trigger semantics;
- read-only reviewed configuration and capability catalog.

The per-kind definition table remains configuration authority. `enabled` means
the reviewed definition is configured. Operator desired state is a distinct,
typed field and may be `running`, `stopped`, or `paused`. The worker requires
both configuration and desired intent.

No lifecycle frontend request accepts provider URLs, product IDs, schedules,
retry policies, credentials, schema IDs, adapter IDs, or arbitrary
configuration. The separate product-enrollment API accepts a bounded provider,
venue, product identity, registered collector-type list, poll interval, actor,
reason, request ID, and exact confirmation. Its provider pack validates live
metadata and constructs typed definitions from reviewed templates; it does not
accept adapter IDs, schema IDs, channels, URLs, or raw runtime JSON.

## Operational snapshot

`market.collector_operational_snapshot.v1` contains one bounded row per
definition:

```text
identity
configured_state + desired_state + actual_state + state_reason
worker identity + heartbeat + uptime
last acquisition attempt + provider success + accepted Fact
throughput + accepted/noop/rejected observations
freshness + provider/QT delay
retry + gap + error + restart + recovery
registered capabilities and safe actions
```

The backend derives the row from one consistent database observation. Metrics
carry their window and observed time. A missing component is `unknown` or
`unavailable`, never zero or healthy. Each row also exposes a presentation
projection: `operational_state`, `health_status`, `needs_attention`, and a
stable `attention_reason`.

The full fleet response remains available for exact tools and diagnostics. The
Frontend V2 fleet uses `market.collector_provider_summary.v1`: one compact
provider rollup with state counts, health, throughput, running-stream
freshness, schema counts, and a bounded list of actionable exceptions. Its SSE
endpoint evaluates periodically but emits only when the material summary
changes. Collector rows are fetched in bounded pages only for the expanded
provider or the explicit all-collector search.

Recent-Fact inspection selects latest active revisions and its bounded result
from permanent canonical headers, then loads the same public payload documents
through the shared verified hot/cold reader. Moving a Fact to the archive tier
does not remove it from inspection or change its ordering. Missing or corrupt
archived evidence fails explicitly; it is not reported as an empty result.

## Lifecycle and health projection

Operational state and health are separate backend-owned dimensions.

Operational state is `DISABLED`, `STOPPING`, `STOPPED`, `PAUSED`, or
`RUNNING`. It represents configuration, operator intent, and whether active
ownership is still draining. Health is meaningful only for `RUNNING`
collectors and is `HEALTHY`, `DELAYED`, `FAILED`, or `UNKNOWN`.
Non-running collectors report `NOT_APPLICABLE`; their age must not be rendered
as continuously worsening freshness.

The detailed `actual_state` and `state_reason` remain diagnostic evidence for
startup, retry, recovery, and degradation. They do not replace the simpler
operational state/health projection. Frontends and clients render the backend
projection and must not infer replacement semantics from heartbeat, freshness,
or a single metric.

## Telemetry and events

Scheduled attempts already preserve stage timings and insertion/noop evidence.
Continuous streams preserve raw archive ranges, mappings, session events,
coverage, quality, and Facts. The operations projector normalizes those sources;
it does not copy them into a competing event ledger.

Continuous health keeps transport liveness separate from canonical Fact flow.
The latest archived non-subscription provider frame, including an enrolled
heartbeat, establishes provider activity and drives the running-stream freshness
projection. `last_accepted_fact_at` and Fact throughput remain separate
persistence evidence. A valid quiet stream therefore stays healthy when its
provider heartbeat is current even if its primary domain channel has emitted no
new canonical Fact. The freshness threshold accounts for the reviewed segment
rotation policy so asynchronous archive finalization does not create a false
delay.

For a trade stream, the latest revision for the archived frame's exact
definition, session, connection epoch, product and channel supplies the coverage
status and its knowledge time. Invalid coverage makes an otherwise healthy feed
`RUNNING` / `DEGRADED` / `DELAYED` with reason `trade_coverage_invalid`.
Provider freshness and individual accepted trades remain independent. Missing
or mismatched evidence leaves coverage unknown. Open or closed coverage alone
cannot establish readiness for a particular flow bucket. Inspect the gap and
quality evidence without triggering an automatic reconnect.

Scheduled health uses the same separation. A successful provider attempt is
fresh provider activity even when canonical persistence reports a content-hash
no-op for an unchanged observation. `last_provider_success_at` therefore drives
the scheduled liveness projection, while `last_accepted_fact_at`, observation
time, insertion/noop evidence, and Fact throughput remain independent
persistence evidence. No-op deduplication must not turn a healthy low-change
source into a delayed collector.

The common recent-activity contract maps evidence to stable event kinds such as
`fact_accepted`, `provider_succeeded`, `retry_scheduled`, `provider_failed`,
`gap_opened`, `gap_recovered`, `ownership_acquired`, `restart`, `pause`, and
`resume`. Each normalized event retains its authoritative evidence reference.

The event and gap catalogs resolve the requested operational definition directly
and query only its bounded evidence sources. They do not build fleet/detail
projections or hydrate recent Facts before returning history. Unknown or
unregistered definitions still fail with the same collector-not-found contract;
source normalization, ordering, and output limits are unchanged.

Recent Facts use an acceptance-time index and a per-series limited query, then
merge those candidates for the global limit. A candidate is admitted only when
no newer revision exists, including invalidated revisions. Selecting a limit
before that check would incorrectly resurrect invalidated observations.
Superseded/invalidated-heavy histories may require scanning beyond the displayed
count; this is not a hard bound on all visited rows. Only the selected Facts are
hydrated through the existing hot/cold reader.

Clean schemas include `ix_market_fact_series_accepted` on
`(series_id, accepted_at, market_commit_seq)`. Existing stores must apply
`scripts/db/manual_add_fact_series_accepted_index_v1.sql` outside a transaction
before deployment. Startup rejects a missing, invalid, partial, or differently
ordered index instead of repairing it at runtime.

Fleet Fact telemetry uses the existing per-series observation and acceptance
indexes to seek the latest active timestamps separately, and scans only the
five-minute acceptance suffix for throughput. Generic hot reads share one SQL statement. The collector
merges storage tiers under the existing lifecycle snapshot. Counts remain counts of active revisions (including earlier active
revisions of a corrected or later-invalidated observation), not a latest-state
Fact count. A series with only invalidations retains null timestamps and zero
counts; a series with no revisions remains absent. Backfills keep their distinct
observation and acceptance clocks. This avoids routine full-history aggregation;
an invalidation-only history can still require scanning to prove no active row.

For managed L2, the same historical directory stores first and last
acceptance times for each nonempty segment. The directory's partial
`ix_book_segment_series_accepted` index keeps these seeks independent of
observation time, receive order and commit order. The existing membership
vector counts accepted events in fully covered segments. A window crossing
a segment reads that segment once for both cutoffs. Control-only segments
contribute no events. Detail merges actual events by acceptance time and
commit sequence with the legacy candidates, using one shared read budget.
A budget failure must never be reported as zero throughput.

Enrolled L2 projections expect the declared source and its three one-second
outputs until the recorded release. Registration reports a missing or
inconsistent declaration. Retained historical series IDs still support
replay and do not imply a current delivery. Provider activity and book
validity remain distinct from Fact throughput.

Operation results are separate immutable audit records. They never replace
runtime attempts, session events, gaps, or Facts.

## Diagnostics

Each diagnostic check has:

- boundary and stable code;
- `pass`, `warning`, `fail`, or `unknown` status;
- readable summary;
- bounded structured evidence and authoritative references;
- optional typed provider extension.

The result names the highest-confidence failing boundary and safe recommended
actions. A recommendation is advisory. Only an explicit, confirmed action
request may mutate state or acquire data.

Examples:

| Evidence | Boundary | Recommendation |
| --- | --- | --- |
| desired running, expired worker heartbeat | worker | inspect worker, then restart the worker service |
| scheduled failure in provider-request stage with retry available | provider | no action or health probe |
| continuous finalizer missing a required series mapping | canonicalization | stop collector and deploy reviewed definition fix |
| schema rejection with current worker/ownership | schema | inspect rejected observation; do not restart-loop |
| stale accepted Fact after provider successes | persistence/freshness | inspect canonical persistence |
| active safety latch | ownership/safety | inspect provider/storage and acknowledge only after correction |

## Safe actions

| Action | Semantics |
| --- | --- |
| `start` | Move a configured stopped collector to desired running |
| `stop` | Withdraw desired work and allow an owner to drain |
| `restart` | Advance the control generation; drain and reacquire without redefining the collector |
| `pause` | Withdraw work while retaining an explicit paused intent |
| `resume` | Move an explicitly paused collector to desired running |
| `health_probe` | Re-evaluate bounded health evidence; no Fact acquisition |
| `diagnose` | Return the canonical structured diagnostic |
| `recover` | Invoke only a registered bounded recovery capability with explicit limits and confirmation |

State/action validation is strict and idempotent by request ID. A configured
disabled or invalid definition exposes no start/recovery action. A safety latch
blocks start/resume/restart until the separate acknowledgement contract is
satisfied.

Failed preconditions are audited too. An unknown collector, missing disruptive
confirmation, invalid registration, or unsupported action appends a failed
operation result with the unchanged prior/resulting state. Replaying the same
request ID returns the original result and does not advance control generation
or append a second audit row.

## API shape

The canonical surface is organized by collector identity:

- full fleet snapshot and change-only stream for exact tooling;
- compact provider-summary snapshot and material-change stream;
- bounded provider pages and a bounded all-collector search;
- exact collector detail;
- bounded facts, gaps, retries/errors, events, operations, and schemas;
- diagnostics and health probe;
- one action route with a closed action enum and typed bounded parameters;
- one aggregate market-data-plane snapshot.

Definition installation and bounded provider acquisition remain separate admin
or acquisition routes. `qt data collector-definitions enroll-product` is the
operator path for another product supported by a deployed pack. No frontend
adapter imports these routes.

The same surface is available through `qt data collectors ...` and
`qt mcp serve`. MCP reads use `quanttrad://market-data/...` resources. MCP
mutations are planned by default and require `apply=true`, `confirm=true`, a
request ID, actor context, and reason before delegating to the canonical `qt`
command.

## Frontend V2

The collector console provides:

- a provider-first fleet summary with explicit state counts and separate health;
- lazy, paginated collector rows for one expanded provider at a time;
- an all-collector search as a secondary precise inspection view;
- an exact detail view for runtime, acquisition, data quality, event history,
  canonical Facts, diagnostics, and operation audit;
- state-relevant primary actions, with probe, restart, and diagnostics in the
  overflow surface;
- backend aggregate metrics without frontend-only health calculations.

Structured payloads and raw evidence are available in an Advanced/Raw section.
Provider-specific diagnostic extensions may have a bounded typed renderer, but
provider identity never selects generic lifecycle or actions.

The operator route is **Operations -> Market**. It does not subscribe to every
collector. One provider-summary stream communicates material fleet changes;
details refresh only while the selected page is visible. At 200 or more
collectors, the default workload therefore remains proportional to the number
of providers and the one bounded page the operator opens.

The detail view keeps routine evidence out of the primary control surface,
shows only actions valid for the current state, and keeps runtime, activity,
Facts, data quality, diagnostics, configuration, and operation history behind
one collector identity.

## Operational migration

The control columns and immutable operation table are introduced by an
out-of-band migration while collector writers are stopped. The migration maps
existing configured intent once, removes superseded mutable runtime-mode data,
and validates that no active claim or stream lease exists. Runtime has no
missing-column fallback.

See [ADR 0064](../decisions/0064-use-one-code-owned-collector-operations-contract.md)
and the [discovery report](../../engineering/collector-operations-discovery.md).
Operator commands, action guards, and failure procedures are documented in the
[collector operations guide](../../guides/collector-operations.md).


Storage maintenance may publish role `market_storage_maintenance` through the
existing worker-state table. Collector fleet selection excludes that role before
choosing an alive worker or continuous-runtime snapshot: maintenance liveness
cannot make a missing collector healthy. Storage consumes that role separately
through its existing maintenance outcome/freshness contract; no new collection
state or operator action is introduced.
