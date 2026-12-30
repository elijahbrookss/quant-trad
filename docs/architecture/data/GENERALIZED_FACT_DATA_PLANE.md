---
component: generalized-fact-data-plane
subsystem: data
layer: boundary
doc_type: architecture
status: active
tags:
  - market-data
  - canonical-facts
  - typed-payloads
  - schema-registry
  - provider-neutral
  - known-at
  - provenance
  - datasets
  - replay
  - migration
code_paths:
  - portal/backend/service/storage/repos/book_segment_retention.py
  - portal/backend/service/storage/repos/book_segments.py
  - scripts/db/manual_migration_book_segments_v1.py
  - src/market_data/book_segments.py
  - src/market_data/contracts.py
  - src/market_data/canonical.py
  - src/market_data/canonical_storage.py
  - src/market_data/cold_history.py
  - src/market_data/fact_archive.py
  - src/market_data/history_read_cache.py
  - src/market_data/archive.py
  - src/market_data/archive_verification.py
  - src/market_data/book_archive.py
  - src/market_data/order_book.py
  - src/market_data/canonical_adapters.py
  - src/market_data/fact_registry.py
  - src/market_data/store.py
  - src/data_providers
  - portal/backend/db/market_data_models.py
  - portal/backend/db/market_storage_models.py
  - portal/backend/db/fact_storage_schema.py
  - portal/backend/db/session.py
  - portal/backend/service/market
  - portal/backend/service/market/canonical_retention.py
  - portal/backend/service/market/backtest_dataset_service.py
  - portal/backend/service/research
  - portal/backend/service/storage/repos/market_data.py
  - portal/backend/service/storage/repos/candles.py
  - portal/backend/service/storage/repos/collector_operations.py
  - portal/backend/service/storage/repos/normalization.py
  - portal/backend/service/storage/repos/fact_storage.py
  - portal/backend/service/storage/repos/fact_book_prefix.py
  - portal/backend/service/storage/repos/fact_book_admission.py
  - portal/backend/service/storage/repos/fact_derived_admission.py
  - portal/backend/service/storage/repos/fact_derivative_admission.py
  - portal/backend/service/storage/repos/fact_flow_admission.py
  - portal/backend/service/storage/repos/fact_flow_feature_admission.py
  - portal/backend/service/storage/repos/fact_response_admission.py
  - portal/backend/service/storage/repos/fact_normalization_admission.py
  - portal/backend/service/storage/repos/fact_dependencies.py
  - portal/backend/service/storage/repos/fact_archival.py
  - tests/test_market_data/test_fact_seal_timeout_db.py
  - portal/backend/service/storage/repos/fact_handoff.py
  - portal/backend/service/storage/repos/fact_lineage.py
  - portal/backend/service/storage/repos/fact_references.py
  - portal/backend/service/storage/repos/fact_reclamation.py
  - portal/backend/service/storage/repos/fact_retention.py
  - portal/backend/service/storage/repos/query_diagnostic.py
  - portal/backend/service/storage/repos/market_lifecycle.py
  - portal/backend/service/storage/repos/market_structure.py
  - portal/backend/controller/market_data.py
  - cli/main.py
  - cli/mcp_server.py
  - scripts/db
  - scripts/reporting/canonical_storage_query_diagnostic.py
  - tests/test_market_data
---
# Generalized Fact Data Plane

## Frozen commit visibility

New freezes pin each series' visible committed high-water mark inside the existing
repeatable snapshot. The Dataset-wide sequence remains an upper bound and
informational clock, not the individual series selection boundary. Canonical
ingestion already holds the per-series transaction lock before allocating Fact
sequences; later commits on that series therefore cannot appear below its frozen
high-water mark. This avoids a global ingestion fence or a per-Fact membership
table. Direct SQL that bypasses canonical ingestion is not an admitted writer.

The source summary records `commit_selection=per_series_committed.v1`, which
distinguishes the new frozen identity from older selection guarantees without
rewriting existing Datasets. Existing frozen manifests and hashes are preserved;
validation still fails if their actual rows disagree. A new freeze is required
for stronger selection guarantees. Disposable barrier tests exercise a delayed
insert and correction while another series commits a larger sequence.

Storage evolution follows [ADR 0078](../decisions/0078-evolve-research-within-existing-data-boundaries.md)
and [Storage Management](../persistence/STORAGE_MANAGEMENT.md#storage-capacity-and-workload-admission).
They require justified historical scope, compatible reads and bounded migration
interruptions while preserving the current research architecture. Operational
admission remains separate from this design guidance.

## Status

ADR 0063 is accepted and this is the active contract. The schema registry,
canonical envelope, append-only `market.fact_versions` store, causal selector,
Dataset freeze, and frozen read binding own every active market Fact family.
The 17 superseded family version tables are absent after the hard cutover; no
runtime dual write, fallback read, or compatibility flag remains.

Level 2 validity intervals, reconstruction state, raw archives, checkpoints,
acquisition coverage, and gap evidence remain typed operational evidence around
canonical Facts. They are not alternate Fact stores. The migration discovery
report is now a historical pre-cutover inventory.

## Boundary

```text
external provider or deterministic derivation
  -> provider/source-specific acquisition and decoding
  -> CanonicalFact[RegisteredPayload]
  -> append-only canonical Fact storage
  -> Dataset planning and freeze
  -> provider-disabled replay
  -> Indicator / Check / research consumer
```

Provider identity is provenance after canonicalization. It is not a payload
decoder, storage router, or research semantic below the Fact boundary.

## Canonical Envelope

Every durable Fact version carries the following normalized fields:

| Field | Meaning |
| --- | --- |
| `fact_version_id` | stable immutable revision identity |
| `series_id` | canonical subject, fact type, contract version, timeframe, and dimensions |
| `observation_key` | schema-owned provider-neutral observation identity within the series |
| `revision` | positive append-only revision for that observation |
| `market_commit_seq` | shared accepted-order watermark |
| `fact_type` | canonical semantic family, matching the series |
| `payload_schema_id` | exact immutable payload interpretation |
| `observation_time` | schema-declared event/effective/sample/interval identity clock |
| `observation_time_method` | how that clock was established |
| `source_published_at` | optional source publication clock |
| `received_at` | optional QT receipt clock |
| `accepted_at` | QT persistence acceptance clock |
| `known_at` | causal availability clock |
| `known_at_method` | how causal availability was established |
| `source_id` | canonical source/provenance identity |
| `ingestion_run_id` | optional acquisition/derivation run identity |
| external event keys | optional provider object/group/component identities |
| `state` | active or explicit invalidation revision |
| `payload` | strict schema-registered atomic value |
| provenance/quality | versioned evidence documents and hashes |
| hashes | payload, material, provenance, quality, and causal row identity |

Envelope fields are not duplicated inside new payload schemas. Historical
schema codecs may read retained source fields during migration, but canonical
serialization emits one owner for every clock and identity.

## Payload Registry

The code and database share an immutable registry. Each row contains at least:

- payload schema ID and fact type;
- strict field contract and contract hash;
- observation identity/time rules;
- unit and dimension rules;
- exactness and canonical encoding rules;
- invalidation and dataset eligibility;
- material/row hash algorithm versions;
- typed codec ID;
- query-field declarations and required index/projection identities.

The immutable in-memory payload schema defensively copies its field sequence to
an immutable tuple and reuses its computed contract hash. `contract` still
returns an independent document. This avoids rebuilding the same schema for
every decoded Fact; it introduces no persisted cache or new registry. Fact
payload, provenance, quality and row hashes remain freshly evaluated. Existing
contract bytes, schema IDs, archive formats and frozen evidence are unchanged.
This optimization is locally implemented; deployment and production performance
qualification are separate.

Registration fails when the code-owned contract hash differs from PostgreSQL.
A write fails before persistence for an unknown schema, missing/unknown field,
wrong JSON kind, invalid decimal/timestamp representation, domain violation,
non-deterministic encoding, series mismatch, or causal-clock violation.

Payload JSONB is bounded by that registry. It is not a general metadata bag.
Provider-specific or operational detail belongs in versioned provenance.
Array fields are also schema-owned: their item object declares exact required,
nullable, enum, numeric-domain, and additional-property rules. Python and
PostgreSQL validate the same nested contract before accepting a Fact.

## Initial Payload Schemas

The migration must register the real retained families, including:

| Schema | Shape | Notes |
| --- | --- | --- |
| `candle.ohlcv.v1` | structured OHLCV interval | preserves retained float evidence and v1 hashes |
| `derivatives.open_interest.v1` | scalar quantity | preserves retained float evidence |
| `derivatives.open_interest.v2` | exact scalar quantity plus raw value/unit | registered for sources that preserve exact provider text; not fabricated from v1 floats |
| `derivatives.funding_rate.v1` | rate, funding time, interval, unit | preserves retained float evidence |
| `derivatives.funding_rate.v2` | exact rate/raw rate, funding time, interval, unit | registered for sources that preserve exact provider text; not fabricated from v1 floats |
| `market.reference_price.v1` | exact scalar/reference unit | migrates current Chainlink rows |
| `market.trade.v1` | structured trade | retains provider delivery/source position evidence |
| `market.trade_flow.v1` | structured causal aggregate | retains coverage and completeness evidence |
| `market.l2_book.v1` | atomic snapshot/update with strict ordered price-level entries | operational and not directly dataset-eligible; full state remains reconstructable from typed entries and raw archive evidence |
| `market.bbo.v1` | atomic best-bid/offer state | retains book validity, state hash, exact quantities, and input fingerprint |
| `market.depth_band.v1` | one fixed-band depth observation | retains exact bid/ask depth, notional, imbalance, and book evidence |
| `market.trade_flow_feature.v1` | derived flow/CVD feature | retains the aggregate witness and exact flow measures |
| `market.futures_spot_basis.v1` | paired futures/spot state | retains exact mids, staleness, basis, and source witnesses |
| `market.derivative_state.v1` | OI/funding state | keeps nullable source samples and causal commit watermarks explicit |
| `market.market_response.v1` | structured flow/liquidity response | keeps direction, depth, replenishment, impact, and ordered source evidence atomic |
| `market.normalized_feature.v1` | typed scalar/invalid feature | retains spec and input evidence |
| `asset.reserve_state.v1` | atomic reserve report | exact reserve quantity, reserve asset/unit, and report identity; attestation time remains the envelope observation time |

`asset.reserve_state.v1` is the first production structured-provider contract.
It intentionally models only fields established by the selected feed. It does
not add liability, NAV, collateralization, or supply fields that the source does
not publish. Those meanings require separate schema versions backed by current
provider evidence.

## Queryability

Every Fact is addressable by series, observation time/key, revision, known-at,
commit sequence, source, schema, and state through relational columns and
B-tree indexes. Hot material witnesses and lifecycle holds also need the
provenance GIN index. QT reads the payload from the selected rows and uses
specific expression indexes for numeric and funding queries. Generic JSON
containment on the payload has no fast lookup guarantee. Bound any such
inspection by day and series.

New partitions inherit the parent's indexes. An existing layout may still
include `ix_market_fact_payload_gin`. Startup accepts either layout and never
changes it. Retiring this optional index requires a separately reviewed
operator change after all readers, writers, maintenance and the rollback
release accept its absence. Preserve the provenance index and every key,
check and trigger. Older binaries that require the optional index cannot
restart against the smaller layout until the index is rebuilt and verified.

Two lineage lookups are explicit hot paths rather than generic JSON
inspection. Exact material witnesses use the `(series_id, material_hash)`
index. Derived trade-flow source validation uses `(series_id, source_id)` and
compares the indexed minimum and maximum source per upstream trade series; an
empty source set or unequal endpoints still fails loud. This preserves the
single-source contract without rescanning every historical trade for every
new aggregate bucket.

Schema declarations identify hot payload fields. Exact decimals use canonical
strings and receive numeric expression indexes where range/filter operations
are supported. Timestamp fields receive timestamp expression indexes when they
drive window queries. Large repeated payload children use typed child tables
with a parent Fact/hash foreign key.

A payload schema is incomplete until its intended query plan is declared and
tested. Consumers do not issue arbitrary provider-shaped JSON queries.

## Determinism And Hashes

Canonical encoding sorts object keys, normalizes timestamps to UTC, normalizes
exact decimals without exponent ambiguity, forbids non-finite numbers, and
preserves schema-owned list ordering. The payload contract hash participates in
new fact identity.

The schema owns material and row hashing. Migrated historical schemas retain
their v1 algorithms exactly so existing datasets remain reproducible. New
schemas use the generalized Fact hash contract. Hash behavior never changes
in-place.

Frozen datasets pin schema ID and contract hash alongside the existing series,
range, watermark, material, provenance, quality, source, archive, and gap
evidence. Provider-disabled replay validates the registry contract before
decoding payloads.

When a Check needs causal structured history, the frozen series identity covers
every canonical revision below the watermark, not only the latest active row
per observation. Corrections and invalidations participate in the frozen row
count, canonical material/provenance hashes, source counts, and transitive raw
archive references. The hashed source summary records
`record_selection=all_canonical_revisions.v1`. A dedicated Dataset-bound reader
loads that exact revision history; ordinary latest-state readers retain their
existing projection. Datasets created before this marker are re-frozen before
they can supply causal structured history. Book-derived archive lookup binds
the complete `(definition_id, session_id, connection_epoch, receive_ordinal)`
position; a reused ordinal after reconnect cannot be satisfied by an object
from an earlier connection epoch.

## Canonical Storage Placement

The storage-tier layout keeps the immutable revision envelope and all global
identity constraints in `market.fact_versions`. The three bulky JSON documents
(`payload`, `provenance`, `quality`) live in `market.fact_hot_payloads`, partitioned
by a database-owned UTC `storage_day`. Placement is not a market clock and never
participates in Fact identity, revision, known-at selection, or frozen hashes.
Fresh ingestion uses the database's current day; the offline cutover places old
rows by their unchanged acceptance day. Backfilled observations are not
immediately expired because their observation time happens to be old.

One transaction writes both envelope and payload. An always-on insert guard
checks copied identity fields and holds a SHARE lock on the open partition's
lifecycle row through commit. A deferred always-on constraint trigger rejects
an envelope without its payload. Sealing therefore waits for in-flight writes,
and later writes cannot enter a sealed partition. Immutable triggers protect
both relations from row updates/deletes. Provisioning creates only new empty
daily tables; it never changes existing columns or performs a runtime backfill.

`market.fact_rows` is the guarded logical projection used by remaining direct
hot SQL readers, not a second Fact store or legacy fallback. A demanded payload
absent from hot storage raises `canonical_fact_cold_read_required` rather than
dropping the Fact or returning null. Core canonical readers select envelopes
with nullable hot documents and hydrate absent documents through the immutable
cold-page catalog. The catalog's indexed fields must match its hashed descriptor;
exactly one verified/reclaimed page must cover each requested revision. Every
page is fully checked before use and every selected envelope/source field must
equal its archived copy. Missing, corrupt, overlapping, or inconsistent evidence
fails loud. Hot-only reads do not open or create the archive root. Indexed
metadata/dedupe/watermark queries stay on the permanent envelope.

Canonical hydration can use an explicitly enabled disposable SSD copy cache.
`QT_HISTORY_READ_CACHE_BYTES=0` keeps the original reader. A positive budget
requires `QT_HISTORY_READ_CACHE_MIN_FREE_BYTES`, an explicit working root/UUID,
and an operator-prepared private `history-read-cache` directory (runtime owner,
mode 0700) beneath that SSD root. Runtime never creates or repairs that root.
The cache is not an archive, SQL table, backup dependency or source of Dataset
identity; lifecycle/recovery verification always bypasses it.

Copies are named by immutable object SHA-256. The canonical codec verifies the
whole chosen copy, schema, contents and requested envelopes exactly as on HDD.
A corrupt SSD checksum is logged and the original HDD object is read normally;
corrupt source data still fails. A cache hit does not attest HDD source health.

Within one selected-ID read or identity stream, the existing repository and
canonical codec retain at most one decoded archive page across SQL batches.
Reuse requires the same complete manifest and page limits. Every batch still
checks the current chosen file checksum, current catalog/schema evidence and
selected envelopes; only repeated Parquet/JSON decoding is avoided. A changed
page evicts the retained page before decoding its replacement. Defensive copies
isolate mutable consumer payloads, and completion, early exit and cancellation
release the retained page. Separate reads do not share this memory. This is one
bounded page in addition to normal working data, not an RSS ceiling or a new
persisted cache. Lifecycle and recovery verification do not opt into reuse.

Canonical COPY publication applies the same bounded evidence only within one
page operation. The staging readback decodes and validates the page once;
published-object and outer page readbacks still hash their currently selected
files before reusing defensive decoded rows. Source rows must then equal those
verified decoded rows exactly. Completion, cancellation and failure clear the
page in `finally`. Partition verification and final reclamation do not consume
this evidence and continue to perform their independent fresh-byte proofs.

The shared filesystem implementation bounds cache bytes (including allocation
rounding), entries (8,192), fill time (30 seconds) and per-operation fill bytes.
It prunes inactive copies by last use, with a 14-day inactivity expiry and earlier
quota/headroom eviction. These clocks are independent of Fact placement age.

A directory flock serializes fills and accounting across processes; active
readers hold shared file locks, so eviction can skip them. Contention, oversized
objects or exhausted fill budget bypass caching explicitly instead of queuing
another fill. Publication uses a checksummed partial and atomic rename. Under
exclusive directory ownership, abandoned partials can be removed; archive/spool
paths, aliases, hardlinks and unexpected files are never cleanup candidates.
Disabling the cache restores direct reads and leaves durable data untouched.

New fills take the existing storage-management transaction lock in a fresh
READ COMMITTED session. They respect saved SSD identity, policy reserve and
reserved/auxiliary claims plus the explicit minimum-free floor. Each bounded
copy step checks ownership, free space and execution cancellation. Cache hits
do not allocate a new copy or hold a storage-management transaction. Lost
admission aborts copying; failed optional-cache admission remains observable.

Archive reads report application-level source/cache read bytes, cache write
bytes, hits/misses/fills/evictions/bypasses through existing execution metrics.
These byte counts include verification/repeated reads, not physical disk reads
through the OS cache. Research separately bounds archive-read and cache-write
bytes using its configured input-byte ceiling. Read timing is nested inside
hydration, and fill timing includes its source read; do not sum nested timings.
An object cache does not cache SQL headers/indexes or research computation.

Mixed pages can include spec-bound normalized features that were not selected by
the caller. Before decoding, the reader reloads every such page schema from the
immutable normalization spec and checks its identity/hash, repository-built
contract, and stored schema contract. Process-local registration is not sufficient
proof. Lookups use at most 1,000 specs per query and are read-only; a missing or
changed definition fails even if it was previously cached in that process.

Candle pages and overlapping chart windows select immutable IDs in SQL before
hydrating the selected payloads. Identity lookups deduplicate overlaps and use
at most 1,000 IDs per query. Candle availability summaries stream batches of
1,000 selected IDs and verify payload availability rather than treating an
unreadable cold object as healthy inventory. This bounds the working batch, not
the total bytes read for a long summary window. Cold summaries may cost more I/O
than hot-only SQL aggregation; measure that on the intended window before
increasing scan frequency.

Collector recent-Fact inspection applies its existing latest/active selection,
ordering, and maximum 500-row limit to permanent headers before hydrating the
same public payload/provenance/quality fields. Normalization source admission
and latest-output conflict checks, book-state source checks, recovery rollup
folds, replay reconciliation, and trade-flow status use the shared reader too.
They no longer demand hot-only payloads from the guarded SQL view.

`stream_rows_by_ids` keeps the caller's SQL identity order and hydrates batches
of 128 IDs by default (configurable within 1..1,000). Its context closes the
server cursor on completion, early match, and failure. A batch bounds selected
IDs, not total scan work or a strict byte-memory ceiling. Multi-query spec
inspection, archive status, and replay reconciliation acquire the lifecycle
fence before establishing their repeatable snapshot. Replay inspects retained
canonical events; it does not introduce another book reconstruction engine.

Keyed hot legacy-material witnesses first use JSON containment against the
existing provenance GIN index, followed by the exact key/value predicate and
normal payload verification. An unsuccessful fast lookup retains the original
numeric/other legacy predicate and verified cold lookup; an absent index match
does not establish missing source evidence. This removes repeated whole-series
JSON inspection from common typed-feature admission without adding an index,
changing source scope, or trusting an archive alias alone.

Material-alias indexes are candidate locators, not evidence: the reader verifies
the selected archived row and its actual source witness before admission. The
existing generic object-valued legacy witness predicate still applies. If no
indexed candidate exists, an explicitly logged cold scan checks older,
unindexed provenance keys. Retired normalization-spec quarantine likewise
checks exact hot/cold provenance references before declaring a legacy spec
unreferenced; an external-event name alone is not such a reference. Missing or
corrupt pages fail these operations, rather than silently dropping evidence.

Performance follow-up: these cold scans bound payload batches but not elapsed
time, total I/O, or the replay result's required ID list. A page can be verified
again in later batches. Broad trade-flow status windows, missing-witness probes,
and legacy-spec reference audits need representative measurements and explicit
caller windows before frequent unattended use. A complete alias catalog or
verified page reuse is a future optimization, not permission to omit checks.

`test_cold_consumers_db.py` exercises collector inspection after physical
reclamation and other consumers against verified cold-reader fixtures. Those
fixtures prove read compatibility, not admission of L2/normalized dependency
graphs for destructive retention. The executor's supported-family gate remains
unchanged until those separate dependency proofs are complete.

Hydration never selects revisions. The SQL selector owns time, source, watermark,
revision, and invalidation constraints. Candle interval-close filtering is
applied to hydrated documents before choosing the latest eligible revision, so
a late correction cannot hide an earlier causal candle. Canonical BBO/depth
freeze lineage reuses the already decoded revisions and resolves source
positions in batches of at most 10,000; it does not reread hot-only provenance.
Object/query batching does not bound a complete in-memory frozen history: large
campaigns still need bounded dataset windows. Remaining direct SQL consumers
must be converted before destructive retention is enabled.

### Snapshot And Binding Failure Modes

Freeze acquires the shared lifecycle fence under autocommit, then establishes a
repeatable snapshot on the same connection. The fence is held through manifest
and pin commit and released on success or failure. Taking a blocking advisory
lock inside REPEATABLE READ is unsafe: PostgreSQL can establish the snapshot
before the wait, leaving it older than completed archive/reclaim work. Failed
or interrupted lock ownership cannot return a locked connection to the pool.
The concurrency regression also keeps the exclusive test connection checked out
across commits: committing an ordinary Session can return its connection to the
pool while a session advisory lock remains held, allowing a reader to borrow
that same connection and bypass the intended test wait.

Canonical numeric v2 schemas also use their schema-level history selection,
not the legacy family selector. Previously, the funding/OI family path could
select only latest state while labeling its v2 manifest
`all_canonical_revisions.v1`. New freezes bind every revision, including
invalidations. An older incorrectly bound numeric artifact is not repaired by
rewriting source Facts; normal frozen hash/count admission must reject it and
the dataset must be re-frozen. Valid existing bindings and their source clocks
are unchanged by storage movement.

`market.fact_retention_partitions` owns mutable open/sealed/verified/reclaimed
progress. The immutable `fact_archive_manifests`, `fact_archive_series`, and
`fact_archive_dependencies` relations provide ordered page descriptors, series
bounds, and raw/checkpoint holds for the executor. Their presence alone is not
proof of completeness or permission to delete. Payload partitions can eventually
be removed to return their table/index/TOAST allocation to PostgreSQL's
filesystem; ordinary row deletion does not provide that guarantee. The permanent
revision index and raw-mapping catalog continue to grow and must remain visible
in pressure/budget reporting. This design does not promise a hard cap on all
PostgreSQL bytes.

### Canonical Retention Planning

Only the executor's exact per-day header/hot sealing counts receive the
[scoped sealing-count allowance](../persistence/STORAGE_MANAGEMENT.md#canonical-archive-stage-attribution).
The owner recalculates the remaining run budget for each count and restores
ordinary limits before later statements; exact equality, writer fencing,
rollback and immutable custody remain required.

Storage totals include all dated header relations and their indexes/TOAST,
including headers whose hot payloads have already been reclaimed. The global
identity registry and its indexes are reported separately as
`global_identity_bytes`; they are neither hot payloads nor reclaimable header
bytes. Header inventory uses the same partition-count budget independently of
the hot inventory and fails rather than reporting a partial total. These
relation totals are components of `database_bytes`, not additional bytes to
add to the whole database size. They do not replace filesystem or backup
capacity accounting. The series/day lookup directory is separately reported as
`series_day_directory_bytes` and grows with series/day combinations.

`market_data_lifecycle.canonical_retention` is the typed policy for generalized
hot payloads. The default hot window is 30 complete UTC placement days, with
exact `hot_days_by_fact_type` overrides. A daily partition waits for the longest
window of **every** family present. A late correction starts its own hot lifetime
from `storage_day`, not its older observation or known-at clock. A day must be
strictly older than database-today minus its window; the current and pre-created
next day are never eligible. These are reviewable defaults, not production
retention activation.

The existing `qt data market-structure lifecycle-plan` and dry `lifecycle-run`
responses include `canonical_retention`. Its next-phase candidates distinguish
seal, page publication, page verification, whole-partition verification, and
physical reclamation. Persisted page/receipt progress selects the next phase;
file presence alone does not. Unproven dependency families block the entire day.
Older verifier receipts select `restart_verification`, not reclamation: the
executor withdraws the old admission and resumes current verification. All eligibility is metadata-only and
`requires_execution_recheck`: it does not replace fresh bytes, complete lineage,
pin checks, mount admission, or the final physical-relation gate.

In the authoritative cold layout, the planner admits physical reclamation only
for the oldest remaining dated header and only after legacy headers are gone.
The header registry is read independently of the candidate cursor; a newer
day can still archive and verify. If a queued retirement points beyond the
oldest header, the executor defers it without counting a failed attempt and
replans once from the older day, within the original run deadline. The
reclaimer still checks ordering under its write fence.

Planning reads a PostgreSQL read-only transaction and filesystem metadata. It
does not create directories, publish/read archive objects, seal progress, acquire
the lifecycle mutation fence, or delete data. Database UTC time owns the cutoff.
Missing/wrong/read-only mounts appear as explicit blockers. Canonical metadata
planning runs outside the raw lifecycle's exclusive fence, including on an
explicit raw execution run; raw planning/execution retains its existing fence.

The complete hot-partition inventory defaults to a 4,096-partition limit, while
family/progress inspection defaults to 16 candidate days per response. Inventory
overflow fails rather than reporting partial storage totals. Continue candidate
inspection with `--canonical-after-storage-day` using `next_after_storage_day`;
`candidate_scan_complete` describes that scan, not an evidence verification.
Physical hot-byte totals still cover every hot partition on every page. SQL
statements default to 5 seconds, reduced by the remaining 15-second checked
inventory budget. These bound query work, not connection checkout, filesystem
system calls, or a hard wall-clock completion guarantee. Distinct-family scans
still need production-scale measurements; timeouts fail instead of guessing.

Optional `hot_payload_budget_bytes` and `archive_filesystem_budget_bytes` default
to null until reviewed against actual capacity. The former measures attached
payload table/index/TOAST allocation only. The latter measures **all used bytes
on the archive filesystem**, not just QT objects. `archive_min_free_bytes`
defaults to 1 GiB. The plan separately reports whole-database bytes, permanent
canonical-header bytes, and raw-mapping bytes: reclaiming payloads is not a cap
on PostgreSQL, WAL, or the NVMe filesystem. The independently provisioned
filesystem alerts remain necessary.

Hot pressure prioritizes already-verified, window-eligible reclamation within
the inspected candidate page. HDD budget/reserve pressure blocks new publication
but need not prevent reclamation of a fully verified copy already there. A bad
mount blocks both. If safe work cannot restore headroom, the output requests
operator review/capacity; pressure never shortens windows, skips evidence, deletes
unarchived data, changes collection policy, or treats pin release as permission
to break cold lineage. Candidate byte estimates are explicitly metadata-only.

The executor is wired through the same lifecycle API, CLI and supervisor. Plans
report `execution_available: true` separately from `execution_enabled`. The
canonical `execution_enabled` flag defaults false, independently of the existing
outer lifecycle flag: existing raw-retention enablement must not activate this
new path. Complete transitive dependency admission and the production rollout
checks remain required before activation.

### Bounded Canonical Execution

`CanonicalFactRetentionExecutor` invokes the existing archive and reclamation
owners **after** the raw lifecycle exclusive-lock context exits. It does not
upgrade that lock or invent a second archive/deletion implementation. Manual
mutation requires `lifecycle-run --execute`, the outer lifecycle execution flag,
and the canonical execution flag. The supervisor uses those same policy gates.
With either mutation gate off, canonical work remains read-only or disabled.

Every iteration reads fresh candidate/progress metadata and performs at most
one next-phase action. Defaults are four iterations and a 60-second cooperative
run budget. Empty/blocked candidate-page scans consume an iteration too. A
fresh per-partition guard, under the owner's row lock, repeats database-time
cutoffs, **all** family windows/admission, and writable filesystem/headroom
checks; a previously returned plan cannot authorize a write. The final physical
reclaimer independently repeats its exact-relation, pin and current-byte gates.

The staging repository can retain one prepared sealed page while successive
steps commit book/trade prefix certificates. Its key includes the day and seal,
expected count, committed page cursor, page limits and verifier version. Each
call still locks the partition and rechecks policy; publication resolves and
checks raw/checkpoint dependencies again. A changed cursor or limit, failed
transaction, cancellation or publication discards the buffer. The scheduled
executor owns this repository only for its current bounded run, so a restart or
next run resumes from PostgreSQL and reads the source again. This removes
repeated hydration without another persisted cache, altered archive format or
larger step/time budgets. Release qualification must exercise commit failure,
concurrent publication, changed admission and resource limits in a disposable
database. Reduced repeated queries alone do not prove sustainable reclamation
throughput on a deployed host.

The default page bounds are 10,000 rows and 64 MiB logical bytes, with a
128 MiB encoded-file ceiling. Publication requires reserve for both the encoder
file and atomic object-store temporary (256 MiB at defaults), in addition to
the configured free-space reserve. The plan reports insufficient publication
headroom before attempting the operation. Byte budgets are admission targets,
not filesystem quotas: concurrent collectors/other programs can consume space.
An out-of-space operation must fail without acknowledging a partial object.

Each deep-dependency/final-verification operation defaults to 4 GiB of hashed
objects, 10,000 distinct objects, and 1,000 canonical pages; existing raw decoder
row/logical-byte/group bounds still apply. These are per-operation limits, not
a claim that decoding, encoding, and repeated verification use a single byte
counter. The iteration limit bounds their repetition. All execution fields have
typed `QT_MARKET_DATA_LIFECYCLE_CANONICAL_*` environment bindings. Lowering limits
below existing page sizes fails explicitly; it does not partially verify pages.

Archive SQL defaults to a 5-second statement timeout, capped by the remaining
run budget when starting a step. Reclamation retains its stricter 1-second SQL
and 10-second exclusive-handoff bounds. Deadline/stop checks run between phases,
decoded raw records, canonical envelopes, catalog pages and checksum blocks.
The supervisor supplies its stop request, allowing an in-flight transaction to
roll back before acknowledgement/drop commit. This is cooperative cancellation:
connection checkout, kernel I/O, codec calls and commit/fsync are not hard
wall-clock interrupt guarantees. An interrupted unacknowledged publication is
reused safely on retry; acknowledged pages/receipts survive worker restarts.

The identity-reference transition admits one validated restrictive payload
reference to the globally unique ID or to its existing (ID, storage day)
pair. Every attached child must inherit the active parent and keep its
checks enabled. A separately prepared child constraint cannot replace that
evidence. The paired key lets PostgreSQL exclude unrelated hot days during
identity cleanup. No writer, reader or startup code switches constraints.
Bootstrap retains the current ID-only shape during this compatibility
window. Once every deployment and supported restore path has completed
the separately approved transition and reversal is no longer required,
retire ID-only admission and update the clean model together.

The one-time operator in `scripts/db/canonical_cold_payload_reference.py`
pins the database and attached child identifiers. Add and validate one
future reference in separate transactions. A failed scan restarts only
that child. Keep the parent compatible with new daily attachments during
validation. An abandoned standalone child constraint can be removed while
its original reference is still enforced. At the switch, require an exact
inventory match and reuse every validated child before replacing the old
parent in one transaction. A committed reversal uses the same sequence
in the opposite direction. Remove this operator with the compatibility
window.

For a retired recurring day, the same worker clears redundant SQL identities
in short transactions. Before excluding writers it takes the first remaining
ID on the oldest unfinished day and reads one aligned range of positions
on that ID’s cold page. Already cleared IDs leave holes. The seed must match
and the range cannot cross a page boundary. Each transaction then rechecks
the retirement receipt and absence of the header, reads the same range
afresh under the lock and matches each selected ID, day, position, series,
revision and observation key digest. Any mismatch rolls back the batch.
A nonempty batch commits before the worker looks for the next ID. When
the next selection finds no ID, the worker confirms absence again under
both locks before recording completion. If that check times out, the
worker retries on a later visit. Earlier deletions stay committed even
when the day has no receipt yet. No cursor is needed. PostgreSQL can reuse
freed identity space.
Measure dropped partition blocks separately from identity cleanup.

The executor starts with one identity. A full batch committed in under
100 ms can double the next target up to 1,024. A confirmed statement timeout
halves it, down to one, and normally ends cleanup for this visit.
One exception applies when the target is already one and the candidate
query times out before either writer lock. The next visit may have to
read the same cold index pages again. With at least two seconds left in
both the four-second turn and the run, try once more immediately in a
fresh transaction. This repeats selection and every applicable check.
End cleanup for the visit regardless of the result. A timeout during
deletion or locked confirmation never gets this retry.
An external cancellation propagates. A lock refusal
yields to other work. Each turn stops at day completion, 32 commits, 10,000
rows, or the first commit after four seconds, within the usual run budget.
The one-second per-statement limit remains in force.

The worker retains only in-process **scheduling hints**, never an executable
plan. It revisits a partially processed day and advances beyond a failed/busy
day or fully blocked candidate page so later days are not starved. A failed or
busy day enters a queue bounded by `max_candidate_partitions`. For ordinary
retries, the earliest cooldown expiry wins one bounded run, with storage
day breaking ties. The usual cooldown lasts `max_run_seconds`. Rescheduling
an ordinary retry puts it behind retries already due, even if a failure,
lock refusal or unfinished step consumed the entire run. The
`whole_day_ready` paragraph below explains when committed progress on
the oldest due day can take priority.

By default, a successful nonterminal retry keeps a follow-through hint for that
partition and cools for another `max_run_seconds` interval before its next
priority run. Unrelated eligible days continue during every cooling interval,
while the recovered partition cannot disappear behind a later cursor after a
single page. The automatic follow-through hint clears only when a fresh exact
plan shows the partition has gone or the partition reaches
`partition_reclaimed`/`already_reclaimed`; an explicit manual-cursor run keeps
its prior semantics and can clear the hint after successful nonterminal work.
An automatic fresh scan that yields unfinished work at a step/time budget also
retains a follow-through hint, including a safely cancelled first page with no
acknowledgement yet. A new progress hint starts with zero failed attempts. The
scan advances past represented yielded days so later days can be discovered;
the hint's next attempt still replans from committed PostgreSQL state. A genuine
failure/busy hint keeps its reason, original age and failure count rather than
being replaced by a progress hint. If the existing bounded queue cannot represent
a yielded day, the scan stays before that day. Stop requests and explicit manual
cursors retain their prior resume behavior.

After an automatic cold `partition_reclaimed` commit, the worker checks
the earliest later queued day. If its only blocker was retirement order
and it has zero counted attempts, the hint can join the next ordinary
visit behind retries already due. An already due hint keeps its place.
The queue may omit days, so a fresh plan still determines which day can
retire. Mixed blockers and previous failures keep their cooldowns.
Neither a manual run nor `already_reclaimed` advances a later hint.

The automatic cold worker may find a different collector holding the
lifecycle fence three seconds after the first refusal. Within one prepared
handoff it can make up to three nonblocking advisory probes. Only an exact
false result permits another attempt. Before each three-second pause it
checks that the original handoff and run budgets cover the pause and a
full statement, then rolls back the empty probe transaction and returns
the connection. The second pause requires an explicit run clock. After
each pause the worker rechecks cancellation and remaining statement time,
then restores the transaction-local timeout on the next probe. Success
ends the retry loop immediately. Authority, files, catalogs and holds are
still rechecked under the exclusive fence. No witness crosses visits.
Other locks, uncertain results, errors and manual operations get no
extra probes.

A cold day whose first counted refusal occurs at final handoff can retry
on the next ordinary automatic visit. This applies only to the exclusive
lifecycle fence or a PostgreSQL `55P03` on the handoff's explicit `SHARE` or
`ACCESS EXCLUSIVE` table locks with `NOWAIT` in the market schema. Placement
guards keep the full cooldown. The worker rolls back and schedules the day
behind retries already due. The next visit repeats fresh admission and
verification. A second refusal, even on a different lock, waits the full
`max_run_seconds`. Manual cursors, pressure, statement timeouts, earlier
lock conflicts and errors keep their existing behavior.

A visit can finish its fresh scan while the only remaining day is waiting
for its next priority turn. In the cold layout, when no retry was selected,
the worker can use that idle time for one automatic follow-through day with
committed progress. It chooses the earliest scheduled turn and replans from
the preceding day within the same execution budget. Busy or failed attempts
and first-page timeouts without progress still wait. Follow-through hints
remain volatile and share `max_candidate_partitions`, so discovery fairness
is bounded by the admitted queue capacity.
Every retry starts from a fresh plan, and a changed blocker delays rather than
bypasses admission. The run result and supervisor snapshot expose retry age,
failure-attempt count, reason and next-eligibility delay.

When a time or step limit interrupts automatic cold publication after a
`page_acknowledged` commit and the day still has rows to publish, the worker
can offer that day one more visit before cooling. Its existing queue entry
takes the time of the first acknowledgement that visit. Earlier due entries
stay ahead. Outstanding failures, refusals or blockers suppress this offer.
A follow-through visit cannot renew the offer, even after another commit.
This gives adjacent pages a chance to reuse raw and checkpoint data without
changing discovery limits, preserving a database snapshot or extending a run.
The next visit still replans and gives identity cleanup its normal turn.

Only the oldest remaining header day can retire. If an automatic cold
visit verifies a page on that day and yields at its step or time limit,
the worker makes the day eligible again at visit end. Its `page_verified`
hint follows retries already due and gives identity cleanup its normal turn.
Each renewal requires another committed receipt. This can delay discovery
of younger days while the finite verification queue advances. Other days
keep their ordinary cooldown, and an outstanding verification turn suppresses
the extra publication visit. A fresh blocker, failure or lock refusal keeps
its own delay, even if identity cleanup wraps the scan back to that day
in the same visit. No checks or snapshots carry over with the hint.

The automatic cold worker ends a visit on the last successful page
verification or last hidden locator admission. Its existing bounded queue
marks that committed step `whole_day_ready`. Only the oldest day due at
visit start can take priority for a final page, hidden locator admission
or book segment publication. Otherwise the earliest retry time wins, with
storage day breaking ties. This keeps a chain of later days finishing
pages from delaying an already due handoff. When selected, a whole-day
hint gets a fresh plan and the first step before optional identity cleanup.
Planning, fresh checks and handoff still share the ordinary limits.
Failed and blocked days retain their cooldowns. The hint grants no
authority and cannot make an oversized day fit.

A process restart loses these hints deliberately and restarts the bounded scan
from its oldest committed PostgreSQL progress, so it cannot lose durable work or
leave an old failure hidden. Manual callers can still supply `lifecycle-run
--canonical-after-storage-day YYYY-MM-DD`; that explicit cursor is not replaced
by the automatic priority hint. Returned `next_after_storage_day` remains a scan
hint, while partition/page/verification records remain the sole resume and
deletion authority.

Run outcomes distinguish step/time bounds, stop requests, deferred conflicts,
blocked scans and failures. After a step's SQL cancellation (`57014`) rolls back,
the executor checks the current run deadline and stop request. An elapsed budget
or requested stop defers that day and retains its resume cursor. A SQL timeout
with budget remaining still fails; non-cancellation errors remain failures even
when the deadline has elapsed. This classification does not extend SQL limits or
acknowledge uncommitted pages. Genuine step failures log their storage day/action,
return an error outcome and make the lifecycle result degraded; `lifecycle-run`
prints that result and exits nonzero. Progress remains
in the existing storage tables; the raw `lifecycle-events` ledger does not claim
to contain canonical phase events. No new scheduling/persistence authority is
introduced, and no ingestion definition or enablement is changed.

### Canonical Archive Staging

`PostgresCanonicalFactArchiveRepository` seals only placement days older than
the database's current UTC day. Its lifecycle shared fence protects dependency
verification and hold creation against raw-object expiration; a per-day
transaction advisory lock excludes competing archive workers. Sealing waits
for payload writers, checks that all envelopes have attached hot payloads, and
records the source count and physical allocation.

Each staging call reads the next ordered source page after the last acknowledged
cursor. Both row count and a conservative SQL-side JSON byte allowance bound
transfer to Python; a first row outside the byte allowance fails explicitly and
never advances the cursor. The allowance counts PostgreSQL JSON bytes, reserves
ASCII escape expansion only for non-printable/non-ASCII characters, and allows
for the five clocks' fixed microsecond rendering. It no longer multiplies every
ASCII byte by six. The codec still enforces the same 64 MiB default logical-byte
limit; fuller pages do not enlarge the existing reader's budget or change the
archive format. Acknowledged pages keep their bytes and cursor boundaries when
the packing estimate changes, and subsequent publication resumes after them.
Exact canonical hashes are checked before dependency resolution. The publisher
also fits the complete causal source set before writing a new page. Causal window
selection expands optional series identities under the existing source-row bound,
then asks the code-owned physical-day directory for observation-range overlaps in
the same SQL statement as header selection. Inclusive endpoints, including a
zero-width inclusive range, are adapted to the directory reader's half-open
contract at PostgreSQL timestamp precision. The directory retains its sealed
legacy-day fallback and refuses excessive horizons; absent, incomplete or
incompatible directory infrastructure fails admission rather than reverting to
an unbounded header scan. Event time and known-at time never stand in for physical
placement. Every selected header is still rechecked against the individual root's
series, source, fact family, commit and known-at clocks before bounded hydration.

A typed source-byte preflight refusal halves the leading root-record prefix and
retries under the same deadline and cancellation checks. It never trims a root's
source revisions or advances past an unacknowledged root. A single root whose
complete sources exceed the limit fails explicitly. SQL, corruption, scope and
other admission errors propagate without a sizing retry. This changes only new
page boundaries: existing objects, row/read ceilings, verification rules and
schema remain unchanged. At most one prepared page survives between prefix steps.
Smaller pages can increase catalogue size and final-verification cost; the
existing page, object and byte ceilings still refuse excessive final work rather
than increasing automatically. Object count and cumulative bytes bound raw
dependency verification.
Publication, complete object read-back, and exact source-page verification
precede an atomic catalog commit. A crash after publication but before commit
leaves no acknowledged progress; retry reuses identical immutable bytes.

Catalog publication writes series, raw-dependency and canonical-dependency rows
in batches of at most 128, and material aliases in batches of at most 64, inside
that same transaction. Canonical dependency
identities and row hashes use parallel typed arrays through one `INSERT ...
SELECT FROM unnest(...)` per batch. PostgreSQL ordinality preserves association;
there is no conflict suppression or constraint bypass. The existing statement
deadline applies to every batch, and the run-budget/cancellation check runs
between batches and after the final statement. A stop, duplicate, foreign-key
failure or failed batch rolls back the manifest and every catalog row together.
Archive page size, file format and identity checks are unchanged.

Stage evidence records canonical-dependency row/batch totals, the slowest
successful batch, and the attempted row count and duration of a failed batch.
These measurements diagnose statement tails; they are not a new deadline or a
throughput claim.

Material aliases are ordered by `(fact_version_id, evidence_key)` and each
bounded batch is sent as parallel typed arrays through one
`INSERT ... SELECT FROM unnest(...)` statement. PostgreSQL ordinality preserves
the validated row association across those arrays. The page acknowledgement
records the exact alias-row and alias-statement counts plus the slowest successful
batch; a failed batch records its attempted rows and elapsed time. The 64-row alias
ceiling keeps cold index maintenance below the unchanged statement deadline.
Constraints, transaction atomicity, failure behavior and cancellation checks stay
the same.

Stage logs record the complete call and transaction commit plus the source
selection, payload validation, causal resolution, prefix preparation, dependency
proof, encoding/compression, staging fsync/hash, staging readback, object publish,
published-object readback, source-row verification, manifest and each catalog
write. Nested totals are identified by phase name and must not be summed as
independent wall time. Completed and failed phase outcomes use the same page/day
identity. These timings are observation only: they do not change deadlines,
cancellation, page admission, durable evidence or retry behavior.

`fact_archive_material_aliases` indexes legacy typed material hashes retained in
canonical provenance. Aliases are derived from verified page rows, not invented
identities. Typed lineage combines hot provenance lookup with the cold alias
index and verifies every claimed hash against the hydrated payload. Missing or
conflicting witnesses fail; an index entry alone cannot prove lineage. Derived
book traversal includes the connection epoch: a repeated receive ordinal in a
later connection cannot be satisfied by an earlier connection's archive.

### Resumable archive catalog generations

A canonical page no longer has to publish its two largest PostgreSQL catalogs in
the same transaction that acknowledges the manifest. The writer first creates a
hidden `fact_archive_preparations` generation. Exact raw/checkpoint holds are
attached in groups of at most 128 rows within that same transaction.
Only the creating transaction can see the new generation. It checks its
budget between groups and starts the first usable lease after all holds
are present, immediately before commit. A cancelled claim rolls back the
generation and every hold together. Once visible, an expired lease requires
a new fence even for the same owner. An expired batch cannot renew its lease.
Alias and canonical-source rows commit in bounded batches with immutable count, key-range and content-hash
receipts. A retry claims the same compatible generation after its lease expires,
increments the fence, and skips batches whose stored receipt matches exactly.
Stale owners cannot append, mark ready, activate or clean the generation.

The writer may commit up to four adjacent receipt batches in one database
transaction. This changes only the transaction boundary: every original batch
keeps its ordinal, row count, key range and content hash. The day lock, owner,
fence and live lease are checked before the group, the work budget is checked
between batches and the lease is refreshed as rows are staged. Cancellation or
failure rolls back the whole bounded group; retry resumes from the first absent
per-batch receipt. Readiness still recomputes every receipt and both full roots.

Readiness is a proof, not a row-count shortcut. The writer rereads both hidden
catalogs in canonical order, recomputes every batch receipt and both full content
roots, and requires the saved cardinalities and monotone key ranges. Prepared
rows remain invisible until one transaction inserts the ordinary manifest,
small series/dependency catalogs and one `fact_archive_active_generations`
pointer. There is no final copy of the large catalogs. Readers choose the hidden
catalogs only through that pointer; historical manifests without a pointer keep
using the legacy tables. Handoff records the exact pointer and refuses if it
changes between proof passes.

A later verifier rule may require a monotone catalog extension. It prepares a
new hidden generation after releasing the deep-proof transaction, then atomically
checks the owner fence, live lease, immutable manifest, old-membership subset,
unexpired holds and exact new verification receipt. Only that transaction moves
the active pointer, marks the old generation superseded, transfers new permanent
holds and binds the receipt to the new catalog commitment. Failure leaves the
old pointer authoritative; the ready replacement is resumed on the next pass.
Reverse pointer movement is deliberately unsupported.

Abandoned payload rows are removed only in bounded cleanup calls. The preparation
tombstone, binding, generation and failure history remain. Active and superseded
generations are retained as evidence. Cleanup cannot target a building, ready,
active or superseded generation and cannot cascade through an unbounded catalog.

The explicit generation migration rewrites no historical archive row. It must run
with backend and retention workers stopped, requires the complete old layout, and
places each hidden large catalog on the same effective heap/index/TOAST
tablespace as its legacy counterpart. Mixed placement or a partial layout
refuses. The migration also changes the cold-reader contract marker, so binaries
that do not understand active generations refuse startup instead of silently
reading incomplete legacy catalogs.

The migration itself creates an intentional rollback floor, before any
generation is activated: it changes the exact reader contract so an older binary
refuses the layout. An unfinished hidden generation can still be abandoned and
cleaned, but doing so does not restore older-binary compatibility. Rollback after
migration therefore requires a generation-aware reader build. Operators can stop
new archive work while retaining current readers and evidence, but there is no
reverse-generation switch or schema downgrade. Production migration and
activation therefore require a separate reviewed rollout, exact PostgreSQL
qualification and a retained compatible application image. The one readiness
scan still reads the full prepared catalogs once. No live throughput benefit is
claimed until a natural production partition completes. Compact commitments and
removal of existing authoritative rows or
indexes remain outside this change.

Raw/checkpoint retention status, dry-run planning, and execution include
`canonical_dependency_count`. Such holds cannot be released by user-pin release
or disappear when no frozen dataset currently references the data. Compacted
raw source objects with these holds also remain protected; this can increase
HDD retention compared with ordinary age-only expiration.

Staging deliberately leaves the partition `sealed`; exhausting its source is
not permission to drop it. This owner does not perform reclamation. A normalized
page requires the recursive input-window proof below and cannot be admitted with
an unresolved, empty dependency set. Reviewed activation remains separate.

### Sparse prefix lookup

Raw-prefix lookups first restrict manifests by each complete requested
`definition_id`/`session_id`/connection-epoch/ordinal-range tuple, then prove the
exact mapping against that same tuple. Independent scope arrays and the overall
minimum/maximum ordinal remain coarse filters only: they can include many
intervening objects when a request contains sparse endpoints. Both filters use
`EXISTS`, so overlapping witnesses do not multiply placements. Existing frozen
bindings, missing-position failures, byte verification, expiry checks and mapping
budgets remain unchanged; this query change creates no index or historical work.
A bounded production comparison using 14 sparse scopes and 610 current prefix
bindings timed out at 2 seconds with the prior shape; the paired-manifest shape
returned 14 mappings in 278 ms. The bindings were reconstructed from current
prefix metadata because the failure log truncated its list, so this is a
representative observation, not an exact replay or a throughput guarantee.

The prefix query materializes the paired manifest selection before joining its
mappings. PostgreSQL could otherwise flatten the semijoin and apply the exact
manifest filter after mapping expansion. A later 19-endpoint lookup exceeded the
five-second production statement limit with that flattened plan. Its bounded
metadata reconstruction selected 19 manifests (1,219 declared records), compared
with 352 manifests (22,281 records) before paired filtering; the materialized
candidate returned 19 mappings in 404 ms in one read-only diagnostic. This is
query-level evidence, not a whole-retention speedup or deployment receipt. The
native sparse-prefix test checks the executed manifest subplan as well as exact
references, overlapping witnesses and inaccessible intervening archive files.

### Exact Raw-Revision Evidence

Raw-object admission validates every physical row through one shared batch
reader. It retains the `RawStreamRecord` normalization, timestamp, source
position, frame checksum, reconstructed identity and strict-order rules, while
materializing complete Python records only at requested witness indexes. Schema,
compression, row-group, row-count, decoded-byte and cancellation bounds remain
authoritative for the complete object. The v1 content commitment is unchanged:
all frame hashes precede all raw IDs. Validated IDs therefore use a bounded
memory/disk spool written in batch chunks; the reader does not substitute an
order-independent hash or retain an unbounded identity array. Archive copying,
deep checking, and prefix preparation opt in with the repository-owned
temporary directory. Dataset/history reads retain their established reader
until that separate workload is qualified. Canonical lineage still checks
exact mappings, expected scope, manifest coverage, current object bytes,
expiration and unchanged-file evidence around either reader.

#### Hot Backlog And Reference Lifetime

Ordinary raw/checkpoint expiration reports `canonical_backlog_present` as well
as permanent `canonical_dependency_count`. An attached hot payload can still
need its raw source before any archive page or frozen dataset exists. Collector
session provenance, L2/BBO/depth source positions, and trade-flow coverage bind
session-scoped backlog protection; exact trade/L2 raw-ID mappings also cover
generic canonical imports without collector-session metadata. Book/coverage
scope deliberately protects earlier frames, not only the last source position.
These checks use the existing JSON-containment GIN indexes and do not decode
cold files. Coverage IDs are selected from the immutable target's definition/session
first; exact raw IDs are selected from its manifest. Materialized candidate sets
and lateral existence probes keep those small sets outside the hot-payload lookup.
This avoids a hot-table-first join that can scan every partition when no witness
exists. All coverage revisions remain eligible witnesses; duplicate interval IDs
do not alter the boolean hold. No new index, reference authority or historical
backfill is introduced. Planning lists `canonical_hot_backlog`; final expiry
repeats the check. User-pin release cannot remove either class of canonical protection.

Expiration planning skips the hot-backlog probe when an exact canonical edge or
immutable book-session hold has already made the target ineligible. The internal
candidate uses `canonical_backlog_present=null` to mean not inspected; it does
not claim that hot references are absent. Such a candidate remains blocked by
`canonical_archive_dependency`. An uninspected backlog without that hold fails
planning loudly. Unheld candidates, target-status inspection and final expiration
still perform the existing bounded witness checks. This avoids a measured
5-second timeout across hot partitions for an already protected archive without
changing retention authority, archive formats or historical data.

The indexed query shape is not a hard resource bound. The lifecycle repository
owns expiration-planning and final-target witness transactions with `SET LOCAL`
ceilings of 5 seconds per statement and 64 MiB of temporary files. Stricter caller
settings remain stricter; parallel query workers are disabled for these witnesses
because PostgreSQL's temporary-file limit applies per process. These are metadata
query safety ceilings, not a whole-cycle deadline or a throughput promise. Commit
or rollback removes the local settings before the connection returns to the pool.
The database role must already be allowed to set `temp_file_limit`; runtime does
not grant permissions or silently fall back. See PostgreSQL 15's
[resource limits](https://www.postgresql.org/docs/15/runtime-config-resource.html)
and [statement timeouts](https://www.postgresql.org/docs/15/runtime-config-client.html).

An identified statement-timeout or temporary-file-limit failure invalidates the
whole expiration plan. Dry planning fails loudly. An executing cycle records a
failed `archive_expiration_plan` in additive `planning_failures` and run outcomes,
preserves its sources, and may continue independent canonical archival after
releasing the raw lifecycle fence. The cycle remains `degraded`, never successful.
Manual cancellation, permission errors and unrelated database failures retain
their original meaning. Retrying requires a fresh witness; a failed plan confers
no deletion authority. No schema, policy format or recovery-data change is needed.

Expiration candidate discovery uses two additive metadata indexes declared by the
clean model: `ix_market_raw_archive_expiration_order` on raw manifests
`(last_received_at, id)`, and `ix_market_dataset_archive_ref_manifest` on Dataset
archive references `(raw_archive_manifest_id)`. The first supports ordered candidate
discovery; the second supports reverse pin counts without repeatedly walking the
Dataset-first primary key. They preserve the existing query, pins, correction
history, known-at meaning, frozen hashes and archive formats. They add ordinary
index storage and write cost; they do not convert historical facts.

For an existing deployment, apply
[`manual_add_archive_expiration_indexes_v1.sql`](../../../scripts/db/manual_add_archive_expiration_indexes_v1.sql)
using psql with `ON_ERROR_STOP=1`, outside a transaction, after checking ownership,
collector lag, disk/WAL/temp headroom and the research/deployment reservation.
The script creates the indexes concurrently and sequentially, with a 1-second lock
wait, 5-minute statement cap and 64-MiB maintenance-work-memory setting. These caps
are not admission or a total completion-time promise. It rejects an incompatible
existing name before either build and verifies both usable definitions afterward.
Cancellation may leave an invalid index; inspect its state and any active builder
before separately authorizing its removal/retry. A completed compatible first
index can remain if the second build fails. Code rollback can retain both indexes.

Clean bootstrap creates them. Ordinary startup on existing tables warns with the
operator-script path and does not build them. Their absence leaves the readers
compatible and the existing query limits in force; it does not grant expiration
or block unrelated research. Neither index makes sparse candidate discovery a
hard bounded scan. Verify actual planning latency, buffer/temp use and collector
impact after the operator step; a synthetic plan improvement is not a production
speedup or proof of sustainable retention.

The final check alone is insufficient. `archive_expiration_lock` holds an
`UPDATE` row lock on the exact immutable raw/checkpoint manifest through the
final status check, verified unlink, and recorded completion. It uses `NOWAIT`:
an in-flight reference writer defers expiry with a visible skipped/retry outcome.
The existing lifecycle fence still excludes competing expiry/compaction/pin
operations. No manifest is updated by this row-lock protocol.

The canonical writer binds declared direct raw references before publishing a
genuine new revision. `fact_references` resolves raw IDs, exact book positions,
and exact coverage revisions to acknowledged mappings, locks manifest rows in
deterministic order with `KEY SHARE`, then checks expiration in a **separate**
READ COMMITTED statement. If expiry completed while the writer waited, a new
reference cannot be published to deleted evidence. Each raw record needs a live
placement; a surviving compacted copy can satisfy it, but an unrelated live
object cannot. This catalog/lifetime check does not replace deep byte, mapping,
causal, or complete-chain verification during archive admission.

Trade-flow admission reuses the existing hot coverage hold after resolving the
exact requested immutable coverage revision. A hot flow for that interval already
prevents expiry of its session's raw objects; the reader's relation locks prevent
reclamation of the holder before this transaction commits. Admission checks the
opening and last raw-record mappings through the same manifest locks and fresh
expiry checks. It does not enumerate the entire growing connection history for
every new bucket. The existing request/mapping budget still applies to these
endpoints. A first or late import without a hot holder retains the full bounded
reference check, and an unknown coverage revision still fails. No new hold,
schema, archive format, evidence hash or semantic coverage rule is introduced.

The hot trade-flow and book hold lookups disable PostgreSQL JIT only while
executing their existence queries. Compiling the expressions for attached
payload partitions dominated these short indexed lookups. Restore the
caller's transaction-local setting before any prefix or mapping query.
A database error still requires rollback. The same relation locks protect
the holder through commit.

For a book reference, an existing immutable hot L2/BBO/depth row in the same
definition/session already protects the session's raw objects. The writer's
backlog lookup retains PostgreSQL relation locks until commit, preventing that
holder's partition from being dropped before its successor is published. This
keeps ordinary collection from rescanning an ever-growing connection prefix on
every update. A committed immutable book-prefix chunk is also a session lifetime
anchor after all hot holders leave. Its existence protects that definition/session's
raw objects and checkpoints, including trailing control frames and later
checkpoint publications not named by an earlier page's exact edges. Checkpoint
scope is resolved through its immutable `source_manifest_ids`; mutable stream
configuration is not ownership evidence. An anchor is never treated as a byte,
mapping-completeness, or reconstruction proof for the new row.

Without either a hot holder or that durable anchor, late book admission checks every ordinal
from one through the new position, locks all candidate placements, and rejects
a missing, ambiguous, expired or unfinished-expiration prefix. Repeated roots
share their largest definition/session/epoch scope. The existing mapping budget
still applies; a large unprotected import fails rather than scanning unboundedly.

Checkpoint backlog protection uses the checkpoint's recorded **session**, not a
stream-definition field that exists only on raw manifests. It conservatively
holds a checkpoint while any hot book/coverage reference in that session still
needs preservation. This may retain extra evidence when sessions overlap, but
does not consult mutable stream configuration or weaken raw definition/session
scoping. RCA: the earlier shared target query selected `definition_id` from
checkpoint manifests, where no such column exists. A real-database regression
reproduced `UndefinedColumn` through retention status, then verifies both the
unreferenced checkpoint and its protected state after book publication.

Cold session protection is a non-releasable canonical hold. When no exact
object edge exists, `canonical_dependency_count` reports one logical session
hold; it is not a count of newly inserted per-object edges. Status and expiration
candidates use the same predicate. This deliberately retains the complete book
session, not only the last canonical prefix. RCA: handing off from a hot
session hold to only exact raw edges left checkpoints and trailing control
frames unprotected. It also made a cold-only writer rescan its whole prefix.
The immutable session anchor closes both lifetime and writer-scaling gaps.

The disposable cold-book regression exercises real source parsing, reconstruction,
checkpoint publication, BBO/depth freeze, physical payload removal, cold reads,
refreeze, and full/checkpoint-delta replay through the production admission gate.
Missing/corrupt checkpoint objects and corrupt cold source pages block removal.
It covers shared and separate placement days, including a source moving to cold
during the final handoff, which must force a retry. Raw L2
events remain replay inputs rather than directly dataset-eligible observations;
the frozen research series in this test are BBO and depth. A one-mapping writer
budget proves that a cold-only session no longer rescans three historical frames.

The full service diagnostic also exposed a replay-scope defect before any hot
data was removed: execution-trade initialization had been placed inside pair
feature materialization instead of book replay. Replay raised `NameError` for
`execution_trade_records`, while pair materialization raised it for
`replay_states` after ingestion. Initialization now belongs to replay, retaining
the existing source time window and known-at cutoff. Separate regressions cover
replay with/without a configured trade series and pair materialization; no
alternate reconstruction path or new fingerprint version is introduced.

An execution `planned` event also makes that placement unavailable for new
references, even without `completed`: a process can stop after unlink but before
recording completion. A failed/skipped event cannot prove the bytes survived.
Admission reports `canonical_raw_reference_expiration_pending` and requires
resuming the recorded expiration; an independently live compacted copy can still
satisfy the reference. A dry-run plan writes no execution intent and does not
cause this exclusion.

The implemented stream lane already requires archive acknowledgement before
canonical publication. Generic writes declaring raw references now share that
same admission; a missing declared mapping or a set of wholly expired copies
fails explicitly. Source fields, identities, ingestion schedules and collection
enablement are not rewritten. A caller-supplied repeatable-read snapshot is
rejected for reference writes because it could hide an expiry completion after
the snapshot. Canonical no-ops remain envelope-only and do not create new pins.
Pending revisions are identified under the existing series fence with one
batched header query, and only their reference set is locked. Reference mapping
work is limited to 50,000 rows per canonical batch; overflow requests a smaller
batch rather than partially admitting evidence. Repeated observation keys are
evaluated in batch order, so an A-to-B-to-A correction admits both new revisions
instead of mistaking the final A for an existing-state no-op.

RCA: the prior expiry gate knew about user/frozen pins and already-created cold
holds, but not hot source facts awaiting cold archival. It could therefore treat
their raw objects as unpinned. A second gap was the interval between checking
acknowledged mappings and committing a new canonical reference. Backlog checks
close the first gap; mutually conflicting, object-specific manifest row locks
plus post-lock expiry admission close the second. The real-database regression
checks both transaction orderings and preservation across the hot-to-cold hold
handoff, plus an injected completion-write failure after actual unlink and a
successful resume. It also keeps an unrelated raw reference writable while
another object is locked. This is not a claim that every legacy normalized/composite dependency
dependency is now admitted for reclamation; those gates remain explicit.

Performance follow-up: hot and durable session holds are conservative and can retain
more raw/checkpoint bytes than a minimal per-root proof, including later objects
in a long-running session. A missing exact edge adds one indexed session-anchor
lookup during candidate/status checks; exact held objects skip that lookup. Candidate checks still
need large-history query-plan measurements. Only writers referencing an object
being expired wait on its row lock; unrelated objects do not acquire a global
ingestion fence. Very large historical batches and same-series writer queues
need bounded-latency measurements before unattended activation.

#### Deep Raw Admission

Canonical archive admission resolves trade and L2 raw IDs from each archived
revision's own provenance. BBO/depth use their exact definition/session/epoch/
receive-ordinal position. `fact_lineage` joins **record mappings**, not a
manifest's min/max ordinal range: a range can contain a hole and cannot prove
that a particular received frame is present.

For each witness, admission chooses one current acknowledged placement; an
original with a completed expiry event is not eligible. Initial selection is
deterministic by object size and manifest ID. A resumed page check is restricted
to its already acknowledged dependency IDs, so later compaction cannot retarget
an immutable page. A missing/corrupt selected copy fails without silently
switching to another copy. Multiple different raw IDs at the same claimed book
position are ambiguous and rejected.

When every witness in an individual SQL lookup already has pinned raw
placements, that lookup restricts candidates to their union before applying
the mapping-row budget. Record IDs, exact book positions, and prefix ranges
each use their own requested witnesses: unbound trade records on a mixed page
must not disable known book-placement bounds in the separate position lookup.
An existing page-wide bound further intersects each union; each witness still
checks its own binding afterward. Partial bindings within a lookup leave its
unbound witnesses unrestricted, and an empty eligible set fails closed. This
avoids considering unrelated placements during trade-prefix endpoint checks without changing raw
identity, ambiguity checks, byte verification, or archive formats.

Every selected object receives a fresh byte checksum and bounded streaming
decode. The complete object's row count, order, source session/epoch, and ordinal
bounds must agree with its manifest. Each requested physical row must match its
stored raw ID, original segment ID, frame checksum, session, epoch, and ordinal.
The decoder independently recomputes raw identity from frame bytes. Each root
revision must also agree on product and source position. Trade/L2 roots additionally
bind the provider, venue, and receipt time. Derived book features retain QT as
their author; their declared input position binds the exchange frame without
relabeling the derived source. Mapping row offsets are global within a v1 object;
the writer's `object_row_group=0` field is a placeholder, not random-access proof.

Canonical staging requests **complete book raw prefixes**: for each
definition/session/epoch it takes the greatest L2/BBO/depth source ordinal on
the page and proves every physical position from one through it. Coinbase
receive ordinals restart at one per connection. Each position must have one
unambiguous raw identity in an acknowledged placement, with exact mapping,
product and requested-Level-2 scope. This includes subscriptions, heartbeats and
other frames that produced no canonical mutation. The chosen object IDs become
permanent cold dependency holds; rechecking cannot silently switch placements.
`fact_book_prefix_chunks` records immutable, hash-bound verification progress;
`fact_book_prefix_dependencies` keeps each chunk's chosen raw objects alive even
before a canonical page is published. A staging call verifies at most one next
dense interval (at most 2,000 positions, further reduced to one quarter of the
mapping-row budget when smaller, leaving room for alternate placements), returns `book_prefix_verified`, and
commits that interval and its holds together. A per-scope transaction lock
serializes extensions from different days. Restarted workers resume at the
last committed ordinal; no in-memory cursor or partially written proof counts.
The real-database test commits the opening interval, removes an intervening
heartbeat object, and verifies that the next step fails without losing the
opening proof or any hot payloads. An interruption after flushing a new chunk
rolls it and its holds back together; restoring the object permits the same
ordinal to resume.

Before publishing or verifying a canonical page, admission selects its checkpoint
sources. Each comes from a page root's stream at or before that root's ordinal.
One traversal validates the whole contiguous chunk chain for both sets of roots,
its scope, descriptor hashes, permanent dependency catalogs and current object
checksums. Exact raw mapping and decode budgets remain separate for page and
additional checkpoint witnesses. Admission reuses deep raw decoding and checks
current files. Each exact canonical root binds to objects from its own certified
interval. A later placement cannot substitute another raw frame
at the same position. A previously certified larger interval may conservatively
hold additional frames for a smaller root; it grants no access to future Facts
and changes no known-at selection. Receipts and holds are append-only, and user
pin release cannot remove them. New placements do not rewrite admitted lineage.

The object's ordered `content_fingerprint` is independently recomputed from
**all** stored raw IDs and frame hashes, not just the page's requested witnesses.
Writer and verifier share the unchanged v1 canonical-JSON serialization. Two
bounded identity-column passes preserve that format without retaining all IDs
or decoding large raw frames twice. The same physical-schema, row-group and
file/logical-byte bounds apply, with cooperative cancellation during hashing.
The surrounding checksum and file-stability gates still bind those columns to
the fully decoded object; a fingerprint alone is not raw-frame verification.

Raw-prefix lookup deduplicates identical five-field SQL locators (definition,
session, connection epoch, first ordinal and final ordinal). It still charges
the original requested-work budget and validates every root's product, channel
and manifest binding; a conflicting witness cannot disappear through deduplication.
Overlapping but unequal ranges remain separate. This changes neither proof hashes
nor persisted certificates or archives.

Raw-prefix lookup supplies its bounded scope list as typed, bound SQL `VALUES`,
so PostgreSQL can plan using the requested scope count instead of a generic
JSON-recordset estimate. The existing `EXISTS` predicate keeps overlapping
requests from multiplying mapping candidates. The prefix query also supplies
constant definition/session sets and the outer ordinal envelope, as the existing
exact-position query does. These redundant predicates let PostgreSQL prune
manifests before visiting their mappings. The independent sets are only coarse
bounds: the paired definition/session/epoch/ordinal predicate remains authoritative,
so unrelated combinations and holes cannot satisfy a witness. A bounded
production `EXPLAIN` comparison selected the existing manifest primary-key index
instead of a manifest-table scan for 48 endpoint scopes across 24 known manifests.
That is planner evidence, not a measured execution speedup or sustained archival
throughput result; the bounds remain a source candidate until separately deployed.
Placement bounds, expiry exclusion, deterministic ordering, and raw byte
verification remain unchanged. These query changes add no index or backfill.

Default per-call bounds are 50,000 mapping candidates, 1,000,000 decoded raw
records, and 2 GiB logical data. Individual files are limited to 1 GiB and
declared row groups to 256 MiB; decoding uses 128-row batches, with additional
decoded-byte checks. The archive owner's dependency object/byte limits also
apply. These explicit limits can be supplied to the repository; no bound is
automatically enlarged or treated as permission to skip evidence. The existing
list-returning raw reader remains available to existing callers, but retention
uses the shared streaming decoder and exact writer-owned Parquet schema.

Performance follow-up: separate intervals and exact roots can still require
repeated decoding of the same large compacted raw object. Per-object proof reuse
could reduce that work, but must not turn file timestamps into content proof
or remove final fresh checksums. Chunk-chain inspection is capped at 5,000
receipts per call; page dependency object/byte and final verification budgets
still apply. Shared interval progress removes full-prefix re-decoding on every
retry, not all size limits. Exact-position SQL also needs representative
plan/capacity measurements before activation; small disposable fixtures do not
prove production-scale throughput.

The exact-position lookup supplies constant definition/session sets and the
requested ordinal envelope to locate candidate manifests before their mappings.
The full per-position definition, session, epoch and ordinal predicate still
decides membership; range overlap cannot fill a missing raw row. Bound object
selection, expiry exclusion and physical verification remain unchanged. The bounded requested-position recordset is materialized once and joined
directly to those candidate mappings. It is not a correlated subquery beneath
the mapping scan, so a large exact page does not repeatedly evaluate the same
position set. Requested positions are distinct, preserving one placement row
per mapping. This uses the existing manifest and mapping indexes without a
schema change. An October 9 read-only plan probe reproduced a whole-mapping scan
for one position;
the scope prefilter avoided it and returned its one match in 1.49 seconds under
a two-second limit. That observation does not establish full-page throughput or
a sustained cold-storage speedup.

Exact record-ID lookup uses the same bounded-relational shape: requested IDs
are materialized once, and an authoritative page binding narrows candidate
manifests before their mappings are joined. This preserves exact primary-key
membership, page bindings, expiry exclusion, mapping limits and physical byte
verification. The change does not add an index or widen any timeout. It was
introduced after one 50,000-row verification page exceeded the existing
five-second statement limit; correctness tests and a complete natural cycle
remain the release evidence, not the isolated timeout alone.

RCA: the initial staging implementation reused a latest-by-material-hash lookup.
Trade material hashes intentionally exclude delivery details. Two immutable
revisions could therefore have identical trade values but different raw IDs;
the older page incorrectly held only the newer delivery's archive. The real
database regression reproduces this mismatch. Exact-root mapping/physical-row
admission fixes it without changing Fact values, clocks, or ingestion policy.
Version v2 closed that exact-revision gap. Version
`market.canonical_archive_verification.v3` additionally recomputes the raw
content fingerprint: previously a valid object SHA could accompany an incorrect
manifest fingerprint without rejection. A regression reproduces that mismatch,
including fingerprints that omit raw rows not requested by the canonical page.
Earlier receipts cannot satisfy the stronger gate. Old incomplete draft catalogs are
not silently rewritten or blessed and require explicit review before reuse.
Version `market.canonical_archive_verification.v4` additionally requires the
complete raw book-prefix proof. Earlier last-frame receipts cannot satisfy it.
Version `market.canonical_archive_verification.v5` binds the shared immutable
prefix-chain proof and each root's own interval. Its two new clean metadata
tables are included in the storage layout and explicit offline cutover; no raw
or canonical history is backfilled, changed, or presumed verified. Old page
receipts still need current-version verification before reclamation.
When an older complete page lacks shared prefix receipts, `verify_next_page`
builds one bounded interval per call using only that page's already-bound raw
objects, then resumes page verification. It does not stall waiting for the
publication phase or rewrite the old page's dependency catalog. Missing or
conflicting historical bindings still fail rather than being replaced silently.

The same bounded prefix engine now exposes a trade-channel proof under
`market.trade_prefix_verification.v1`. The verifier version is part of the
immutable scope and descriptor hash, so book and trade certificates cannot
satisfy each other's admission. The existing metadata tables and book descriptors
remain unchanged; no schema migration or rewriting of earlier certificates is
needed for this reuse. Trade coverage endpoints can bind exact raw IDs to their
own certified chunks, including control frames without canonical trade rows.
Uncovered or out-of-scope endpoints fail. This is supporting proof machinery;
trade-flow reclamation still requires the separate canonical-input and coverage
admission below and is not enabled by this prefix API alone.

Version `market.canonical_archive_verification.v9` wires this proof into flow
archive staging and verification. The exact immutable coverage revision must
match the bucket's source/instrument/product/channel and causal clock; its
metadata hash and exact opening/last/closing raw witnesses are checked. Shared
prefix receipts retain every raw position through the declared coverage and
archive/canonicalization watermarks, including control frames and deliveries
without their own canonical rows. Existing session holds also protect trailing
raw evidence. Missing or corrupt selected bytes fail; reverification cannot
silently substitute newly bound raw objects.

Flow v1 does not name canonical input IDs or a source trade series. Bounded
captures can use a live update whose provider trade identity was already
canonicalized from a snapshot or another coverage interval. `ingest_trades`
deliberately deduplicates that delivery; requiring a matching canonical delivery
revision would reject genuine retained evidence. Flow archive closure therefore
keeps **every** candidate canonical trade revision in the exact instrument,
source and bucket window below the root's commit and known-at clocks, plus the
complete raw coverage proof. Candidates include other coverage labels, snapshots,
corrections and invalidations. Each canonical candidate independently binds its
own exact raw delivery; it is not relabeled as belonging to the root's session.
The root's clock, not coverage registration time, bounds canonical inputs:
bounded capture registers coverage before accepting translated trades.

This is deliberately conservative evidence preservation, not an assertion that
every retained candidate was used or that historical market quality is correct.
No raw replay becomes a synthetic canonical revision, and no completeness flag
or known-at timestamp is repaired by storage movement. Explicit zero and partial
buckets retain their original evidence too. An uncovered historical bucket has
no raw-session witness and additionally requires reconciliation through the
existing aggregation owner; retention does not search arbitrary correction
subsets to make it match. The same batched edge and pre-hydration byte budgets
apply. Broad/repeated bucket windows can retain more source edges and raw bytes
than minimal exact-input provenance; pressure must expose that cost.

The disposable flow regression uses the actual parser and ingestion deduplication,
then stages partial/complete revisions and a zero bucket after the canonical
snapshot source has physically moved to cold storage. Corrupt cold source bytes
and a corrupt raw update with no separate canonical row both block publication.
Trade and flow Dataset freezes now bind `all_canonical_revisions.v1`, including
explicit invalidations and historical partial flow revisions. Canonical rows
own material/provenance identity and source counts; typed decoding is used only
to render the original trade/flow quality fields. Every root's exact raw
delivery, causal candidate window and immutable coverage revision participate
in archive admission. A historical `archive_complete=false` is not rewritten
or mistaken for today's physical archive availability: the original flag stays
visible, while the current raw evidence must independently pass verification.
Uncovered flow requires the existing owner reconciliation. Missing bytes or
unprovable lineage still fail, and old latest-only datasets must be re-frozen
before they can provide canonical revision history.

Freeze reuses valid prefix certificates and directly checks only a genuinely
unverified tail plus exact root/source witnesses. It never writes retention
progress or silently bypasses a corrupt certificate. Per requested series,
50,000 root/source-edge/mapping rows and 64 MiB canonical dependency JSON bound
admission; current-object checks allow 10,000 objects and 4 GiB, and the existing
raw decoder's row/file/logical-byte bounds apply independently. An oversized
unverified tail fails rather than partially freezing it. Existing bounded
retention prefix work can supply reusable proof for long sessions. These are
per-operation limits, not a claim that a whole multi-series Dataset is held in
constant memory or that repeat hashing has no cost.

Physical flow reclamation now passes the same canonical/current-byte gate as
its trade inputs. Disposable regressions compare frozen histories, original
partial quality, typed latest and known-at reads, and re-freeze identity across
actual removal of both source and flow payload partitions. They cover sources
cooling before or after flow verification, and explicit v8-to-v9 reverification
that adds required edges/prefix proof without modifying old pages or receipts.

RCA: the Dataset validator appended trade/flow/feature quality notes to the
already-complete frozen quality document a second time. This changed its hash
and rejected valid typed bindings; canonical trade history also exposed the
validator's assumption that every record had legacy typed attributes. Validation
now checks the exact pinned quality document once, alongside the independent
canonical/typed material and provenance hashes. Tampered quality still fails;
no source data, historical hashes or quality records are rewritten.

Version `market.canonical_archive_verification.v10` extends the same canonical
edges to trade-flow features. The declared source flow series and aggregate
material hash select **all** causally available matching aggregate revisions,
using hot provenance or cold aliases only as locators. Hydrated rows must prove
the hash and clocks; immutable series must agree on instrument and interval.
The feature's bucket and aggregate input fingerprint must match too. Each
aggregate retains its complete causal trade window and coverage/raw-prefix
proof through the existing flow admission owner. Later-known aggregate revisions
cannot enter an earlier feature's dependency set.

The existing `derive_trade_flow_feature` owner must reproduce the feature's
payload, legacy material hash and combined trade fingerprint from a historical
producer selection: latest active covered inputs, latest active material, or
bounded deliveries. Delivery-independent trade material permits a deduplicated
snapshot to witness the same update content without fabricating a revision.
Arbitrary correction subsets are not searched, and missing/nonmatching material
fails before reclamation. Every causal candidate remains retained even when
only one producer selection reconciles; the proof does not claim those are
individual original input IDs or repair original quality flags.

Feature freezing binds `all_canonical_revisions.v1`, including invalidations,
with the same read-only aggregate/trade/raw closure. Old latest-only datasets
require re-freezing. Root, source-match, transitive-edge and total derivation
input visits are separately bounded to 50,000 rows for each frozen series;
64 MiB bounds each canonical source hydration stage. Repeated feature revisions
cannot multiply an unbounded input scan: reduce the requested/archive page
window when the work limit is exceeded. The existing raw-object and prefix
limits still apply. Repeated owner decoding and repeated freeze closure lookup
are a bounded performance opportunity, not a second source of truth.

Disposable tests remove trade, aggregate and feature hot partitions, compare
frozen history/known-at/latest reads and re-freeze identity, and reject corrupt
cold aggregate bytes before feature DROP. v9 feature pages must be explicitly
reverified under v10 to gain canonical source edges; original page bytes and
older receipts remain unchanged. This family joins the default-disabled gate;
Response and normalized-window admission are described below.

Material-source selection omits the hot-provenance and cold-alias candidate
branches when every request in its bounded batch belongs to a family with no
legacy material evidence key. Those branches cannot match such facts, and leaving
a false `CASE` predicate in the join can still produce a full historical-header
scan. Canonical hash lookup retains its existing index, causal clocks, distinct
root/source edges, hydration verification and row/byte limits. Batches containing
legacy keys retain both alias paths; this changes no facts, archive formats,
provenance meaning or recovery contracts.

Version `market.canonical_archive_verification.v11` strengthens response archive
publication with canonical source preservation. The declared flow-feature hash
resolves every causal matching revision and its aggregate/trade closure. The
three named book positions use the same bounded exact-position owner as
BBO/depth inputs, including state/validity witnesses and rechecked source clocks.
Response, flow and book series must agree on instrument; response and flow use
the one-second contract, and the named book positions share a stream scope.
The first and last directed trade IDs must exist at their exact recorded raw,
sequence, receive, event and trade positions. No synthetic source Facts are
constructed to reuse the book proof.

Response v1 records no trade series/source ID. Retain the full canonical trade
window for that instrument and bucket under the response's own clocks, including
all source candidates, corrections and invalidations. The response clock can be
later than its aggregate's input clock; preserving only the aggregate closure
would miss this evidence. Likewise retain the inclusive book observation-time
envelope of every causal named-state revision, not just three extrema. Exact
raw prefix proof independently retains the preceding connection history needed
to reconstruct those states. The common canonical-window reader now also owns
flow's narrower source-bound lookup. It uses bounded batches and pre-hydration
byte checks; repeated root-to-source edges count toward the limit, not just
distinct documents. Current source placement and raw/checkpoint bytes remain
subject to the existing final archive-verification handoff.

Response Dataset freezing also binds `all_canonical_revisions.v1`, including
invalidations, through this same source resolver. Its raw trade/flow and book
windows use read-only prefix owners: reuse verified history and decode only a
bounded absent tail, without publishing certificates or changing collection.
Older latest-only response datasets must be re-frozen for causal history.
A reused prefix certificate can extend beyond the requested Dataset position.
Every certificate dependency still undergoes current-byte verification, but
wholly later objects do not enlarge the Dataset's raw-reference identity. An
object spanning the boundary remains indivisible. This keeps a repeated freeze
stable when retention subsequently certifies a larger prefix; certificate and
hold corruption cannot be bypassed by trimming its returned reference set.

Response physical admission uses lossless preservation, not historical research
recertification. Its v1 evidence omits the producer's processing-chunk bounds as
well as the trade series/source ID. Re-running today's calculation on a guessed
subset would invent input identity; running it on every preserved candidate
would not necessarily reproduce the original chunk. Instead, archive exactly
every canonical output revision, including its original input fingerprint and
invalidations, and preserve the complete causal source superset and raw prefix.
The selected named witnesses, immutable metadata, current raw/checkpoint bytes,
canonical source placements, Dataset pins and complete page coverage must all
pass their existing checks. This grants no claim that an old research result
was correct, changes no calculation or known-at clock, and introduces no second
book reconstruction path. Historical recalculation belongs to the existing
research/replay owners using the retained evidence.
The disposable source-closure regression archives response revisions after
trade/book/flow inputs have physically moved to cold storage, retains an
intervening non-extremum book event and a later causal trade revision, excludes
future-known inputs, and rejects corruption of the intervening raw event.
All-revision frozen history, known-at reads, validation and repeated Dataset
identity remain unchanged after those source partitions are reclaimed, even
when a source certificate includes a wholly later raw object. The regression
then drops the response hot partition itself, measures reclaimed bytes, and
checks identical frozen history, typed latest reads, known-at reads, validation
and repeated Dataset identity from cold storage. A corrupt cold book source
blocks the drop; dry-run leaves the table unchanged and retry after successful
reclamation is idempotent. Older v10 receipts remain stale until explicit
reverification supplies the v11 canonical source edges. Such an upgrade retains
the original page bytes, existing raw bindings and old receipt; incomplete
original raw bindings are not silently replaced. All destructive execution
defaults off.

Version `market.canonical_archive_verification.v12` admits spec-bound normalized
history through the same lossless-evidence boundary. It verifies the full stored
spec hash, output schema, source family/instrument/timeframe and a strictly older
input watermark. Every canonical revision in the closed recorded input window
is retained at that watermark and output known-at, including invalidations and
same-material deliveries. The three diagnostic material witnesses must resolve
inside that window; distinct source material must cover the recorded input count.
These are preservation checks, not reconstruction of the producer's original
selection or recertification of its value, warmup status or fingerprint.

Nested normalized inputs use an iterative, strictly decreasing-watermark graph.
The shared derived/book/trade owners preserve transitive canonical and raw
evidence. Response inputs use output known-at as a conservative window end,
because typed response time is bucket-start while canonical time is post-book.
Immutable normalization specs and source catalogs stay in PostgreSQL; source
payloads may move independently between hot and verified cold storage. Dynamic
normalized legacy hashes use verified cold aliases, never index-only proof.
Root, unique-source and cumulative window-edge budgets bound the graph; batched
lookups, a cumulative retained-payload byte budget and hydration/deadline limits
fail loudly when a smaller page is needed. Per-query bounds alone would not
bound retained memory across nested depth. Larger causal supersets can cost
additional archive and metadata work.

Normalized freezes now preserve `all_canonical_revisions.v1`, including on a
process's first read of a dynamically registered schema. Typed records are only
an adapter for normalization-reference metadata, not a latest-only replacement
for frozen history. The same Dataset must still contain the covering transitive
source ranges. Old latest-only normalized Datasets require re-freezing. Current
proof receipts, full source/raw integrity and pin checks remain required before
physical reclamation; a normalized family name alone grants no admission.

Disposable nested-normalization tests physically reclaim both source and output
partitions in hot-first and cold-first order. They retain an interior input not
named by the diagnostic witnesses, exclude future-known source revisions, block
DROP on corrupt cold inputs, and compare frozen history, causal/latest reads,
validation and repeated Dataset identity. Dry-run is non-mutating and a repeated
successful reclamation is idempotent.

The normalized source-bundle regression exposed a validator dispatch defect:
canonical funding history was sent to the typed-v1 `sample_time` branch, causing
an attribute error before retention. Scheduled canonical records now use the
existing observation-time/revision validator; typed-v1 uniqueness checks remain
unchanged. Regression checks retain same-time invalidations while rejecting
duplicate versions, excess commit watermarks and altered hashes.
The broad database pass also caught eager construction of the cold object store
during a fully hot, self-contained normalization freeze. Archive access is now
deferred until a source payload or raw-history owner actually needs it. A hot-only
freeze therefore does not require an archive directory, while a required cold
read still invokes the same fail-closed mount and checksum boundary.

Version `market.canonical_archive_verification.v6` adds immutable canonical
source-revision edges and book metadata/checkpoint admission. BBO/depth evidence
identifies an L2 position and state rather than a delivery revision ID. Admission
therefore preserves every matching-position source revision within the derived
record's commit and known-at bounds, verifies the declared state/interval, and
binds exact IDs and row hashes in `fact_archive_canonical_dependencies`. SQL
selection is batched; row/mapping and logical-byte limits bound the closure before
hot JSON is fetched or cold pages are decoded. Immutable product definitions and
validity openings are checked by ID/scope, never from mutable stream settings.

Existing relevant checkpoints must match a causally eligible canonical L2 state
at their exact source position, in addition to exact raw mappings and restoration
through the single book-state owner. For legacy positions, checkpoint and
feature lookups share a header query in batches of at most 128. Managed
positions use the exact session event ID. Each managed edge counts against
the same source budget and bypasses both legacy header and cold-key searches.
After hydration each managed candidate still has to satisfy its own source,
product, state and clock checks. Each request keeps its own series,
observation key and consuming root's commit and known-at limits. PostgreSQL can
plan the dated partitions once per batch. The query takes at most the remaining
edge budget plus one row before sorting. Any excess fails before hydration.
Repeated references to one source ID count as separate edges. Those source
revisions, object keys and hashes receive permanent holds. A book without a
saved checkpoint remains valid. Checkpoints accelerate replay. Admission never
fabricates one to permit retention, and reverification uses the committed
checkpoint set even if new checkpoints have since been published.
Before the first v6 receipt, verification can append newly required source and
checkpoint edges atomically; it never rewrites existing edges, old receipts,
raw-object bindings, or canonical bytes. The whole raw prefix remains required.

This admitted L2/BBO/depth in addition to the six standalone source families.
Version `market.canonical_archive_verification.v7` additionally admits
`market.futures_spot_relationship` through exact canonical BBO inputs and their
complete L2/raw/checkpoint closure. Each declared material witness binds **all**
matching revisions at or before the root's commit and known-at clocks, not the
latest alias. Requests are batched at 128; total matched edges are bounded by
the canonical source row budget. Hot lookup uses containment supported by the
existing provenance GIN index; cold aliases are candidate locators only.
The batched material resolver also supplies the distinct legacy witnesses as a
bound constant array prefilter. The exact per-request series, family, hash and
causal predicates remain authoritative. Each hot match obtains its header through
an ID/day-parameterized lateral lookup, with an `OFFSET 0` boundary to prevent
pulling it into a merge against the entire header history. This retains all
matching revisions and adds no index, stored alias or schema change. The earlier
October 9 three-root read-only probe returned three
source revisions in 1.30 seconds under a two-second statement limit. That small
sample is not an archive-throughput estimate, and normal maintenance budgets
still apply. Hydrated rows must
prove their actual material, series, family, observation and causal clocks.

Legacy material-source selection groups at most 128 requests sharing one exact
legacy provenance witness per SQL statement. Canonical-only requests retain
128-request batches. This avoids a measured many-witness plan enabling hundreds
of optimized JIT functions across hot payload partitions, without changing the
SQL predicates, causal clocks, complete revision set, hydration checks, edge
budget, verifier version or retention policy. A statement retains every root and
role separately; grouping never selects the latest revision. Planner estimates
are diagnostic evidence, not a wall-clock performance guarantee.


The existing BBO decoder and basis derivation owner validate the declared pair,
mids, staleness, input fingerprint and retained typed material hash. Immutable
role-mapping metadata must exist with matching instruments, `spot_reference`
role and effective range. This preserves, rather than revises, the existing basis
known-at contract: mapping registration time does not retroactively change a
canonical fact's clocks. Basis publication can advance the source books' prefix
receipts even if those source facts remain hot on another day. Cold source
movement and corruption use the same final placement/current-byte gate.

Basis Dataset freeze also binds `all_canonical_revisions.v1`, including
corrections and invalidations, with canonical material/provenance identity and
raw lineage collected from every retained root. Ordinary typed/latest basis
readers remain unchanged. Previously frozen basis datasets had latest-only typed
identity; they are not relabeled in place and must be re-frozen to supply causal
revision-history research. The physical-retention regression checks frozen
history, typed latest reads, known-at reads and re-freeze identity before/after
DROP, including old source deliveries beside later hot revisions.

Old v6 receipts cannot authorize this stronger composite admission. Reverification
retains the original page and raw bindings, appends required canonical/checkpoint
edges only, and fails if the originally bound raw evidence cannot prove the full
closure. It does not silently substitute later material deliveries or archives.
Normalized-window closure remains a separate gate before complete retention
activation. Individual objects and final
current-byte checks must fit their budgets even when a connection spans many
resumable intervals.

Structured reserve reports (`asset.reserve_state`) are also admitted as a
self-contained source family. Their exact response bundle and provider metadata
are retained inline in canonical provenance, alongside the report payload and
immutable source/acquisition metadata; there is no separate raw-stream Parquet
object to invent or require. Archival and reclamation share the explicit
self-contained-family classification. The reserve regression physically removes
hot payloads and checks unchanged provider response evidence, corrections,
invalidations, frozen binding validation and known-at reads. Corrupt page bytes
block removal just as they do for other source families.

Version `market.canonical_archive_verification.v8` admits derivative state through
its explicit OI/funding commit references. The previous OI commit is not a payload
field, but is bound by the retained input fingerprint. Admission bounds and loads
all eligible predecessor revisions at the producer's 60-second interval, then
uses the same fingerprint owner to select exactly one. An equal-valued later
revision is not interchangeable. Immutable series/instrument scope, active source
state, observation time and both root clocks constrain every candidate; missing,
ambiguous or unsupported inputs fail before reclamation. The current producer
uses legacy v1 OI/funding. Admission does not pass exact-numeric v2 through a float
decoder or invent a predecessor when the original gap/window selection omitted it.
The existing derivation owner recomputes the declared output from those inputs;
canonical source edges retain only the exact selected commits. Input placement is
not part of immutable identity and is freshly checked at destructive handoff.

Derivative Dataset freeze now also binds all canonical revisions, with unchanged
ordinary typed/latest reads. Older latest-only freezes must be re-frozen rather
than relabeled. The physical-retention regression covers hot and cold inputs,
same-valued competing predecessor revisions, source movement/corruption, frozen
binding validation, known-at reads, invalidations and re-freeze identity. V7 pages
require explicit reverification: it may append newly required material-alias and
canonical-source edges, never rewrite the page, existing bindings or old receipt.

This admission exposed a retained-v1 reader defect: the OI log change is computed
at 38 decimal digits, while the existing canonical serializer stores the exact
28-digit half-even representation. The typed validator now accepts either that
specific stored representation or the original full-precision calculation. It
preserves the supplied value and hashes; it does not apply an arbitrary tolerance,
rewrite historical precision, or change the global decimal serialization schema.

Performance follow-up: material-source and book-source waves each enforce their
logical-byte limits before hydration, but may decode the same whole cold page
again across waves or resumed steps. These are bounded per-wave costs, not a
single shared memory/I/O allowance. Measure representative HDD windows before
raising budgets or scheduling frequent runs; verified page reuse is an
optimization opportunity, not permission to skip source checks.

### Checkpoint File Admission

The shared checkpoint reader uses physical Parquet files and 128-row Arrow
batches, with explicit bounds on file bytes, levels, decoded bytes, row groups,
and decimal text length. It checks the exact non-null column schema, ZSTD,
metadata and per-row identities, homogeneous provider units, contiguous
per-side ordinals, strictly increasing positive Decimal prices, positive
quantities, and both sides' complete counts. Non-finite values and exponent text
are rejected before formatting can amplify a tiny input into a huge string.
The checkpoint writer and reader share the unchanged v1 content-fingerprint
serialization; verification recomputes it across every sorted level.

Replay and collector recovery pass the recorded checkpoint manifest to this
reader. It streams the current SHA-256, checks every byte/count/unit/format/hash
binding, and rejects a file that changes during verification. These callers no
longer load a whole checkpoint file into a bytes buffer merely to hash it. A
read still returns one complete bounded checkpoint because reconstruction needs
that state; bounded Arrow batches are not a claim of constant total state memory.

For each accepted L2 event, the reducer orders each side of the validated
book once. The v1 state hash, state view and any snapshot or checkpoint use
the same immutable levels. Each replay builds its own levels and checks its
own state hashes. No derived state carries across events as a hash cache.

Collector recovery and retention share `restore_book_checkpoint_parquet` for
immutable manifest/validity hydration and `Level2BookReconstructor.from_checkpoint`
for state validation. This verifies checkpoint state consistency, not a second
raw-history reconstruction path. Full raw prefixes are independently admitted;
real cold-book regressions compare full and checkpoint-delta replay. No checkpoint
is fabricated, re-frozen, or rewritten. The source-edge metadata requires the
explicit schema upgrade below; the checkpoint wire format is unchanged.

### Resumable Canonical Verification

`verify_next_page` fully decodes one unverified archive page and checks every
retained envelope/source field against PostgreSQL, including document hashes,
identity, revision, and causal clocks. It reads immutable headers, not another
copy of the hot JSON documents. Its inclusive ordered header range must match
every archived row. The series, legacy-alias, and dependency catalogs must equal
the sets derived from the decoded page; all referenced raw bytes are rechecked.

Only that successful transaction inserts an immutable, versioned
`fact_archive_verifications` receipt. It binds the page descriptor, placement,
ordinal, and exact catalog hash. A failed transaction leaves no receipt, so a
restarted worker retries that page. Receipt updates/deletes are prohibited.
Additional catalog entries after a receipt invalidate its binding rather than
silently becoming trusted lineage.
The verifier version names the complete deep-admission rules. Strengthening
lineage/dependency checks requires a new version; an older receipt must never
bypass a new check simply because its unchanged file checksum still matches.
For a page backed by an active generation, an exact
`fact_archive_verification_generations` row additionally binds the receipt to
the preparation and catalog commitment. A current receipt without that binding,
or a binding that differs from the handoff pointer, cannot authorize reclaim.

For an already-verified hot partition with older receipts,
`restart_partition_verification` explicitly returns progress to `sealed` and
clears only its deletion-admission hash/time under the existing fences. It
retains every payload, manifest, dependency hold and immutable old receipt, and
logs the previous hash and new verifier version. The bounded executor reports
this as a separate `restart_verification` step; subsequent runs verify missing
current-version pages and then the whole partition. Reclamation stays blocked
through interruptions or corrupt/missing evidence. Empty partitions follow the
same versioned-admission rule. Current-version proof changes are not repaired
by this path, and a reclaimed partition cannot be reopened. No schema migration
or rewriting/re-freezing of Fact identities is involved in receipt renewal.

`verify_partition` checks contiguous page ordinals, disjoint ordered ranges,
all current receipt/catalog bindings, and exact equality of the sealed source
count, current header count, and sum of page counts. Full range proofs plus
nonoverlap and equal cardinality exclude gaps before, between, or after pages.
Page metadata is fetched in batches of at most 100; each page's metadata has
separate row/dependency limits. Full canonical payload decoding is not repeated
on every final-pass retry.

The final pass nevertheless streams a **fresh checksum of every distinct
canonical/dependency object**, verifies canonical file sizes, and checks that
no dependency has an expiration event. Shared objects are read once per pass.
Default final-pass bounds are 10,000 pages, 100,000 objects, and 64 GiB; exceeding
a bound fails rather than skipping evidence. These are explicit work limits,
not claims about production throughput or the appropriate daily storage budget.
File device/inode/mode/size/mtime/ctime are checked around reads and again before
admission. These short-handoff checks never replace a fresh checksum on a later
run. The object-store mount/root guards apply to every path lookup.

The final dependency claims on a page, whole-partition verification and the
reclaimer's initial current-byte proof use an explicit
`ArchiveVerificationBatch.distinct_references()` scope under their existing
lifecycle fence. For page publication and verification the scope begins only
after source reads and expiry checks. Raw decoding and cache lookups retain
their immediate checks. Every reference still checks its hash/size claim and
cooperative budget; each distinct file receives a fresh checksum. Repeated
references defer only redundant path/mount/stamp checks to the scope's mandatory
successful-exit fence over every verified object. Other callers retain immediate
repeat checks. Reclamation also retains its existing mount/path/stamp checks
around the exclusive handoff and transactional drop. Exceptions or cancellation
cannot complete the scope or admit evidence. No cross-run cache, receipt/schema
change or resource-limit increase is involved.

Page staging and page checking may reuse fully decoded raw-object evidence across
pages only inside one bounded retention-executor invocation. Sparse immutable
checkpoint-source rows may additionally survive a routine time- or step-budget
yield for the same resolved storage root, storage day, and page action. Only the
bounded value cache transfers into a fresh repository; the database session,
transaction, locks, plan, statement deadline, byte verifier, raw-lineage cache,
and prepared page are discarded at every invocation boundary. Each page still
reloads exact mapping and page authority in its current transaction, excludes
expired placements, checks current dependency holds, freshly verifies every
selected object's size and SHA-256, and keeps the successful-exit file-stamp
fence. A cache hit only skips repeated Parquet decoding and fingerprint/witness
materialization when the complete acknowledged manifest identity, freshly
verified current size/SHA-256, and freshly derived mapping-and-witness claim match evidence already
proved in that action scope. Changed bytes, manifest material, mapping, witness,
placement or expiry refuse or require a complete decode. A same-byte physical
replacement is accepted only after its own fresh proof and read-time stamp fence.
Logical-row and byte budgets are charged unchanged. Exact full-page read,
dependency and retained-memory limits must match before a new repository may
adopt the sparse cache. The executor disposes retained evidence on an explicit
cancellation request, an early or unrelated SQL cancellation, failure, busy
refusal, incompatible limits, process exit, root/day/action
transition, scan completion and before any non-page action. Whole-partition verification,
reclamation and the exclusive handoff never consume it; there is no persisted
or multi-process proof cache. See [ADR 0084](../decisions/0084-reuse-current-byte-bound-archive-evidence-within-one-run.md).

A statement timeout clipped to the run's elapsed deadline is the same planned
routine yield as the outer time budget: its transaction rolls back, then only
the bounded value cache may cross the invocation. The next run repeats all
current-byte, manifest, authority and payload-contract checks. An operator stop,
an early `57014` while budget remains, or another SQL/data error disposes it.

Dependency expiration checks use batches of at most 128 exact `(target_kind,
target_id)` pairs under the existing lifecycle fence, instead of one SQL round
trip per dependency. Publication uses this same bounded check for its collected
raw dependencies before their final byte admission. Each individual page check
queries current events. Whole-day verification groups outstanding exact pairs
across pages under the same lifecycle fence, flushing at the object-count
budget and again before admission. Both reclamation transactions independently
query the exact pairs from the handoff after matching their current catalogs.
No expiry result crosses a check, transaction or attempt. Catalog invalidation
and the final exclusive checks still reject changed holds or new expiry events.
Cancellation and the run deadline are checked between batches. This changes
query grouping only: current-byte checks, expiration refusal, receipt format,
verifier version, resource ceilings, and atomic reclamation remain unchanged.

On success, the partition becomes `verified` with a hash of the ordered page
proofs. **All hot payloads remain intact.** This state is cold-copy admission,
not deletion authorization. The separate default-disabled reclamation primitive
repeats the current-byte gate, safely hands off to the exclusive lifecycle fence,
rechecks evidence and file identity, and commits physical reclamation atomically.
No scheduled or CLI retention entrypoint is enabled by these verification methods.

Verification holds the lifecycle **shared** fence and the chosen partition's
worker fence. Expiry and a competing same-day worker cannot pass, while shared
dataset work and current-day collection can proceed. The lifecycle service
must not invoke this phase from inside its existing exclusive-lock context on
another connection: that would wait on its own lock. Expensive shared work and
the final short exclusive reclamation phase must be orchestrated separately.

### Default-Disabled Physical Reclamation

`PostgresCanonicalFactReclamationRepository` is a one-day execution primitive,
not an activated retention policy. Both constructor `enabled=True` and call
`execute=True` are required. The default call performs admission reads only:
it does not seal a partition, publish files, update progress, or delete anything.
An explicit `eligible_before` placement-day cutoff must be no later than the
database's current UTC day; the target must be strictly older than that cutoff.
Per-family hot windows and budget/pressure planning now have an inspectable CLI
surface. The lifecycle executor supplies these windows under the partition lock.
Complete dependency admission and reviewed production activation remain rollout
gates; wiring the executor is not itself production permission.

Standalone candle, funding, open-interest, reference-price, reserve-balance, structured reserve-report,
trade, trade-flow buckets/features, L2/BBO/depth, futures/spot basis, derivative-state,
response and spec-bound normalized facts are currently admitted with their full
dependency proofs. Any unknown family in a physical day blocks the **whole day**.
This fail-closed compatibility gate is not permission to omit those rows or
expire their evidence. It cannot be lifted merely because a partition is `verified`.

Reclamation repeats current-byte verification under the shared lifecycle fence,
then releases that transaction before trying an exclusive transaction fence.
Existing frozen-read/pin workers cause a retryable busy failure; there is no
blocking shared-to-exclusive upgrade. The exclusive phase repeats receipt,
catalog, source-count and dependency-expiry checks, compares the admitted hash,
and checks file identity again. Canonical source edges recheck exact headers and
current placement; each cold source page is freshly hashed too. A separate
ephemeral placement hash detects a hot-to-cold move between the two phases and
requires a retry. Placement is deliberately excluded from immutable receipt
hashes so a legitimate move cannot invalidate a dependent forever.
The fresh-byte pass uses the permanent identity directory to route exact source
headers to their storage days and validates every returned ID/day/hash. Executed
reclamation retains private typed commitments for each page/query batch, the
complete placement hash, captured header/hot relation identity and day scope,
and each distinct referenced cold manifest's typed digest. These witnesses are
never persisted as receipts or accepted as current data. They retain bounded
state per page, relation and distinct manifest instead of one Python object or
tuple location per source occurrence. Canonical v12 receipt ordering and hashes
remain unchanged.

The exclusive phase locks and re-admits each physical relation, its filenode,
columns and topology. It requires the exact immutable-mutation function and
trigger contracts for header, hot-payload and manifest relations, the
always-enabled hot-payload insertion guard, current origin replication role,
validated nondeferrable identity foreign keys and the correct daily partition
bounds. It locks and admits any retained hot child for a cold source day so
closed-day state plus the guard preserve hot absence. It freshly reads every
referenced cold manifest
and retention state, refuses overlapping manifest ranges, and freshly verifies
each page's authoritative dependency catalog and active generation pointer.
Missing/changed enforcement, relations, manifests, catalog rows or generations
refuse the handoff. Under supported storage operations this preserves the exact
first-pass source commitment without an O(source-row) exclusive reread.

For each catalog, the fresh full-field fingerprint and the unfiltered manifest
row count are computed in one SQL snapshot. Distinct matching hinted rows plus
the same total count prove that no rows were added, lost or substituted. Empty
catalogs still require a current zero count. The worker holds each manifest
descriptor as losslessly compressed, key-ordered JSON for this attempt. It
compares the entire fresh descriptor in the same encoding and validates both
original rows against the manifest contract. Retained witness memory is capped
at 128 MiB, including container overhead; an oversized proof refuses without
permission to reclaim. The failed 5,221,054 source-occurrence/529-page shape
retains less than 1 MiB in the representative gate; this is a boundedness result,
not production throughput evidence.

The first pass retains exact ID/day/hash/commit comparisons, current hot lookup
and complete cold coverage/multiplicity/manifest material. The separately
repeated directory read is replaced by re-admission of the canonical keys and
actively enforced, validated, nondeferrable `(id,storage_day)` foreign key. A
current immutable header therefore preserves its admitted directory pair; the
global identity key excludes a different day or duplicate header. The first
pass's explicit logical directory proof remains required. This relies on the
admitted canonical constraint and immutability contracts remaining enforced
between phases, not on `convalidated` or metadata alone. It does not defend
against a privileged actor deliberately disabling guards, changing data and
restoring the guards between the two transactions; such mutation is outside
the supported storage contract. Short `SHARE ... NOWAIT` locks keep the
re-admitted relations and catalogs stable through DROP.

Final receipt reads use the existing bounded manifest batch (at most100 pages).
Catalog revalidation transports at most16 manifests per SQL statement, further
splitting at256KiB of tuple-hint text or4096 witnessed rows; a larger single page retains the prior
one-page path under the unchanged witness-memory bound. Each manifest still has
its own fresh full-field digest, hinted-row count and total logical count in
that statement's snapshot. Results must contain exactly the requested IDs,
including empty catalogs. No page is marked current until all its batch's
catalogs match; changed receipts, additions, moved/reused tuples, deadline and
cancellation failures still refuse. This replaces repeated query transport,
not any fresh proof. Catalog capture reads at most1000 rows per statement,
continuing by the existing unique, non-null ordered catalog key rather than an
OFFSET. Continuation includes the manifest/preparation identity as the leading
component of the composite-key comparison, retaining its separate equality.
Within that fixed scope this selects exactly the prior ordered suffix, while
making the continuation usable by the scope-leading primary index rather than
encouraging a global target-index scan with a late identity filter. The returned
row cap does not itself cap scanned rows or guarantee a particular planner choice.
It still reads the complete catalog in canonical order and one excess
row to enforce the original per-catalog limit. Deadline/stop checks bracket each
chunk. Prepared and legacy catalogs retain their exact projections and physical
witnesses; the final locked transaction still freshly counts the complete logical
catalog and compares each complete typed physical fingerprint. Neither transport
bound raises the statement or whole-handoff deadline. A large single page remains
subject to its original complete proof and can still time out safely; these bounds
do not promise recovery from arbitrary disk stalls. Phase progress logs expose final admission, header checks,
catalog batches and completed evidence for whole-cycle observation.

The October18 normal-worker600-second trial reached shared preparation but
failed the unchanged10-second final budget while checking catalogs. Its7.09-second
header-preparation measurement was in the shared phase; it does not establish
the final header-check duration. Retained PostgreSQL logs only include statements
at least200ms and do not provide a complete final-stage time split. Bounded SQL
call-count regressions and small PostgreSQL fixtures are not full-cycle latency
proof; installed exact-source normal-path observation remains required.

All dependency targets are checked for current expiry after their catalog contents
match, once per distinct kind/ID in this exclusive transaction. No expiry result
is reused from the first pass or a previous invocation. The original statement,
object, byte, page, run and ten-second handoff limits remain unchanged. Deadline
and cancellation checks include SQL inside reused schema-admission helpers.
See [ADR 0080](../decisions/0080-use-ephemeral-fresh-row-handoff-witnesses.md).
It verifies the exact generated table's OID,
regular relation kind, parent, and one-day partition bounds. Parent and child
`ACCESS EXCLUSIVE` locks use `NOWAIT`; a reader or collector holding a conflicting
table lock causes a safe retry rather than a queued ingestion stall.

The audit count of overlapping Dataset bindings first uses the already verified
archive-series bounds to exclude unrelated ranges, then checks exact canonical
headers and each binding's frozen commit cutoff. Overlapping page bounds form
one conservative observation envelope per binding, restricting the indexed
header seek to that envelope rather than the full Dataset window. The page's
last observation is inclusive; the Dataset range end remains exclusive. Grouping
retains Dataset identity, so identical windows in distinct frozen Datasets still
count separately. Bounds can contain gaps, which still require exact header
matches, and placement day is not observation time. This reuses the existing catalog after complete evidence checks; it adds
no authority to delete and does not exempt pinned data from preservation.

The only destructive statement is `DROP TABLE` for that single daily hot-payload
relation, without `CASCADE`. Table/index/TOAST allocation is reclaimed at commit.
The drop and `reclaimed` progress/byte count commit together. File stamps and the
handoff budget are checked after the drop but before commit too; a failure rolls
back both DDL and progress. An interrupted or unacknowledged commit can be retried:
an already-reclaimed day must have no remaining relation and still pass current
cold evidence checks. A reappearing relation or changed proof fails explicitly.

The configured HDD mount must remain writable at initial admission, after byte
verification, and around the destructive handoff, including after transactional
DROP. Research reads intentionally permit read-only media; reusing that weaker
read admission for reclamation would miss a read-only remount with unchanged
file stamps. Reclamation therefore repeats the existing configured UUID/root
guard with `require_writable=True`. A failing mount check rolls back the drop.

Canonical headers, archive objects, aliases, dependency holds and frozen dataset
bindings are never deleted by this primitive. A frozen range protects evidence
from expiry, not from a byte-equivalent tier move. Complete all-revision archive
coverage preserves every pinned subset; overlapping dataset-range counts are
reported for audit and refreshed during the exclusive handoff.

Each SQL statement defaults to a 1-second timeout. The exclusive phase has a
10-second checked handoff budget, with checks between pages/dependencies and
before committing deletion. These are conservative failure bounds, not measured
production capacity or a promise that transaction commit/fsync completes within
10 seconds. Large catalogs can fail these bounds safely and need measured tuning.
No production activation is justified by small disposable fixtures alone.

Performance follow-up: final catalog/source checks run twice and temporarily
exclude frozen-read/pin admission during the exclusive pass. Large header counts,
many dependency edges, and busy parent-table readers need representative sizing
and retry/backoff measurements before enabling unattended retention. Expensive
file reads stay outside the exclusive phase; no freshness checks are removed to
make the benchmark pass.

### Retention family discovery

Retention discovers the Fact families present on a storage day with successive
indexed seeks on `market.fact_versions(storage_day, fact_type)`. It performs one
seek per distinct family rather than aggregating every Fact in the day. The
257th family remains an explicit overflow witness for the 256-family budget;
families are read from the current database snapshot, never a cached registry.
The planner and the execution-time hot-window guard use the same discovery
query. Existing statement and total planning budgets remain in force.

Clean schemas include `ix_market_fact_storage_family`. Existing deployments
must apply `scripts/db/manual_add_fact_storage_family_index_v1.sql` outside a
transaction before starting this application version. Startup verifies the
index is valid, ready, nonpartial, and has the expected B-tree keys; it does not
create or repair an index on an existing store. The operator script uses
concurrent creation so writers can continue, but disk/WAL headroom and build
load still require an operator check. An interrupted or incompatible same-name
index fails verification and requires explicit investigation.

This bounds family discovery only. Archive staging, dependency verification,
reclamation, and permanent-header growth still need independent capacity and
throughput measurements before enabling execution.

### Explicit Storage Cutover

`scripts/db/manual_migration_fact_storage_tiers_v1.py` is an offline operator
tool using only `PG_DSN`. Without flags it inspects read-only. Execution requires
both `--execute` and `--writers-stopped`; it never stops services itself. Apply
the prior canonical and operational-rollup migrations first. Capacity planning
must allow both copies plus WAL; the tool does not remove the old copy.

For an already-ready older tiered layout, inspection reports missing book-prefix
tables as `book_prefix_metadata_required`, the canonical-source edge table as
`canonical_dependency_metadata_required`, or both as `proof_metadata_required`.
It creates nothing. Explicit execution and stopped-writer acknowledgement create
only the missing empty tables and their append-only guards in one transaction.
Startup refuses the missing tables; it cannot install this upgrade. Existing
Facts, storage placement, and page receipts are untouched, and no prefix is
presumed verified. A partially present prefix pair or an unfinished older cutover must
be inspected/completed before this upgrade; the command does not adopt it.

Preparation locks the old relation, refuses incoming foreign keys or dependent
views, moves it to `qt_fact_storage_cutover_v1.fact_versions`, blocks further
inserts, and creates clean current table definitions. A `copying` certificate
keeps runtime startup closed. Each bounded transaction copies an ordered page,
compares every canonical field against the immutable source, and commits its
resume cursor with the copied rows. Repeating the command resumes that cursor;
a failed page rolls back. Exact source/target/payload counts must match before
the certificate becomes `ready`. Readiness also checks storage enforcement.

The source remains fenced and intact for a separately reviewed rollback/cleanup.
Do not restart old code against the new layout. Before allowing new writes,
rollback can restore the retained source after removing only the new empty
catalog/copy and its projection; after new writes, restoring the old source alone
would lose those revisions and is prohibited. Never drop the retained source
until the complete rollout gate, including frozen-read equality, has passed.
The cutover and its migration tests are foundations: destructive retention stays
disabled until cold readers, archive admission, and the executor are validated.

## Canonical Archive Codec

The bounded `market.canonical_fact_archive.v1` codec preserves complete
canonical rows in Parquet/ZSTD. Its selection is always
`all_canonical_revisions.v1`; encoding does not select latest state, discard
invalidations, reconstruct facts, or change their acceptance/known-at clocks.
Envelope fields are typed columns, timestamps retain UTC microseconds, and
schema-owned payload/provenance/quality documents retain canonical JSON and
ordered child entries. Source identity, ingestion run, series dimensions,
version IDs, commit order, and existing hashes survive the round trip. The
PostgreSQL and archive paths share `canonical_storage` decoding and validation;
there is no archive-specific interpretation of a fact family.

Each object descriptor binds the exact byte checksum, ordered full-row content
fingerprint, row and logical-byte counts, first/last commit-and-ID cursor, and
per-series observation/known-at/acceptance bounds, source IDs, and payload
contracts. Its persisted JSON has a separate manifest hash. Reload rejects
changed descriptors and unsupported format/selection contracts. Files are
checked against their descriptor before any decoded rows are returned, with
schema, ZSTD, Parquet page-checksum, canonical envelope, content-fingerprint,
row-count, and index-bound verification. Encoding and publication both read
back their completed bytes; object-store acknowledgement alone is insufficient.

Default pages are limited to 10,000 rows, 64 MiB of logical content, and 128 MiB
of file/declared uncompressed Parquet data, with 512-row groups. Limits are
explicit codec inputs, not truncation policies: an oversized, duplicate,
unordered, malformed, or empty page fails and removes only its own staging
file. These limits bound one object, not a complete retention run.

This codec is a retention building block, **not retention admission**. It
preserves the lineage supplied in canonical provenance; it does not prove that
every referenced raw mapping/object exists. Manifest registration, raw-lineage
dependency/pin checks, hot/cold reader integration, resumable execution, and
actual hot-space reclamation remain separate lifecycle responsibilities.
Destructive canonical retention stays disabled until those boundaries and the
operator-run schema cutover are implemented and validated together.

`verify_canonical_fact_archive_rows` supplies the shared exact source-page
comparison for admission: it checks all columns, ordering, counts, bounds, and
content fingerprint against the independently verified object descriptor.
The lifecycle repository must choose that source page authoritatively; a
caller-supplied subset is not proof that a partition is completely archived.
Read-only object-store handles never create roots, publish, or delete objects.

## Causal Selection

For an evaluation time and frozen commit watermark, the canonical selector:

1. restricts to the required series and half-open observation window;
2. restricts to `market_commit_seq <= watermark`;
3. restricts to `known_at <= evaluation_time` when evaluating causally;
4. chooses the greatest visible revision per observation key;
5. excludes observations whose greatest visible revision is invalidated;
6. orders by schema-declared observation time/key and stable version identity.

This replaces numeric-, candle-, OI-, funding-, trade-, and feature-specific
selection paths. Schema codecs interpret payloads; they do not alter causal
visibility.

## Provenance And Gaps

The source relation retains provider, venue, source kind, adapter/transformation
version, and lineage. Envelope external keys and versioned provenance identify
the external feed/object/request, raw value or response hash, source positions,
finality/revision evidence, and the transformation applied.

Known-at is never reconstructed from an unrelated payload time. Missing clocks
remain missing with an explicit method/limitation. Funding time, attestation
time, valuation time, and source publication remain separate semantic fields.
Provider observation/publication clocks may lead QT's clock because of bounded
clock skew. QT therefore enforces `accepted_at >= received_at` and receipt-based
`known_at >= accepted_at`, but does not fabricate a causal ordering between an
external clock and `known_at`; the original values and skew remain evidence.

Gap evidence remains an append-only interval relation linked to series/source
and detection watermark. Gaps are frozen beside facts. Absence is not encoded
as a made-up payload.

## Acquisition And Collection

Historical acquisition remains explicit and default-deny. Dataset preparation
may request an authorized bounded acquisition only through the existing
operator contract. Cached complete coverage can satisfy the request without a
provider; a mutable read never causes acquisition.

Provider capability determines the mode per fact family:

- practical bounded history: acquire missing ranges, persist canonical Facts,
  then freeze;
- latest/current only: append every meaningful update through a durable
  restart-safe collector and record gaps;
- hybrid: backfill the proven range, record the boundary, then collect forward.

Collectors never overwrite latest state. A new update or correction appends a
Fact revision. No collector is enabled merely because a schema exists.

Chainlink AggregatorV3 scalar feeds use practical bounded historical acquisition
when archive RPC and phase history are available. Chainlink Multiple-Variable
Response feeds expose only their latest bundle through the proxy contract; QT
therefore classifies the selected reserve feed as current-only and accumulates
history with the durable scheduled collector. The checked-in manifest is
reviewed and enabled, but a collection definition is created disabled unless an
operator explicitly passes `--enabled`.

## Consumer Rules

- Dataset planners specify fact type/schema/dimensions and source policy, never
  provider endpoints.
- Indicators declare typed payload inputs or schema-owned scalar projections.
- Checks consume frozen typed projections/Indicator outputs and preserve
  selected Fact evidence hashes.
- Level 2 Checks initially consume only `market.bbo.v1` and
  `market.depth_band.v1` numeric `query_fields`, at exact bucket boundaries.
  `market.l2_book.v1` remains operational, archive-backed reconstruction input
  and is never admitted directly to a research Dataset.
- Observations derived from Checks retain dataset, schema, Fact, and result
  hashes without provider dependencies.
- UI, CLI, API, MCP, and reports render canonical projections; none calculate
  an alternate reconstruction.
- Provider comparisons may inspect provenance explicitly, but provider identity
  cannot choose payload meaning.

## Scalar And Structured Examples

A scalar reference observation remains a typed payload:

```json
{
  "fact_type": "market.reference_price",
  "payload_schema_id": "market.reference_price.v1",
  "payload": {"value": "118432.125", "raw_value": "118432125000", "unit": "USD"}
}
```

One reserve report remains one atomic observation:

```json
{
  "fact_type": "asset.reserve_state",
  "payload_schema_id": "asset.reserve_state.v1",
  "payload": {
    "report_id": "DE000NXTA018",
    "reserve_asset": "BTC",
    "reserve_quantity": "514.32323119",
    "unit": "BTC"
  }
}
```

The reserve payload contains no Chainlink address, chain ID, provider name, or
RPC detail. Those values remain in source identity and versioned provenance.
Frozen Dataset manifests pin the payload schema ID and contract hash, so the
same record replays without the provider adapter or endpoint.

## Hard-Cutover Rule

The migration may use temporary old/new comparison code only while writers are
stopped. The final repository contains no legacy readers, dual writes, fallback
tables/views, provider-specific research subsystem, or compatibility flags.
Historical schema codecs remain because frozen evidence references versioned
meaning; old physical storage does not.

See [ADR 0063](../decisions/0063-use-schema-registered-canonical-facts.md),
[Chainlink Structured Facts](CHAINLINK_STRUCTURED_FACTS.md),
[Canonical Fact Migration Discovery](../../engineering/canonical-fact-migration-discovery.md),
and [Canonical Fact Migration Backup](../../engineering/canonical-fact-migration-backup.md).

### Saved Storage policy and canonical archival

In a worker configured with explicit storage-maintenance limits, canonical
payload archival and historical-header movement use the same saved recent-days
window. Paused or missing saved policy cannot execute canonical archival, and
the saved policy cannot override disabled deployment execution gates. The archive
transaction and final reclamation handoff fence and recheck the policy revision,
movement switch and assigned archive filesystem. Policy changes require replanning;
they do not change Fact identity, causal selection or frozen Dataset binding.
Unconfigured/manual canonical retention retains its existing explicit policy.

### Bounded same-page prerequisite scheduling

Book and trade source-prefix preparation cap each newly committed proof at
2,000 contiguous receive ordinals. A longer prefix resumes from the last
committed ordinal; it is never treated as complete after one interval. Existing
larger certificates remain valid under their original verifier and descriptor
schema. The smaller interval bounds each lineage lookup while preserving
complete coverage, placement and byte checks, transaction rollback, dependency
holds, and the existing mapping/object/byte and five-second SQL limits. A timeout
still fails the current interval and retains earlier committed prerequisites.
This is a work bound, not a guarantee that every query fits its time budget.

A planner-selected `stage_page` action may commit at most 64 missing book or
trade prefix intervals for that same prepared page before returning to the
global planner. Each interval remains an independent `stage_next_page`
transaction and repeats the current partition lock, saved-policy witness,
hot-window, archive admission, durable cursor, source/dependency and budget
checks. Prepared source rows are reused only while their existing page key still
matches durable state. Multiple prefix advances are not grouped into one
transaction: existing counts do not establish commit time, while grouping would
hold locks longer and needs separate cumulative interval, mapping, object, byte,
elapsed-time, rollback and cancellation evidence before adoption.

The loop stops immediately when the page is acknowledged or source is exhausted,
and it does not begin another page without a fresh global plan. Cancellation,
statement timeout, run deadline, admission refusal and failure retain their existing
stop behavior and report any prerequisite commits completed earlier in that action.
Exhausting the 64-interval allowance returns bounded progress; a fresh global plan
may select the same unfinished page again and resumes from committed prefix receipts.

The global `max_steps_per_run` continues to bound planner-selected lifecycle
actions. Prefix intervals inside one `stage_page` action use this separate hard
allowance plus the unchanged run, statement, row, byte, mapping and object
limits. The allowance is per selected action, not a lifetime or per-run page cap;
with the configured 16 global steps, at most 1,024 same-page calls can be
attempted in one run, further constrained by the 600-second deadline. Fewer
calls may commit prerequisites because a page can publish or stop earlier. This
does not guarantee another page a turn within that run. It prevents individual
prefix commits from each consuming a global step while preserving independently
committed resume evidence; it is not permission for an unbounded loop or a
throughput claim.

### Historical book replay and disposable current state

Book replay reconciliation reads retained canonical snapshot/update identities
through the same hot/cold reader and lifecycle snapshot. Its terminal hash comes
from the last accepted canonical event in source-position order. The latest
immutable validity revision for that event's interval distinguishes a clean
close from invalidation: a matching clean close retains the last accepted replay
hash, while a matching invalidated close requires no valid terminal state.
Closure scope, last position/hash and closing position must agree with retained
canonical evidence. Incorrect hashes, missing event identities or inconsistent
terminal evidence fail reconciliation.

The mutable book_reconstruction_state row remains a current per-series
projection. A later collector session replaces it, and clean shutdown may clear
its live hash. Neither event changes the authority or readability of an older
session's immutable history. Replay no longer uses this disposable projection
as the historical terminal reference. No new history table, alternate reducer,
schema migration, hash rule or weakened archive verification is introduced.

Disposable coverage includes actual lease release and same-series session
rollover with later event times; preserved cold history and frozen results;
loss of the current projection; clean and invalidated terminal intervals; and
rejection of incorrect hashes, missing events and mismatched terminal evidence.


### Registered series discovery

`MarketDataStore.list_series_metadata` and `GET /api/candles/series/metadata`
return `market_series_metadata.v1`: registered series identities, types,
intervals, versions and dimensions only. They never scan accepted Fact rows or
claim counts, bounds, completeness or availability. Check requirement planning
and frozen-dataset resolution use this discovery method before their existing
source-bound window reads and gap checks. Registration alone never admits data.
The existing exact-count `/series` catalog remains compatible and explicit.
`qt data series --metadata-only` and `quanttrad://data/series` delegate to this
same backend contract; MCP does not maintain its own catalog or count cache.


Cache read instrumentation records application bytes by source/cache, copied
bytes, fills/hits/bypasses/evictions and `archive_cache_fill`, `archive_verify`,
`archive_decode`, and `archive_read` elapsed stages through the existing execution
control. These stages are nested: do not sum them as independent wall time.
Application read bytes are not physical disk I/O; OS cache and device counters
must be measured separately. Cache-hit reads still verify content and semantics.

### Bounded checkpoint-source hydration

Checkpoint admission retains its complete committed checkpoint set and exact
causal source identities. Source placement metadata groups additional identities
by their existing cold page. Each group admits the retained selected-row charge
plus one full-page decode against the unchanged page logical-byte limit; full
unselected page contents are released by the common reader before the next group.
The selected rows use the existing conservative sixfold document-size allowance.
This is a serialized working-set admission bound, not a measured RSS guarantee.

Cold source objects also join the same cumulative verification object/count/byte
budget as raw and checkpoint objects. Every group rechecks placement and runs the
existing hash, manifest, envelope and canonical-record validation. Missing or
ambiguous coverage, oversized individual pages, retained-row overflow, changed
bytes, cancellation and cumulative object-budget exhaustion still refuse
admission. The checkpoint scope/state and source revision/known-at checks are
unchanged. Other source-closure callers retain their aggregate preflight.

This permits a checkpoint closure spanning several individually admissible cold
pages without raising global limits, splitting historical pages, replacing old
receipts, dropping dependencies or changing retention/scientific behavior.

### Configurable final reclamation handoff budget

`canonical_retention.max_handoff_seconds` (environment
`QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_HANDOFF_SECONDS`) defaults to 10 and
accepts integers from 1 through 60. The same upper bound applies to direct
reclaimer limits. It bounds the existing cooperative final handoff separately
from `max_run_seconds`; increasing the overall run allowance alone does not
increase this final allowance. The executor retains the at-most-1000ms statement
timeout and the enclosing run/cancellation checks. This is not a hard
commit/fsync or publication-delay guarantee.

A longer handoff permits a longer canonical-publication pause under the existing
exclusive lifecycle and SHARE table fences, and can delay new protected reads
and pins. Change it only with an explicit disruption allowance and observe
collector recovery. No bound overrides integrity, freshness, saved history
policy, pin protection, archive mount/free-space checks, NOWAIT admission or
transaction rollback. A read-only profile cannot establish fenced/DROP duration.
Retain the previous settings for guarded recovery after an unsafe activation or
new unsafe failure. An approved operating configuration remains installed after
a successful cleanup; ordinary budget exhaustion does not silently revert it.


### Operating reclamation budgets without rebuilding a release

The dedicated maintenance worker reads the following existing environment-backed
`market_data_lifecycle.canonical_retention` settings at process startup:

| Environment variable | Field | Strict integer range |
| --- | --- | --- |
| `QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_VERIFICATION_OBJECTS` | `max_verification_objects` |1..100000 |
| `QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_VERIFICATION_BYTES` | `max_verification_bytes` |1..1099511627776 |
| `QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_VERIFICATION_PAGES` | `max_verification_pages` |1..100000 |
| `QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_HANDOFF_SECONDS` | `max_handoff_seconds` |1..60 |
| `QT_MARKET_DATA_LIFECYCLE_CANONICAL_MAX_RUN_SECONDS` | `max_run_seconds` |1..3600 |

An operator can change the supported private environment configuration and use
the existing admitted deployment runner to recreate only `storage-maintenance`
with `--no-deps --no-build --pull never`. No source change, image build or new
code release is required for later limit changes within these reviewed bounds.
This is a targeted worker restart, not hot reload: settings are cached in process
and the supervisor retains its startup policy. Editing the environment alone or
calling a settings-cache helper elsewhere does not change the running supervisor.

Before restart, establish exclusive deployment ownership and absence of active
storage handoff, recovery/backup and coordinated research work. Preserve original
private bytes and permissions, render/compare the complete Compose configuration,
then verify the new worker's effective policy and unchanged non-maintenance
containers, release identity, limits file, floors, cadence and single-worker
ownership. Do not print credentials from the rendered configuration. A longer
final budget can delay publication; observe the actual fence/waiters and collector
recovery, rather than interpreting an allowance as a measured pause guarantee.

The reviewed operating profile is32768 distinct verification objects per partition,
4294967296 verification bytes,1000pages,60seconds final handoff and600seconds overall.
The byte/page bounds are unchanged. The object allowance covers the measured four
complete partition catalogues (peak18474objects), not the entire unsized backlog.
Fresh whole-partition integrity/dependency/pin/placement verification is still
required for every reclamation. The saved hot-history policy, reserve floors,
resource cancellation, scheduling and concurrency protections remain unchanged.

## Prospective managed L2 sessions

[ADR 0086](../decisions/0086-manage-l2-by-session-position.md) applies only to
explicitly bound sessions. The release has no automatic enrollment. Resolve
old opaque versions through the existing hot and cold indexes. A new
`l2p1_` version encodes the session, connection epoch, receive ordinal and
event ordinal. Verify its exact position in the immutable accepted subset.
A control record inside a segment's range need not be an accepted event.

For a market response, preserve all accepted book revisions in the declared
observation window, including unnamed intervening events. Use the immutable
instrument and series, and the source only when specified. Search both
legacy pages and managed segments. Check each event's commit and knowledge
time against the response before merging in canonical revision order.
Across overlapping windows, charge each managed segment once against the
shared logical byte allowance. The directory records the encoded logical
size of the header and accepted rows. Verify that count on decode before
exposing any records.

For an already active cold database, the explicit operator functions in
`scripts/db/manual_migration_book_segments_v1.py` prepare the schema before
any managed session. Do not repeat the initial cold conversion or apply
these changes at runtime. Preserve the existing cold authority and all
four archive reference triggers.

1. Confirm the old release, database system identifier/OID and active
   history placement. Commit `reserve_ids` against that identity in its
   own transaction. Its two `NOWAIT` locks install the model checks
   without scanning history. New generic hot and cold IDs must immediately
   exclude the reserved prefix. If busy, roll back and retry later.
2. Call `validate_ids` separately for `fact_identities` and
   `cold_fact_locators`, committing each before continuing. Budget a
   full read per unchecked table while regular DML can proceed. Coordinate
   with maintenance and cap the statement time for the operating window.
   A cancelled scan restarts only that unchecked table. Stop on a collision
   and preserve the original IDs. Never promote a name-only or unvalidated
   constraint.
3. Hold all application clients, including the maintenance worker. On the
   retained connection of `close_database_fence`, commit `change_schema`
   in one transaction. It requires the exact prior trigger function,
   creates five empty tables from the models, follows locator placement
   for the directory and uses the database default for the hot body.
   Verify the committed model, placement and dependency bindings before
   `reopen_database_fence`. Keep clients held until the compatible release
   is selected. Old and new startup checks require different function
   bodies. A worker-only rollout across this change is unsafe.
4. Before binding, the same fence and `change_schema(reverse=True)` can
   restore the prior function and remove only those five empty tables.
   Namespace reservations remain compatible with the old release. Confirm
   the prior bindings before reopening. After any binding, even before the
   first frame, preserve all evidence and use a managed-compatible release.
   Schema readiness grants no admission or deployment authority.

The database keeps the session binding, one ordered directory row per raw
manifest and a certificate for its exact digest and verifier. These durable
relations require registered history placement in the cold layout, including
TOAST and indexes. Count the encoded membership vector in capacity estimates.
The separate `market.book_quote_decisions` hold follows the same history
placement and immutable mutation guard. It preserves a verified input and
a committed result for each bounded quote decision, including empty ones.
Both stay with the retained session. Its primary key serves exact retries
and restart. Source certification never consults it. See the
[market structure contract](MARKET_STRUCTURE_DATA_PLANE.md) for scope.

Only the dated hot body retires. The existing maintenance worker publishes
the same bytes to the archive and verifies them against the original raw
evidence and checkpoints. Within one publication visit, reuse only the
immediately preceding valid book when its complete receipt matches the
current certified predecessor in the same epoch and that predecessor
contains no new checkpoint. Cross a new checkpoint by restoring its
persisted validity opening, typed levels and source tail. Discard the
in-memory continuation on every yield or failure.
Read back the destination and compare it byte for byte with the decoded,
digest-bound source. A single day receipt changes visibility for the
generic pages and all book segments, even for a day with no generic records.
The last transaction must still confirm coverage, current objects, authority,
pins and placement. A failed lock or file check leaves the hot owner intact.
The subsequent identity cleanup applies to previously registered versions.

The session binding holds every original raw manifest for replay, including
trailing controls. The compaction planner excludes exactly those definition
and session pairs before applying its candidate limit. A replacement would
add a second mapping for every frame while the original must remain. Earlier
unbound sessions of the same definition stay eligible under the usual rules.
Existing placements, compaction lineage and expiry checks are unchanged.

Exact position reads and one-manifest research replay under `READ COMMITTED`
fetch ownership, digest, contract and any hot bytes in one statement. A
read-only savepoint releases just that query's new locks before the reader
decodes the bytes or replays the book. A handoff can then proceed during
CPU work. The reader still verifies the captured digest, directory and
contract. Each later lookup resolves the current owner again. Earlier
caller locks, stronger snapshots, general time-range scans, writes and
maintenance certification retain their transaction boundaries.

A full session replay at `READ COMMITTED` fixes the ordered manifest IDs,
digests, storage days and starting positions in one directory cursor.
Each manifest uses the same buffered read. The cursor excludes later
appends. A handoff between two reads may change where the bytes come from,
while a missing or changed manifest fails the replay. This also covers
depth calculations whose requested prefix lacks a certificate.

The day plan reports book counts and bytes separately from generic pages.
It can reject an oversized minimum. Only the distinct current-object pass
can admit the whole scope. Never infer physical space from a row count.
