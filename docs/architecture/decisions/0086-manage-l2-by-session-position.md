---
component: adr-managed-l2-session-position
subsystem: data
layer: decision
doc_type: adr
status: accepted
tags:
  - market-data
  - persistence
  - replay
code_paths:
  - portal/backend/service/market/continuous_stream_collector.py
  - portal/backend/service/storage/repos/market_structure.py
  - portal/backend/service/market/canonical_retention.py
---
# ADR 0086 · Manage prospective Level 2 history by session position

Accepted for engineering on 2026-12-20. Production activation is withheld.
The [system contract](../../contracts/platform/00_system_contract.md#recorded-market-evidence-and-requested-computations)
and [execution contract](../../contracts/platform/02_execution_playback_contract.md#certified-order-books)
own observable behavior.

## Why change the writer first

The December 20 inventory estimated 118.86 million eligible versions.
Book events accounted for 66.9% and three book feature families 24.5%.
November 6 serving preparation alone sustained 17.9 versions/s against
about 59/s of mixed intake in a later week. These are different workloads.
Waiting for an empty queue under continued old admissions has no demonstrated
completion path. Preserve [ADR 0085](0085-authoritative-cold-canonical-history.md)
and its one authority transition. Change what new sessions admit.

## Record the source before releasing the spool

One immutable binding assigns a fresh session to a single series,
definition, product, reconstruction and delivery policy. Fenced admission
owns the original connection epoch, receive and event ordinal. For these
sessions only, a reversible reserved ID and checked exact accepted positions
replace [0070](0070-separate-global-fact-identity-from-dated-headers.md)'s
per-event registry. Never infer membership from a range. Managed changes
are atomic and uncorrectable. Confirm exact retries and reject changed
overlaps, stale owners, supplied reserved IDs and ambiguous gaps.
Reconnect creates an epoch, never a new interpretation of retained data.

Reuse [0053](0053-use-tiered-market-structure-archive-and-replay-boundary.md)'s
verified raw objects, mappings, full prefix and tail protection. A bounded
accepted segment adds original clocks, actual commits, typed updates,
rejects, duplicates, before/after controls, validity, quality and checkpoint
evidence. Preserve ordered decisions even with zero accepted events.
The fenced transaction commits membership, completion and state together.
Release the spool only afterwards. A crash reuses the committed result or
replays unacknowledged evidence without inventing earlier acceptance.

## Keep delivery promises distinct from source certification

Current book health and checkpoints continue. Default future best quotes,
depth and response to explicit requests only after resolving live delivery
promises. Keep any unresolved promise. A missed delivery cannot be
reconstructed as an actual delivery. Under [0069](0069-use-producer-owned-range-evidence.md),
bracket quiet ranges with verified transport, validity and processing
evidence. A missing calculation says nothing about a missing frame.
Replay the pinned parser and reducer, reconcile every source decision and
checkpoint continuation, and bind the verifier, exact inputs and terminal
state. Preserve [0058](0058-use-replay-certified-execution-book-tapes.md)
for prior tapes. Only newly bound sessions may certify independently of
unpromised features. Counterfactual research must never alter the original
feature contract or its fingerprints. No automatic promotion service.

## Finish the finite old cohort

Install compatible readers and recovery before switching one series at a
fresh session. Close the predecessor, retain outstanding claims, record
its last committed position and require a fresh valid snapshot. Reconcile
predecessor spools under their own binding. After any new-format evidence,
rollback requires a compatible reader and writer. Never dual-write.
One worker owns both encodings in the same oldest-first mixed-day scope.
Keep old IDs, exact indexes, frozen references and tape obligations.
Use versioned immutable evidence where valid. Retain [0084](0084-reuse-current-byte-bound-archive-evidence-within-one-run.md)
current byte checks, current holds, pins and placement and atomic handoff.
Oversized or stale scopes stay hot. Only matching retired identities may
be pruned. Verify zero residual rows separately from physical space.

## Evidence required before activation

Demonstrate namespace exclusion, failed admission recovery, overlapping and
cross-epoch positions, exact hot/cold parity, immutable freeze and tape
replay, full mixed-day transfer and committed cleanup on isolated storage.
Prove loaded positive margin, sufficient temporary capacity and clearance
of the largest scopes before early activation. Account for all indexes,
raw custody, ordinary maintenance, ongoing intake and concurrent research.
Report 10x gross covered history separately from sustainable operation.
A shared mapping index move needs independent operational approval.
Remove superseded managed admission once all old work is reconciled.
Historic readers remain. No generalization to other families is implied.
