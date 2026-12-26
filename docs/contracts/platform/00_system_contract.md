# System Contract

## Purpose

Define non-negotiable platform behavior shared by QuantLab, Strategy preview, Bot runtime, and Playback.

## Core Invariants

1. Live-equivalent evaluation: behavior is valid under sequential candle arrival.
2. Layer integrity: research, decision, and execution responsibilities stay separated.
3. Known-at causality: derived artifacts are usable when `known_at <= evaluation_time`.
4. Determinism: fixed inputs/params/versions produce stable outputs.
5. Explainability: artifacts and decisions must be auditable.

## Market Time And Evaluation Time

Market observation time identifies an event or interval. Historical availability
and QT import/acceptance time answer different questions: importing an April
observation in September does not replace a provider-established April
availability timestamp. Inferred availability remains explicitly labeled.
Consumers preserve these clocks rather than substituting observation or import
time for `known_at`.

A Check definition owns its evaluation trigger independently of its market
sampling rule. A registered trigger may evaluate when all declared required
inputs become causally available. It must retain the observation identity,
select revisions visible at that decision, and emit at most one decision per
sample under that rule. Later corrections cannot revise an earlier decision.
A missing input is unresolved evidence, not an invented timestamp or value.
Outcome price observations must be at or after the decision; they cannot imply
an earlier execution. Historical definition versions retain their pinned rules.

Explicit retrospective Checks may compare completed historical observations using
later-received frozen revisions at a declared analysis cutoff. Such a method
must preserve actual publication, receipt and known-at provenance, label sample
time independently of historical decision time, and prohibit point-in-time
predictive, backtest-certified or scientific-certification claims. This is
descriptive conditional association only; causal consumer selectors and trading
timelines retain the known-at invariant above. Historical versions remain fixed.

## Layer Ownership

An explicit saved-score Check may consume exact persisted eligible Check
result/evidence references through the existing research repository boundary.
It binds the complete source identities in `saved_check_evidence`, validates
their original definitions, scopes, provenance and integrity, and loads no
market inputs or providers. Original fold training membership requires its
ordered clock hash and count plus retained availability custody; audit rows
alone are insufficient. Such attribution retains all saved losses and missingness,
does not refit models, and grants no prediction, promotion or execution authority.
Historical Check definitions and evidence hashes remain unchanged.

- QuantLab: research and indicator exploration.
- Strategy: decision logic from indicator outputs.
- Bot: execution realism, fills, risk, costs, and lifecycle outcomes.

## Operator-Surface Authority

Platform, runtime, and service contracts own lifecycle, market-data, collector,
research, report, strategy, and execution truth. Operator and browser surfaces
own presentation, browser-local interaction state, and composition of typed read
models only.

The Frontend V2 primary rooms, Overview and Studies, are read-only.
Bot runs and Collectors are directly named secondary read views; existing
Operations deep links remain compatibility routes. Their
adapters use GET, SSE, or equivalent read contracts and must not start runs,
mutate research or strategies, operate collectors, or write lifecycle state. A
displayed command remains copy-only unless an independently owned operator
surface explicitly executes it.

The separately owned V2 Settings > Storage surface may enroll prepared drives
and review storage policy through the backend storage-management contract.
Role selection is a request, not evidence of physical placement or completed
migration. Overview, Studies and secondary inventories remain read-only.
Storage and Appearance are reached through the bottom Settings area on desktop
and narrow screens. Navigating away or cancelling a page read never cancels a
scientific job. Read-only saved-record exports disclose excluded raw inputs and
do not acquire source data, replay research or grant redistribution rights.

Frontend code must render lifecycle, health, readiness, coverage, and diagnostic
states emitted by their owning backend contracts. It must not infer those states
from cache presence, enabled flags, recent timestamps, database-shaped payloads,
provider responses, or locally joined subsystem data. Empty, partial, stale,
unavailable, invalid, and failed reads remain distinct visible states.

Where an operator mutation is separately supported, the surface invokes the
owning backend action contract and remains non-authoritative. Confirmation in
the UI does not bypass server-side admission, preconditions, fencing,
idempotency, audit, or authorization.

Collector lifecycle is owned exclusively by `CollectorOperationsService`.
Frontend, CLI, and MCP consumers must not derive lifecycle from collector
tables, mutate those tables directly, create executable collector definitions,
or introduce provider-specific operational behavior.

Dormant or unsupported mutation paths fail loud. A frontend route, control, or
locally cached object cannot become product authority merely because it exists.

## Userflow Continuity

Artifacts move forward semantically:
indicator outputs -> strategy decisions -> bot execution -> playback inspection.


## Research interpretation publication

Research Memory Studies hold questions and scope; hypotheses hold testable
claims and Observations hold findings under existing admission rules. A published
summary is an immutable question-owned interpretation revision with exact
server-resolved evidence and historical reasoning/relationship context. It is
not a Campaign, separate research engine or scientific authorization. Generic
JSON writes cannot claim publication. Corrections append revisions, preserving
prior citations. Complete references do not certify statistical validity,
causality, profitability, trading permission or actual replay/recovery.
See [Research Memory Boundary](../../architecture/research-memory/RESEARCH_MEMORY_BOUNDARY.md#question-owned-interpretation-publication).

Bounded static images may be attached to exact durable Check evidence or a
published Study interpretation. QT retains image bytes and source identities on
its database boundary, separately from scientific payloads and immutable
publication history. Images are presentation evidence; attachment does not
execute research, revise results or establish scientific certification. V2
displays them through read-only contracts.

A derived Study report may explain an exact interpretation revision through a
bounded prebuilt inert HTML attachment on the existing Study persistence
boundary. It retains source/build/evidence provenance, does not execute source
in production or alter scientific results, and remains separate from the static
image contract. The private read-only Report view is sandboxed, revision-bound,
and reversible to the original Summary; later interpretations visibly stale
earlier reports. See the [report pilot boundary](../../architecture/research-memory/RESEARCH_MEMORY_BOUNDARY.md#derived-quarto-study-report-pilot).

## Recorded market evidence and requested computations

QT must distinguish what a provider sent, what QT accepted or rejected,
what a consumer actually received and what a researcher computes later.
A managed book event retains its logical identity, source order, original
availability and exact acceptance evidence across changes of storage.
A request for recorded history may never substitute a new computation.
A requested computation pins its inputs, quality, rule and cutoff. It may
claim simulated availability only under an admitted timing rule and must
keep actual production and delivery times distinct. Preserve existing
frozen outputs, native candle sourcing and per-series commit ceilings.
See [managed L2 history](../../architecture/decisions/0086-manage-l2-by-session-position.md).
