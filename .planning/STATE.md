---
gsd_state_version: "1.0"
milestone: v0.1.0
current_phase: 2
current_phase_name: Demand-Driven WebSocket Lifecycle
status: planning
stopped_at: "The Rust slop gate checks ordinary comments and passes with no findings."
last_updated: "2026-12-23T12:20:49Z"
last_activity: 2026-12-23
last_activity_desc: "Quick task 261223-i7u added Rust comment checks and cleaned up redundant comments"
state_head: 8c4ae86e6b2cc73a1bcda3a145594942b66e1d97
progress:
  total_phases: 5
  completed_phases: 4
  total_plans: 35
  completed_plans: 35
  percent: 80
---

# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-08-29)

**Core value:** Rust developers can compose reliable Nostr relay operations as lazy streams whose demand, connection lifetime, reconnection, cancellation, and backpressure behavior are explicit and predictable.
**Current focus:** Phase 04 — Pool and Multi-Relay Composition

## Current Position

Phase: 2 — Demand-Driven WebSocket Lifecycle
Plan: Not started
Status: Ready to plan
Last activity: 2026-12-23 — Quick task 261223-i7u extended the Rust slop gate to ordinary comments.

Progress: [████████░░] 80%

## Performance Metrics

**Velocity:**

- Total plans completed: 26
- Average duration: -
- Total execution time: 0.0 hours

**By Phase:**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| 01 | 17 | - | - |
| 03 | 5 | - | - |
| 04 | 4 | - | - |

**Recent Trend:**

- Last 5 plans: -
- Trend: -

**Per-Plan Metrics:**

| Plan | Duration | Tasks | Files |
|------|----------|-------|-------|
| Phase 01 P01 | 8min | 2 tasks | 3 files |
| Phase 01 P02 | 6min | 2 tasks | 3 files |
| Phase 01 P03 | 8min | 2 tasks | 2 files |
| Phase 01 P04 | 4min | 2 tasks | 5 files |
| Phase 01 P05 | 4min | 2 tasks | 6 files |
| Phase 01 P06 | 2min | 2 tasks | 8 files |
| Phase 01 P07 | 1min | 2 tasks | 5 files |
| Phase 01 P08 | 3min | 2 tasks | 5 files |
| Phase 01 P09 | 6min | 3 tasks | 8 files |
| Phase 01 P10 | 4min | 2 tasks | 4 files |
| Phase 01 P11 | 3min | 2 tasks | 6 files |
| Phase 01 P12 | 8min | 2 tasks | 1 files |
| Phase 01 P15 | 10min | 3 tasks | 3 files |
| Phase 01 P16 | 3min | 2 tasks | 2 files |
| Phase 01 P17 | 4min | 2 tasks | 1 files |
| Phase 02 P04 | 8min | 3 tasks | 2 files |
| Phase 02 P05 | 10min | 2 tasks | 4 files |
| Phase 03 P01 | 15min | 2 tasks | 2 files |
| Phase 03 P02 | 20min | 2 tasks | 9 files |
| Phase 03 P03 | 5min | 2 tasks | 6 files |
| Phase 03 P04 | 3 min | 2 tasks | 3 files |
| Phase 03 P05 | 6min | 2 tasks | 3 files |
| Phase 04 P01 | 8min | 2 tasks | 5 files |
| Phase 04 P02 | 10min | 2 tasks | 4 files |
| Phase 04 P03 | 14min | 2 tasks | 5 files |
| Phase 04 P04 | 24min | 3 tasks | 4 files |

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.

- v0.1.0 is a client-only stream and relay-pool release; reactive event-store requirements remain deferred to v0.2.
- Phases follow dependency layers from stream contracts through transport, protocol, composition, and packaged release validation.
- Connections are demand-driven, queues are bounded, and lifecycle or loss outcomes remain typed and observable.
- [Phase 01]: Capacity is validated with a NonZeroUsize-backed public value before Tokio channel construction.
- [Phase 01]: Strict loss semantics are an opt-in adapter, leaving default delivery resumable.
- [Phase 01]: Shutdown is a cloneable AtomicBool-plus-Notify control outside bounded work queues.
- [Phase 01]: DriverStopped remains lifecycle-only; awaiting Driver confirms cleanup.
- [Phase 01]: The observable-store implementation remains deferred wholesale to v0.2 rather than being adapted to Phase 1 stream contracts.
- [Phase 01]: Facade, memory, model, and demo references remain for dependency-ordered removal in later Phase 1 plans.
- [Phase 01]: The exploratory relay server and filesystem/process backends remain deferred rather than being repaired for v0.1.
- [Phase 01]: The relay registry retains only the client NIP-01 protocol boundary for later protocol work.
- [Phase 01]: Deferred executable and benchmark sources are removed rather than repaired against the v0.1 client facade.
- [Phase 01]: The WebSocket client demo remains intact for the registry migration owned by Plan 10.
- [Phase 01]: Deferred memory indexes and the functional model harness are removed wholesale rather than adapted to the v0.1 client surface.
- [Phase 01]: Event/filter domain values and the four model implementation files remain for their explicitly assigned follow-up boundaries.
- [Phase 01]: Deferred model projections are removed wholesale rather than adapted to the v0.1 client surface.
- [Phase 01]: The crate facade retains event values and stream contracts while removing every store, memory, and model public name.
- [Phase 01]: Connection setup validates configuration and WebSocket URLs before allocating driver resources.
- [Phase 01]: Driver shutdown emits one scoped ConnectionEvent::Cancelled to live receivers; primitive drop remains silent.
- [Phase 01]: Protocol parent-signal contracts live with the retained client protocol after removal of the generic socket adapter module.
- [Phase 01]: Common root stream exports are limited to Source, Driver, and StreamError; retained client layers remain available through canonical modules.
- [Phase 01]: The executable registry retains only the WebSocket client demonstration.
- [Phase 01]: The published package identity is rustic-applesauce, and all retained compiled imports and doctests use rustic_applesauce.
- [Phase 01]: Dependencies exclusive to removed benchmark, memory, and model code are absent from the direct and resolved Cargo graph.
- [Phase 01]: Release documentation describes only the retained client-facing crate and explicitly excludes deferred experimental layers.
- [Phase 01]: The Phase 1 probe audit is a nine-row ledger paired with one executable full-quality command.
- [Phase 01]: Operation streams subscribe before sampling the current epoch and retain epoch-checked sends.
- [Phase 01]: Failed nonblocking REQ CLOSE cleanup escalates through driver shutdown for typed cancellation visibility.
- [Phase 01]: Epoch-aware request success is acknowledged only by the transport epoch that admitted the frame.
- [Phase 01]: Multiplex delegates its atomic subscription and snapshot operation to the inner typed socket unchanged.
- [Phase 01]: Publish success and connection loss are correlated only with the epoch that admitted the EVENT.
- [Phase 01]: REQ drop cleanup remains inert until the first request admission succeeds.
- [Phase 02]: A terminal transport may reconstruct only after a newly acquired operation lease remains live through cooldown.
- [Phase 02]: Only RFC 6455 code 1000 is a clean remote completion; local close is bounded by WebSocketConfig::close_timeout.
- [Phase 02]: Connection lifecycle safety is enforced by finite tree ownership and channel disposal, not public correlation counters.
- [Phase 02]: Relay request and publish streams terminate on their owning transport tree; retry is an explicit new operation.
- [Phase 03]: Live subscription activation allocates its ID, routing view, and cleanup guard only on first poll.
- [Phase 03]: Relay NOTICE and decode failures use a separate relay-wide diagnostic source.
- [Phase 03]: Factory retry preserves prior values and reconstructs fresh state only for caller-selected errors.
- [Phase 03]: Finite request deadlines cover the full activation and do not reset on EVENT values.
- [Phase 03]: Shared operation generations reset immediately after termination or zero demand.
- [Phase 03]: Convenience publishing performs one atomic attempt and treats post-admission disconnect as indeterminate.
- [Phase 03]: Explicit publish retry remains available only through the atomic factory with documented duplicate risk.
- [Phase 03]: REQ validation is shared by encoding, operation factories, legacy streams, and typed socket admission.
- [Phase 03]: Finite request EOSE attempts CLOSE before the terminal value is observable.
- [Phase 03]: Reply-view exhaustion is terminal for admitted REQs and indeterminate for admitted EVENTs.
- [Phase 04]: Relay identity preserves path/query spelling while normalizing only structural WebSocket URL fields.
- [Phase 04]: PoolDriver uses an explicit aggregate waker so pending children and map changes cannot spin or orphan drivers.
- [Phase 04]: complete_when owns two views of one immediate-reset Shared generation and exposes ShareError at its boundary.
- [Phase 04]: Replay-latest is an opt-in ShareConfig mode whose snapshot and live receiver are established under one generation lock.
- [Phase 04]: TaggedMerge uses StreamMap and dedup_lru_by accepts a caller-controlled optional-key extractor.
- [Phase 04]: Group values retain RelayIdentity before merge and deduplication.
- [Phase 04]: Dynamic membership shares replay-latest demand while each operation owns its child tree.
- [Phase 04]: Whole request deadlines emit one group-level timeout instead of synthetic per-relay cancellations.
- [Phase 04]: Each pooled handle captures its effective bounded operation capacity and validates derived overrides.
- [Phase 04]: Group completion latches are activation-local and completion is applied before the outer request timeout.
- [Phase 04]: Fixed and dynamic finite group requests compose tagged deduplication through OperationSpec::complete_when before the outer timeout.

### Pending Todos

None yet.

### Blockers/Concerns

- Phase 1 begins from a currently over-broad module graph; deferred experimental code must be removed without losing validated event/filter semantics.
- Lifecycle, epoch, cancellation, and bounded-delivery behavior require deterministic state-machine tests before higher layers rely on them.

## Deferred Items

| Category | Item | Status | Deferred At | Milestone |
|----------|------|--------|-------------|-----------|
| Event store | STORE-01 through STORE-05 | Deferred | Roadmap creation | v0.2 |

## Session Continuity

Last session: 2026-12-23T12:20:49Z
Stopped at: All 576 Rust files pass the shared slop gate, including comment checks.
Resume file: .planning/quick/261223-i7u-detect-and-clean-up-low-value-rust-comme/261223-i7u-SUMMARY.md

## Quick Tasks Completed

| ID | Description | Completed |
|----|-------------|-----------|
| 260906-nbr | Reconcile Phase 04 SUMMARY commit metadata against actual per-plan Git history so verify-work can proceed | 2026-09-06 |
| 260907-g90 | Rewrite README.md as a quick, simple overview of the library and its features, with streaming examples in pseudo-Rust | 2026-09-07 |
| 261221-q6e | Port Applesauce, verify parity and coverage, and open [PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) | 2026-12-21 |
| 261222-0qb | Build and verify the outbox feed example in [PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) on top of #2 | 2026-12-22 |
| 261222-35t | Add Sigport remote sign-in, read-only npub access and verify real public feeds for [PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) | 2026-12-22 |
| 261222-h9d | Show real profile photos for the shared Outbox reader in [PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) | 2026-12-22 |
| 261223-cx7 | Remove the default Cargo demo CLI | 2026-12-23 |
| 261223-gai | [Add local and CI Rust slop checks](./quick/261223-gai-add-rust-slop-gates-for-local-and-ci-che/261223-gai-SUMMARY.md) | 2026-12-23 |
| 261223-h93 | [Clear the Rust slop findings in relay and transport code](./quick/261223-h93-deslop-rustic-applesauce/261223-h93-SUMMARY.md) | 2026-12-23 |
| 261223-i7u | [Check and clean up inline Rust comments in PR #15](./quick/261223-i7u-detect-and-clean-up-low-value-rust-comme/261223-i7u-SUMMARY.md) | 2026-12-23 |
