---
phase: 01-stream-contracts-and-client-surface
plan: 02
subsystem: streams
tags: [rust, tokio-broadcast, bounded-fanout, backpressure, fused-stream]
requires:
  - phase: 01-01
    provides: lazy operation and stream facade foundations
provides:
  - Independent bounded Source views with explicit lag counts
  - Continuing default delivery and strict-on-lag fused adaptation
  - Typed capacity validation and producer saturation outcome
affects: [phase-2-transport, relay-pool, shared-connections]
tech-stack:
  added: []
  patterns: [validated non-zero capacity, bounded broadcast fan-out, strict loss adapter]
key-files:
  created: []
  modified: [src/streams/read.rs, src/streams/multicast.rs, src/streams/mod.rs]
key-decisions:
  - "Capacity is validated with a NonZeroUsize-backed public value before Tokio channel construction."
  - "Strict loss semantics are an opt-in adapter, leaving the default loss-reporting stream resumable."
  - "Concrete multicast implementations remain crate-internal while public callers receive capability contracts."
actuals:
  tokens: 2429
  tasks: 2
  commits: 5
requirements-completed: [STRM-03, STRM-04, REL-02]
duration: 6min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 2: Bounded Multi-Listener Delivery Summary

**Independent Tokio broadcast views now report exact bounded loss, resume by default, and optionally fuse after the first lag error.**

## Performance

- **Duration:** 6 min
- **Completed:** 2026-08-31
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments

- Added typed non-zero capacity validation and a producer-side saturation outcome distinct from delivery lag.
- Added a named strict-on-lag adapter that yields the first lag error once and remains fused thereafter.
- Implemented `Source` for bounded multicast with independent cursors and deterministic slow/fast consumer tests.
- Kept multicast, latest-value, and replay implementations behind the crate boundary while exporting only contracts.

## Task Commits

1. **Task 1 RED: Lock public read contracts** - `6b039eb`
2. **Task 1 GREEN: Define bounded read contracts** - `af021f1`
3. **Task 2 RED: Prove bounded fan-out behavior** - `db32cfe`
4. **Task 2 GREEN: Implement bounded independent fan-out** - `6fa6cc7`
5. **Task 2 refactor: Keep concrete implementations internal** - `8e22446`

## Files Created/Modified

- `src/streams/read.rs` - Capacity, admission, lag, source, and strict-stream contracts plus unit tests.
- `src/streams/multicast.rs` - Fallible bounded multicast construction, `Source` implementation, and deterministic fan-out tests.
- `src/streams/mod.rs` - Minimal public read-side exports and crate-internal concrete source exports.

## Decisions Made

- Used a validated capacity value so zero cannot reach `tokio::sync::broadcast::channel` through the public constructor.
- Kept default streams recoverable after lag and made strict termination a separately named adapter.
- Preserved legacy crate-internal constructors for existing modules while making the external construction path typed and fallible.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## Verification

- `cargo test --lib streams::read -- --nocapture` - passed (3 tests).
- `cargo test --lib streams::multicast -- --nocapture` - passed (11 tests).
- `cargo test --lib` - passed (80 tests).
- `cargo check --lib` - passed without warnings.

## User Setup Required

None.

## Next Phase Readiness

The bounded read contract is ready for driver lifecycle and relay operation layers to consume.

## Self-Check: PASSED

- All three declared key files exist.
- All five TDD/task commits are present in git history.
- Targeted tests, complete library tests, and library compilation pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
