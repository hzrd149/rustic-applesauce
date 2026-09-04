---
phase: 03-typed-single-relay-operations
plan: 03
subsystem: relay-protocol
tags: [rust, streams, nostr, nip-01, replay-safety]
requires:
  - phase: 03-typed-single-relay-operations
    provides: inert typed request factories and generic factory composition
provides:
  - exactly correlated typed publish acknowledgements
  - single-attempt convenience publishing with indeterminate-loss classification
  - documented explicit retry with duplicate-side-effect warnings
affects: [relay-pool, multi-relay-composition, public-api]
actuals:
  tokens: 6843
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [view-before-send, immutable-event-id-correlation, explicit-risky-retry]
key-files:
  created: []
  modified: [src/relay/protocol.rs, src/relay/mod.rs, src/lib.rs, README.md, src/demos/relay_common.rs, src/demos/relay_websocket.rs]
key-decisions:
  - "Convenience publishing performs one atomic attempt and never infers retry safety from an acknowledgement or transport state."
  - "A disconnect after EVENT admission is indeterminate because remote persistence cannot be disproved."
  - "Explicit retry remains available only through the public atomic publish factory and carries a documented duplicate risk."
requirements-completed: [NIP1-05, NIP1-07]
duration: 5min
completed: 2026-09-04
status: complete
---

# Phase 3 Plan 3: Replay-Safe Typed Publishing Summary

**Exactly correlated NIP-01 publish acknowledgements with typed failure phases, one-attempt convenience semantics, and explicit duplicate-risk composition**

## Performance

- **Duration:** 5 min
- **Started:** 2026-09-04T16:23:05Z
- **Completed:** 2026-09-04T16:27:56Z
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments

- Added `PublishAck` and `PublishError` with distinct admission, capability, lag, cancellation, definite transport, indeterminate post-admission loss, and timeout outcomes.
- Rebuilt `Relay::publish` as a cloneable inert factory that opens its reply view before sending, matches only the immutable event ID, applies the configured deadline, and never retries implicitly.
- Kept `Relay::publish_attempt` public for deliberate generic retry while tests prove that only this explicit composition can replay an EVENT.
- Published compiling canonical examples and lifecycle documentation for live subscriptions, finite requests, publishing, diagnostics, deadlines, cancellation, cleanup, and replay risk.

## Task Commits

1. **Task 1: Correlate replay-safe typed publish outcomes** - `09c17ec` (feat)
2. **Task 2: Seal and document the composable Phase 3 public surface** - `c2c9d05` (docs)

## Files Created/Modified

- `src/relay/protocol.rs` - Typed atomic publishing, exact correlation, failure-phase classification, timeout composition, and deterministic safety tests.
- `src/relay/mod.rs` - Canonical publish exports and compiling operation doctests.
- `src/lib.rs` - Clarified canonical protocol ownership at the crate facade.
- `README.md` - Documented complete single-relay lifecycle and explicit retry risks.
- `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs` - Migrated the compiled demo to typed publish factories.

## Decisions Made

- Relay acknowledgement text is retained verbatim without library logging or interpretation; applications remain responsible for safe presentation.
- `ConnectionEvent::Cancelled` maps to observed publish cancellation, while a disconnect after successful admission maps to `Indeterminate`.
- A terminal parent value scoped exactly to the event ID remains a definite transport failure; unrelated replies are ignored.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Migrated the compiled WebSocket demo to the typed publish factory**
- **Found during:** Task 2 all-target verification
- **Issue:** The demo still passed the former legacy publish stream directly to its printer.
- **Fix:** Activated the new factory and updated the printer to consume `Result<PublishAck, PublishError<_>>`.
- **Files modified:** `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs`
- **Commit:** `c2c9d05`

## TDD Gate Compliance

The project configuration has `workflow.tdd_mode: false`; behavior tests and implementation were committed together in each atomic task commit.

## Verification

- All three exact-name publish correlation, failure-phase, and replay-safety tests passed.
- Complete relay protocol suite passed: 21 tests.
- Complete all-target suite passed: 100 library tests plus the binary target.
- Four rustdoc examples compiled, including canonical subscription/request and publish/retry usage.
- `cargo fmt --all -- --check` passed.
- `cargo clippy --all-targets -- -D warnings` passed.

## Known Stubs

None.

## Threat Review

- Exact immutable event-ID matching prevents acknowledgement cross-routing under concurrent interleaving.
- Convenience publishing contains no retry or repeat wrapper and sends at most once after activation.
- Post-admission disconnects are typed as indeterminate rather than safe-to-retry failures.
- No dependencies, endpoints, authentication paths, filesystem access, or schema boundaries were added.

## User Setup Required

None.

## Next Phase Readiness

Phase 3 now exposes coherent typed subscription, finite-request, and replay-safe publish factories for relay-pool composition. No blockers remain.

## Self-Check: PASSED

- Verified task commits `09c17ec` and `c2c9d05` exist.
- Verified every modified source and documentation file exists.
- Re-ran every task and plan-level verification command successfully.
- Confirmed no goal-blocking stubs or skipped verifications remain.

---
*Phase: 03-typed-single-relay-operations*
*Completed: 2026-09-04*
