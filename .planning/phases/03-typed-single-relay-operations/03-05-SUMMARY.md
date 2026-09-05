---
phase: 03-typed-single-relay-operations
plan: 05
subsystem: relay-protocol
tags: [rust, streams, nostr, nip-01, lifecycle]
requires:
  - phase: 03-typed-single-relay-operations
    provides: typed single-relay request and publish factories
provides:
  - typed pre-admission rejection for empty REQ filters
  - cleanup-before-EOSE finite request completion
  - typed abnormal reply-view exhaustion for admitted operations
affects: [relay-pool, multi-relay-composition, public-api]
actuals:
  tokens: 5790
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [validate-before-activation, cleanup-before-terminal, typed-source-exhaustion]
key-files:
  created: []
  modified: [src/relay/protocol.rs, src/relay/mod.rs, README.md]
key-decisions:
  - "REQ validation is shared by encoding, operation factories, legacy streams, and typed socket admission."
  - "Finite request EOSE attempts CLOSE before the terminal value is observable."
  - "Reply-view exhaustion is terminal for admitted REQs and indeterminate for admitted EVENTs."
requirements-completed: [NIP1-01, NIP1-02, NIP1-03, NIP1-04, NIP1-05, NIP1-06, NIP1-07]
duration: 6min
completed: 2026-09-05
status: complete
---

# Phase 3 Plan 5: Runtime Gap Closure Summary

**Typed invalid REQ admission, cleanup-before-EOSE finite completion, and explicit abnormal reply-source termination across all admitted operations**

## Performance

- **Duration:** 6 min
- **Completed:** 2026-09-05
- **Tasks:** 2
- **Files modified:** 3

## Accomplishments

- Added `ReqAdmissionError` so invalid NIP-01 input remains distinct from transport admission failure through direct typed-socket and public relay APIs.
- Rejected empty filter vectors before reply-view creation, subscription-ID allocation, transport sends, or CLOSE arming.
- Ensured finite request cleanup is attempted before `RequestEvent::Eose` becomes observable.
- Added typed terminal exhaustion for admitted subscribe/request operations and an indeterminate exhaustion cause for admitted publishes.
- Added eight focused regressions and updated consumer lifecycle guidance.

## Task Commits

1. **Task 1: Trace a valid finite request through admission to cleanup-before-EOSE** - `1514321` (fix)
2. **Task 2: Type abnormal reply-view exhaustion across admitted operations** - `6fea6f9` (fix)
3. **Review fix: Release the finite reply view before EOSE** - `261f9f9` (fix)

## Files Created/Modified

- `src/relay/protocol.rs` - Shared REQ validation, typed admission/exhaustion errors, cleanup ordering, and behavioral regressions.
- `src/relay/mod.rs` - Public exports for the new typed error boundaries.
- `README.md` - Invalid-input, EOSE cleanup, and reply-view exhaustion semantics.

## Decisions Made

- Kept `SendError` transport-only and preserved `Nip01EncodeError` without string erasure.
- Represented publish exhaustion as an explicit indeterminate cause because remote persistence cannot be disproved after admission.
- Retained live-subscription EOSE behavior while changing only finite completion ordering.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Prevented a spurious legacy exhaustion item after normal completion**
- **Found during:** Task 2 full-suite verification
- **Issue:** The new post-loop exhaustion item was reached after legacy finite paths used `break` following `Completed`.
- **Fix:** Normal parent, EOSE, and CLOSED completion paths now return directly; only natural source exhaustion emits the error.
- **Files modified:** `src/relay/protocol.rs`
- **Commit:** `6fea6f9`

**2. [Review - Blocking] Released correlation demand before exposing finite EOSE**
- **Found during:** Required Phase 03 code-review gate
- **Issue:** Sending CLOSE before EOSE did not itself drop the demand-owning reply view while the operation was suspended at `yield`.
- **Fix:** Dropped the reply view before yielding EOSE and asserted the receiver is closed while the operation binding remains retained.
- **Files modified:** `src/relay/protocol.rs`
- **Commit:** `261f9f9`

## TDD Gate Compliance

The project has TDD enforcement disabled. All eight named behavioral regressions were added and run with the implementation.

## Verification

- All eight exact-name plan regressions passed.
- `cargo test --all-targets` passed: 108 library tests and the binary target.
- `cargo test --doc` passed: 4 doctests.
- `cargo fmt --all -- --check` passed.
- `cargo clippy --all-targets -- -D warnings` passed.

## Known Stubs

None.

## Threat Review

- Empty untrusted filters cannot allocate activation resources or reach the wire.
- Finite terminal cleanup is once-only and precedes EOSE observation.
- Abnormal bounded-source termination cannot masquerade as successful completion.
- No dependencies, endpoints, authentication paths, filesystem access, or schema boundaries were added.

## User Setup Required

None.

## Next Phase Readiness

Phase 3 runtime gaps are closed and the typed single-relay surface is ready for Phase 4 composition verification.

## Self-Check: PASSED

- Verified task commits `1514321` and `6fea6f9` exist.
- Verified every modified source and documentation file exists.
- Re-ran every task and plan-level verification command successfully.
- Confirmed no goal-blocking stubs or skipped verifications remain.

---
*Phase: 03-typed-single-relay-operations*
*Completed: 2026-09-05*
