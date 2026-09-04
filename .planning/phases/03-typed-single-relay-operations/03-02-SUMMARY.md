---
phase: 03-typed-single-relay-operations
plan: 02
subsystem: relay-protocol
tags: [rust, streams, nostr, nip-01, tokio]
requires:
  - phase: 03-typed-single-relay-operations
    provides: inert typed subscription factories and activation-local routing
provides:
  - reusable timeout retry repeat tap and bounded-sharing operation factories
  - finite EOSE-aware request factories with typed whole-operation deadlines
  - fresh request state across explicit retries
affects: [03-03, relay-pool, multi-relay-composition]
actuals:
  tokens: 9184
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [factory-reconstruction, activation-scoped-deadline, bounded-ref-count-sharing]
key-files:
  created: []
  modified: [src/streams/operation.rs, src/streams/operators.rs, src/streams/read.rs, src/streams/mod.rs, src/relay/protocol.rs, src/relay/mod.rs, src/demos/relay_common.rs, src/demos/relay_websocket.rs, README.md]
key-decisions:
  - "Factory retry counts additional attempts, preserves prior successful values, and reconstructs state only for caller-selected errors."
  - "Finite request deadlines begin at first poll and cover the complete REQ-to-EOSE attempt without resetting on EVENT values."
  - "Shared operation generations reset immediately after terminal completion or zero subscribers so stale state is never reused."
requirements-completed: [NIP1-03, NIP1-04, NIP1-06]
duration: 20min
completed: 2026-09-04
status: complete
---

# Phase 3 Plan 2: Finite Requests and Factory Composition Summary

**Reusable operation factories now support fresh-attempt retry, whole-attempt timeout, repeat, taps, and bounded demand-overlap sharing, while finite NIP-01 requests complete deterministically at EOSE or a typed deadline.**

## Performance

- **Duration:** 20 min
- **Completed:** 2026-09-04T16:20:58Z
- **Tasks:** 2
- **Files modified:** 9

## Accomplishments

- Added public factory-level timeout, retry, repeat, tap, and `SharedOperationSpec` composition while retaining lazy first-poll activation.
- Implemented bounded single-child sharing with typed lag delivery, immediate zero-subscriber cancellation, and fresh generations after teardown or termination.
- Added `RelayConfig`, 30-second request and 15-second publish defaults, per-request deadline overrides, typed request values, and one armed CLOSE attempt at finite completion.
- Proved under paused time that EVENT traffic does not reset request deadlines and explicit retry creates new IDs, routing views, timers, demand, and cleanup state while preserving earlier values.

## Task Commits

1. **Task 1: Compose fresh attempts and bounded sharing through factory wrappers** - `5b64ef3` (feat)
2. **Task 2: Deliver finite REQ completion and whole-operation timeout** - `a3bd852` (feat)
3. **Rule 2 compatibility fix: Accept send-only parent errors in timeout factories** - `a70859d` (fix)

## Files Created/Modified

- `src/streams/operation.rs` - Fluent reusable factory composition methods.
- `src/streams/operators.rs` - Factory wrappers, bounded shared specification, and deterministic tests.
- `src/streams/read.rs` - Correct factory-versus-execution documentation.
- `src/streams/mod.rs` - Curated public factory exports.
- `src/relay/protocol.rs` - Finite request factories, configuration, timeout error, routing, cleanup, and tests.
- `src/relay/mod.rs` - Public request and configuration exports.
- `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs`, `README.md` - Migrated consumers to explicit request activation.

## Decisions Made

- Retry budgets count retries after the first execution and only suppress errors accepted by a caller-provided eligibility predicate.
- Request timeout errors carry the applied duration so default and override behavior remains observable and testable.
- Request EOSE is the final emitted value; completion is represented by stream termination rather than a synthetic `Completed` item.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Migrated compiled demo and README consumers to the reusable request factory**
- **Found during:** Task 2 all-target and doctest verification
- **Issue:** Changing `Relay::request` from a one-execution stream to an inert factory required explicit activation at existing call sites.
- **Fix:** Updated the demo printer, WebSocket demo, and README example to consume `RequestEvent` from `request(...).activate()`.
- **Files modified:** `src/demos/relay_common.rs`, `src/demos/relay_websocket.rs`, `README.md`
- **Commit:** `a3bd852`

**2. [Rule 2 - Critical functionality] Preserved Send-only parent error compatibility**
- **Found during:** Task 2 protocol composition
- **Issue:** Capturing a timeout error directly imposed an unnecessary `Sync` bound on transport parent errors.
- **Fix:** Stored the reusable timeout error behind synchronized factory state, retaining the established `Clone + Send` parent contract.
- **Files modified:** `src/streams/operation.rs`, `src/streams/operators.rs`
- **Commit:** `a70859d`

## TDD Gate Compliance

The project configuration has `workflow.tdd_mode: false`; behavior tests and implementations were committed together in their atomic task commits.

## Verification

- Exact-name factory retry, timeout, sharing, and operation tests passed.
- Exact-name finite request EOSE, deadline, and fresh-retry tests passed.
- Complete stream and relay protocol suites passed.
- `cargo test --all-targets` passed with 97 tests.
- `cargo test --doc` passed with 2 doctests.
- `cargo fmt --all -- --check` passed.
- `cargo clippy --all-targets -- -D warnings` passed.

## Known Stubs

None.

## Threat Review

- Whole-operation deadlines prevent chatty or silent relays from retaining finite requests indefinitely.
- Retry drops each child before activating the next attempt, preventing state overlap across request IDs and routing views.
- Final shared-view drop aborts the active child task and structurally releases its operation lease.
- No new dependencies, endpoints, authentication paths, filesystem access, or schema boundaries were introduced.

## User Setup Required

None.

## Next Phase Readiness

Publish acknowledgement factories can reuse the same public timeout and retry vocabulary while applying their own indeterminate-outcome safety defaults in Plan 03.

## Self-Check: PASSED

- Verified task commits `5b64ef3`, `a3bd852`, and `a70859d` exist.
- Verified every key source and compatibility file exists.
- Verified the full test, doctest, formatting, and lint quality gate passes.

---
*Phase: 03-typed-single-relay-operations*
*Completed: 2026-09-04*
