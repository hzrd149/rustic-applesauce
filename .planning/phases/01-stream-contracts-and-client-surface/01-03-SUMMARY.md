---
phase: 01-stream-contracts-and-client-surface
plan: 03
subsystem: streams
tags: [rust, tokio-notify, atomic-shutdown, deterministic-cleanup]
requires:
  - phase: 01-02
    provides: bounded observable stream contracts
provides:
  - Synchronous idempotent permanent shutdown control
  - Typed stopped outcome kept separate from protocol and domain errors
  - Awaited driver cleanup contract proven across generic wait categories
affects: [phase-2-transport, relay-pool, shared-connections]
tech-stack:
  added: []
  patterns: [out-of-band atomic shutdown, notify-waiters wakeup, owned driver cleanup]
key-files:
  created: []
  modified: [src/streams/driver.rs, src/streams/mod.rs]
key-decisions:
  - "Shutdown is represented by a cloneable AtomicBool-plus-Notify control rather than a bounded queue command."
  - "DriverStopped is lifecycle-only so protocol and domain failures remain typed by their owning layers."
  - "Driver resolution is the confirmation that observable work and owned leases have been resolved."
actuals:
  tokens: 2294
  tasks: 2
  commits: 3
requirements-completed: [STRM-03, STRM-05]
duration: 8min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 3: Deterministic Shared-Driver Shutdown Summary

**Cloneable atomic shutdown now preempts bounded work and every modeled driver wait while awaited driver completion confirms observable cancellation and lease release.**

## Performance

- **Duration:** 8 min
- **Completed:** 2026-08-31
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments

- Added a synchronous, idempotent, permanent `Shutdown` signal using atomic state and Tokio wake-all notification.
- Added lifecycle-only `DriverStopped` outcomes without combining protocol or domain error categories.
- Proved shutdown wakes connect, backoff, idle, and active waits even when the bounded work queue is full.
- Proved observable active and queued requests receive stopped outcomes and all leases release before driver resolution.
- Published the driver-control vocabulary with rustdoc demonstrating separate handle, signal, and cleanup ownership.

## Task Commits

1. **Task 1 RED: Specify deterministic shutdown behavior** - `9666d6f`
2. **Task 1 GREEN: Implement permanent out-of-band shutdown** - `f44fcbd`
3. **Task 2: Publish the driver control contract** - `d40375a`

## Files Created/Modified

- `src/streams/driver.rs` - Public shutdown and stopped types, deterministic state harness, and ownership rustdoc.
- `src/streams/mod.rs` - Driver-control facade exports and shutdown/cleanup convention.

## Decisions Made

- Used `AtomicBool::swap` with `Notify::notify_waiters` so repeated signals are harmless and shutdown never competes for work-queue capacity.
- Made cancellation waiting race-safe by registering notification before rechecking permanent state.
- Kept request draining and lease ownership in the driver harness, making driver completion the deterministic cleanup boundary.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

- The exact unscoped `cargo test streams::driver -- --nocapture` command also builds the demo binary and is blocked by pre-existing facade migration errors in unrelated demo files. The scoped library command covering the planned module passes all four driver tests; doctests and `cargo check --lib` also pass.

## Verification

- `cargo test --lib streams::driver -- --nocapture` - passed (4 tests).
- `cargo test --doc` - passed (2 doctests).
- `cargo check --lib` - passed without warnings.
- `cargo fmt --all -- --check` - passed.
- Stub scan of both modified files - no stubs found.

## User Setup Required

None.

## Next Phase Readiness

Phase 2 can reuse `Shutdown` in every transport wait and await `Driver` as the cleanup confirmation boundary.

## Self-Check: PASSED

- Both declared key files exist.
- All three task/TDD commits are present in git history.
- Targeted driver tests, doctests, formatting, and library compilation pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
