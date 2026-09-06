---
phase: 04-pool-and-multi-relay-composition
plan: 01
subsystem: relay-pool
tags: [rust, tokio, websocket, relay, pooling, url]
requires:
  - phase: 03-subscription-operations-and-resilient-factories
    provides: lazy Relay operation factories and explicit managed connection drivers
provides:
  - Validated canonical WebSocket relay identities
  - Concurrently linearized homogeneous relay pooling with explicit aggregate ownership
  - Immutable pool defaults, stale-handle rejection, removal, and permanent shutdown
affects: [04-02-stream-composition, 04-03-relay-groups, relay-group-apis]
actuals:
  tokens: 13951
  tasks: 2
  commits: 2
tech-stack:
  added: [url 2.5.8, lru 0.18.4]
  patterns: [canonical relay identity keys, mutex-linearized relay admission, aggregate driver ownership]
key-files:
  created: [src/relay/identity.rs, src/relay/pool.rs]
  modified: [Cargo.toml, Cargo.lock, src/relay/mod.rs]
key-decisions:
  - "Relay identity preserves path/query spelling while normalizing only structural WebSocket URL fields."
  - "PoolDriver uses an explicit aggregate waker so pending children and map changes cannot spin or orphan drivers."
patterns-established:
  - "Pool handles validate liveness at operation activation and turn removal/shutdown into typed terminal errors."
  - "Pool map removal releases lookup ownership while retaining child-driver registry ownership until cleanup completes."
requirements-completed: [POOL-01, POOL-02, POOL-03, POOL-04]
coverage:
  - id: D1
    description: Canonical WebSocket relay identity validation, formatting, and serde behavior.
    requirement: POOL-01
    verification:
      - kind: unit
        ref: cargo test --lib relay::identity::tests -- --nocapture
        status: pass
    human_judgment: false
  - id: D2
    description: Concurrent normalization-equivalent pool lookups create one relay-driver pair.
    requirement: POOL-02
    verification:
      - kind: unit
        ref: cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture
        status: pass
    human_judgment: false
  - id: D3
    description: Immutable pool defaults support isolated handle overrides and reject incompatible physical reconfiguration.
    requirement: POOL-03
    verification:
      - kind: unit
        ref: cargo test --lib relay::pool::tests::defaults_are_immutable_and_overridable -- --exact --nocapture
        status: pass
    human_judgment: false
  - id: D4
    description: Removal stales prior handles and permanent shutdown awaits every owned child driver.
    requirement: POOL-04
    verification:
      - kind: unit
        ref: cargo test --lib relay::pool::tests::removal_stales_handles_and_recreation_gets_a_fresh_generation -- --exact --nocapture; cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture
        status: pass
    human_judgment: false
duration: 8min
completed: 2026-09-06
status: complete
commits: 39
plan_head_before: 743617cc504c12b9462bfe8745f9295d07ad2902
---

# Phase 04 Plan 01: Pool Foundation Summary

**Canonical WebSocket relay identities, concurrent one-entry pooling, and explicit aggregate lifecycle ownership with typed stale-handle outcomes.**

## Performance

- **Duration:** 8 min
- **Started:** 2026-09-06T18:42:53Z
- **Completed:** 2026-09-06T18:50:53Z
- **Tasks:** 2/2
- **Files modified:** 5

## Accomplishments

- Added validated, serde-capable `RelayIdentity` values that distinguish semantic URL spellings conservatively before any factory or network work.
- Added generic and WebSocket relay pool factories that linearize equivalent concurrent lookups and retain each child driver under one explicit `PoolDriver`.
- Added immutable defaults, per-handle retries/deadline overrides, deterministic removal/recreation, and permanent aggregate shutdown with typed activation failures.

## Task Commits

1. **Task 1: Trace equivalent URLs through one pooled WebSocket relay and driver** — `8813cb7` (feat)
2. **Task 2: Complete immutable defaults, stale-handle rejection, removal, and pool shutdown** — `1e00ae1` (feat)

## Files Created/Modified

- `Cargo.toml` and `Cargo.lock` — add vetted `url` and `lru` dependencies.
- `src/relay/identity.rs` — immutable validated canonical WebSocket identities and contract-table tests.
- `src/relay/pool.rs` — generic factory/pool/aggregate driver, lifecycle guards, WebSocket factory, and deterministic tests.
- `src/relay/mod.rs` — curate identity and pool public exports.

## Decisions Made

- Preserve meaningful path/query spelling in relay identities while normalizing only scheme, host, default ports, root, and literal dot segments.
- Keep child-driver ownership after an identity binding is removed until the aggregate driver observes its cleanup.
- Wake the aggregate driver directly on map transitions while child futures retain their own wakeups; this avoids hidden tasks and busy polling.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Corrected aggregate driver polling while child drivers are pending**
- **Found during:** Task 2
- **Issue:** The initial register/recheck loop could spin when a child driver was pending, preventing the shutdown-await test from resolving.
- **Fix:** Added an explicit aggregate waker for pool map transitions and return `Pending` after registering both child and map wake paths.
- **Files modified:** `src/relay/pool.rs`
- **Verification:** `cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture`, `cargo test --lib`, `cargo clippy --all-targets -- -D warnings`, and `cargo fmt --all -- --check`.
- **Committed in:** `1e00ae1`

**Total deviations:** 1 auto-fixed (Rule 1)

## Issues Encountered

The recovered Task 1 implementation was uncommitted because the prior executor stopped at the protected-branch guard. It was re-verified and committed unchanged on the approved phase branch before Task 2 began.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

Phase 04 group composition can consume canonical `RelayIdentity`, `PooledRelay`, and the explicit `PoolDriver` without adding background ownership or alternate normalization rules.

## Self-Check: PASSED

Verified all five implementation files and both task commits (`8813cb7`, `1e00ae1`); the persisted plan ledger measures two code commits.

---
*Phase: 04-pool-and-multi-relay-composition*
*Completed: 2026-09-06*
