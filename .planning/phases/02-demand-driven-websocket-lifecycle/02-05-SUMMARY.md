---
phase: 02-demand-driven-websocket-lifecycle
plan: 05
subsystem: transport
tags: [rust, tokio, websocket, nostr, lifecycle]
requires:
  - phase: 02-demand-driven-websocket-lifecycle
    provides: finite demand-owned managed sessions and passive construction backoff
provides:
  - Epoch-free managed transport state, events, leases, and sends
  - Finite-session NIP-01 relay adapter with terminal operation disposal
  - Structural enforcement against public lifecycle correlation identifiers
affects: [relay-protocol, websocket-demo, phase-03]
actuals:
  tokens: 11632
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [tree-local ownership, terminal operation streams, curated exports]
key-files:
  created: []
  modified:
    - src/transport/connection.rs
    - src/transport/mod.rs
    - src/relay/protocol.rs
    - src/demos/relay_common.rs
key-decisions:
  - "Connection lifecycle safety is enforced by finite tree ownership and channel disposal, not public correlation counters."
  - "Relay request and publish streams terminate on their owning transport tree; retry is an explicit new operation."
patterns-established:
  - "Epoch-free parent signals carry structural terminal facts only."
  - "Transport exports are enumerated so removed compatibility types cannot return through wildcard re-exports."
requirements-completed: [CONN-04, CONN-05]
coverage:
  - id: D1
    description: Retained relay requests terminate with a finite session and explicit retry creates a fresh tree without lifecycle identifiers.
    requirement: CONN-04
    verification:
      - kind: integration
        ref: "cargo test --lib relay::protocol::tests::retry_rebuilds_disposed_session_tree_without_generation_ids -- --exact"
        status: pass
    human_judgment: false
  - id: D2
    description: Public transport and relay APIs expose no session, epoch, or generation correlation contract.
    requirement: CONN-05
    verification:
      - kind: unit
        ref: "relay::protocol::tests::production_public_surface_has_no_lifecycle_correlation_identifiers"
        status: pass
      - kind: unit
        ref: "transport::connection::epoch_free_tests::public_state_and_send_contract_is_identifier_free"
        status: pass
    human_judgment: false
duration: 10min
completed: 2026-09-02
status: complete
---

# Phase 02 Plan 05: Epoch-Free Relay Lifecycle Summary

**Finite managed transport trees now carry NIP-01 operations without public lifecycle counters, and terminal ownership—not identifier comparison—prevents stale work from crossing into retries.**

## Performance

- **Duration:** 10 min
- **Started:** 2026-09-02T20:52:00Z
- **Completed:** 2026-09-02T21:02:32Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments

- Removed `SessionId` and lifecycle-qualified state, event, lease, send, relay, capability, and operation APIs from the production public surface.
- Made request and publish streams use ordinary tree-local event and command channels, terminating on structural disconnects and rebuilding only through an explicit new operation.
- Added compile-time consumer checks, production-region structural audits, passive-observation regression coverage, and curated transport exports.

## Task Commits

1. **Task 1: Migrate one relay request path across an epoch-free terminal replacement** - `e2bf5b3` (feat)
2. **Task 2: Replace misleading identifier checks with structural public-contract enforcement** - `7478303` (test)

## Files Created/Modified

- `src/transport/connection.rs` - Identifier-free connection state, events, leases, commands, and focused public fixtures.
- `src/transport/mod.rs` - Explicit curated transport exports.
- `src/relay/protocol.rs` - Epoch-free codec and typed relay operations plus replacement and structural tests.
- `src/demos/relay_common.rs` - Demo request output updated for the new public event shape.

## Decisions Made

- Stale work is prevented by disposal of a finite operation tree and its bounded channels; public generation comparisons are no longer part of the contract.
- A disconnected parent is terminal for the current request or publication. Callers that retry create a new operation and therefore a new tree.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Migrated shared demo request formatting**
- **Found during:** Task 1 binary compilation
- **Issue:** `relay_common.rs` still destructured the removed lifecycle field and blocked the retained WebSocket demo from compiling.
- **Fix:** Updated the shared demo formatter to consume only the NIP-01 request ID.
- **Files modified:** `src/demos/relay_common.rs`
- **Verification:** `cargo check --bin rustic-applesauce`
- **Committed in:** `e2bf5b3`

**2. [Rule 1 - Bug] Replaced obsolete correlation-based test fixtures**
- **Found during:** Task 1 migration
- **Issue:** Legacy tests encoded the removed generation-comparison architecture and could not verify finite ownership semantics.
- **Fix:** Retired those fixtures and added finite-tree replacement, public-contract, structural-audit, and passive-observation coverage.
- **Files modified:** `src/transport/connection.rs`, `src/relay/protocol.rs`
- **Verification:** Full relay, connection, all-target, doctest, format, and Clippy gates pass.
- **Committed in:** `e2bf5b3`, `7478303`

**Total deviations:** 2 auto-fixed (1 Rule 1, 1 Rule 3).
**Impact on plan:** Both adjustments were required to compile and accurately enforce the requested public contract; no feature scope was added.

## Issues Encountered

- The task was marked TDD, but the public API and its mandatory exact-name integration test changed in the same cohesive source files. The tracer landed as a single feature commit followed by a separate structural enforcement commit rather than distinct RED and GREEN commits.

## TDD Gate Compliance

- Warning: no standalone RED commit exists; the named tracer test and implementation were committed together in `e2bf5b3`. The GREEN behavior and all plan verification gates pass.

## User Setup Required

None - no external service configuration required.

## Verification

- Focused finite-tree replacement test — pass.
- `cargo check --bin rustic-applesauce` — pass.
- `cargo test --lib relay::protocol -- --nocapture` — pass.
- `cargo test --lib transport::connection -- --nocapture` — pass.
- `cargo test --all-targets` — pass (54 library tests).
- `cargo test --doc` — pass (2 doctests).
- `cargo fmt --all -- --check` — pass.
- `cargo clippy --all-targets -- -D warnings` — pass.

## Next Phase Readiness

- The retained transport, relay, and demo stack now consumes the finite identifier-free lifecycle boundary required for Phase 3 protocol work.
- No blockers or external setup remain.

## Self-Check: PASSED

- All modified implementation files exist.
- Both task commits are present in repository history.
- Required focused and workspace verification commands pass.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-02*
