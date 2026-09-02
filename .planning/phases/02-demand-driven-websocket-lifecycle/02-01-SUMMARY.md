---
phase: 02-demand-driven-websocket-lifecycle
plan: 01
subsystem: streams-transport
tags: [rust, tokio, websocket, share, keep-alive, bounded-fanout]
requires:
  - phase: 01-stream-contracts-and-client-surface
    provides: Lazy operation streams, bounded multicast primitives, and explicit cancellation contracts
provides:
  - Generic demand-driven sharing with independent terminal and zero-demand reset policies
  - Inert validated cold WebSocket session specification
  - Exact paused-time keep-alive reuse and teardown coverage
affects: [02-demand-driven-websocket-lifecycle, typed-relay-operations, relay-pool]
actuals:
  tokens: 6927
  tasks: 3
  commits: 7
tech-stack:
  added: []
  patterns: [generation-token reset validation, owned source tasks, absolute keep-alive deadlines]
key-files:
  created: [src/streams/share.rs, src/transport/websocket.rs]
  modified: [src/streams/mod.rs, src/transport/mod.rs]
key-decisions:
  - "Share owns the complete cold source task and invalidates delayed resets with generation-local tokens."
  - "The default zero-demand reset is a 60-second delayed policy; a zero duration is immediate."
patterns-established:
  - "Cold sharing: first-polled demand constructs one bounded generation; final release applies its reset policy."
  - "Timer safety: compute an absolute deadline and revalidate generation plus reset token after waking."
requirements-completed: [CONN-01, CONN-02, CONN-03, CONN-05]
coverage:
  - id: D1
    description: "Concurrent first demand opens one shared cold session and final immediate release disposes it once."
    requirement: CONN-02
    verification:
      - kind: unit
        ref: "src/streams/share.rs#concurrent_first_demand_opens_one_cold_session"
        status: pass
      - kind: unit
        ref: "src/streams/share.rs#final_view_immediate_reset_drops_session_tree_once"
        status: pass
    human_judgment: false
  - id: D2
    description: "Malformed and non-WebSocket endpoints fail before connector or transport allocation."
    requirement: CONN-01
    verification:
      - kind: unit
        ref: "src/transport/websocket.rs#invalid_endpoints_fail_before_connector_or_transport_allocation"
        status: pass
    human_judgment: false
  - id: D3
    description: "Terminal and zero-demand reset policies reconstruct safely without stale generation work."
    requirement: CONN-05
    verification:
      - kind: unit
        ref: "cargo test --lib streams::share -- --nocapture"
        status: pass
    human_judgment: false
  - id: D4
    description: "The 60-second default keep-alive, pre-deadline reuse, and zero-duration teardown are exact under paused time."
    requirement: CONN-03
    verification:
      - kind: unit
        ref: "src/streams/share.rs#default_keep_alive_closes_after_sixty_seconds"
        status: pass
      - kind: unit
        ref: "src/streams/share.rs#demand_before_keep_alive_deadline_reuses_session"
        status: pass
      - kind: unit
        ref: "src/streams/share.rs#zero_keep_alive_resets_immediately"
        status: pass
    human_judgment: false
duration: 7min
completed: 2026-09-02
status: complete
---

# Phase 02 Plan 01: Cold WebSocket Sharing Summary

**Generation-owned bounded sharing now opens one validated cold WebSocket session on first demand, retains it for an exact cancellable keep-alive, and reconstructs terminal trees without public epochs.**

## Performance

- **Duration:** 7 min
- **Started:** 2026-09-02T18:52:55Z
- **Completed:** 2026-09-02T19:00:00Z
- **Tasks:** 3
- **Files modified:** 4

## Accomplishments

- Added a reusable `Shared` cold-source state machine with bounded delivery and independently configurable error, completion, and final-demand reset policies.
- Added an inert `ColdWebSocket` specification that accepts only parsed `ws`/`wss` endpoints and defers connector work until session polling.
- Proved 60-second keep-alive, pre-deadline reuse, immediate zero-duration teardown, terminal reconstruction, and stale-timer isolation with deterministic tests.

## Task Commits

1. **Task 1: Trace first demand through share into one cold WebSocket session** - `a0dfbe8` (RED), `a80b862` (GREEN)
2. **Task 2: Implement independent terminal and zero-demand reset policies** - `dd36a11` (RED), `8269504` (GREEN)
3. **Task 3: Make keep-alive a cancellable delayed share reset** - `1b26d97` (RED), `d35abfa` (GREEN)
4. **Rule 2 integration fix** - `03489a2`

## Files Created/Modified

- `src/streams/share.rs` - Generic lazy sharing, reset policy state machine, owned source/timer tasks, and paused-time coverage.
- `src/transport/websocket.rs` - Validated inert cold WebSocket session specification and typed frame/error values.
- `src/streams/mod.rs` - Curated exports for the new share contract.
- `src/transport/mod.rs` - Curated exports for the cold WebSocket contract.

## Decisions Made

- Reset timers carry both a generation ID and reset token and act only after revalidating authoritative synchronized state.
- Keep-alive is represented only as delayed reset-on-ref-count-zero, with no separate lifetime owner.
- Terminal outcomes are sent before the generation is eligible for disposal; later demand constructs a fresh tree when policy permits.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 2 - Missing Critical] Implemented the crate `Source` contract for `Shared`**
- **Found during:** Overall verification
- **Issue:** The generic share state machine had an inherent view constructor but did not compose through the established public read-source trait.
- **Fix:** Added a lazy `Source` implementation that preserves first-poll demand acquisition.
- **Files modified:** `src/streams/share.rs`
- **Verification:** Full share suite and warnings-denied Clippy pass.
- **Committed in:** `03489a2`

---

**Total deviations:** 1 auto-fixed (1 Rule 2 missing critical integration).
**Impact on plan:** The fix completes the intended generic stream composition surface without expanding transport or protocol scope.

## Issues Encountered

- Paused-time tests initially exposed that a relative sleep created inside a not-yet-polled task starts late after clock advancement. The reset now captures an absolute deadline before spawning, making the 60-second boundary exact.

## User Setup Required

None - no external service configuration required.

## Known Stubs

None.

## Verification

- `cargo test --lib` — 76 passed.
- `cargo test --lib streams::share -- --nocapture` — 8 passed.
- `cargo test --lib transport::websocket -- --nocapture` — 1 passed.
- `cargo fmt --all -- --check` — passed.
- `cargo clippy --all-targets -- -D warnings` — passed.

## Next Phase Readiness

Plan 02-02 can compose passive construction backoff and focused status around the cold session/share boundary. No blockers remain.

## Self-Check: PASSED

- All four plan-owned implementation files exist.
- All seven task/deviation commits exist on the assigned worktree branch.
- Every plan verification command passed.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-02*
