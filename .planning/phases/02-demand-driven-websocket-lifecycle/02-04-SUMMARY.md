---
phase: 02-demand-driven-websocket-lifecycle
plan: 04
subsystem: transport
tags: [rust, tokio, websocket, demand-lifecycle, backoff]
requires:
  - phase: 02-03
    provides: epoch-free retained relay boundary and bounded close groundwork
provides:
  - validated bounded managed WebSocket construction
  - fresh-demand-only reconstruction through cancellable construction backoff
  - normal/abnormal close classification and bounded local teardown
affects: [02-05, relay-protocol, connection-pool]
actuals:
  tokens: 6182
  tasks: 3
  commits: 7
tech-stack:
  added: []
  patterns: [passive construction gate, fresh-demand retry eligibility, bounded close future]
key-files:
  created: []
  modified: [src/transport/connection.rs, src/transport/websocket.rs]
key-decisions:
  - "A terminal transport may reconstruct only after a newly acquired operation lease remains live through cooldown."
  - "Only RFC 6455 code 1000 is a clean remote completion; local close is bounded by WebSocketConfig::close_timeout."
patterns-established:
  - "Construction eligibility is remembered, but timers never create a connection without fresh live demand."
  - "WebSocket bounds are validated before connector allocation and forwarded to tungstenite."
requirements-completed: [CONN-01, CONN-02, CONN-04, CONN-07]
coverage:
  - id: D1
    description: "Managed setup validates ws/wss and forwards configured WebSocket bounds before demand opens one session."
    requirement: CONN-01
    verification:
      - kind: integration
        ref: "src/transport/connection.rs#public_managed_path_uses_validated_bounded_cold_share"
        status: pass
    human_judgment: false
  - id: D2
    description: "Terminal failure remains idle until a fresh operation lease crosses the passive cooldown gate."
    requirement: CONN-04
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#terminal_session_requires_retry_resubscription"
        status: pass
      - kind: unit
        ref: "src/transport/connection.rs#cancelled_cooldown_never_constructs"
        status: pass
    human_judgment: false
  - id: D3
    description: "Managed control/close behavior distinguishes clean completion and force-releases silent peers at timeout."
    requirement: CONN-07
    verification:
      - kind: unit
        ref: "src/transport/websocket.rs#managed_peer_control_and_close_handshake"
        status: pass
      - kind: unit
        ref: "src/transport/websocket.rs#silent_peer_is_released_at_close_timeout"
        status: pass
    human_judgment: false
duration: 8min
completed: 2026-09-02
status: complete
---

# Phase 02 Plan 04: Managed WebSocket Lifecycle Gap Closure Summary

**Validated bounded WebSocket construction, fresh-demand-only retry eligibility, and deterministic close deadlines now govern the exported managed connection path.**

## Performance

- **Duration:** 8 min
- **Started:** 2026-09-02T20:46:58Z
- **Completed:** 2026-09-02T20:54:09Z
- **Tasks:** 3
- **Files modified:** 2

## Accomplishments

- Routed public managed setup through cold WebSocket endpoint/config validation and forwarded resource bounds to the native connector.
- Replaced automatic reconnect-after-terminal behavior with fresh-live-demand eligibility and cancellable construction cooldown.
- Classified code 1000 as normal completion, retained abnormal code/reason, and bounded every managed local close.

## Task Commits

1. **Task 1 RED: public managed lifecycle tracer** - `b6f7b9c`
2. **Task 1 GREEN: validated bounded managed setup** - `d0a03a1`
3. **Task 2 RED: operation-owned retry tests** - `aa3ad5c`
4. **Task 2 GREEN: demand-owned reconstruction** - `e11d2eb`
5. **Task 3 RED: bounded close tests** - `e1f4b12`
6. **Task 3 GREEN: close/control behavior** - `4d23fed`
7. **Task 3 correctness fix: clean/stable terminal semantics** - `5c715d0`

## Files Created/Modified

- `src/transport/connection.rs` - Managed validation, bounded native configuration, operation-owned reconstruction, stability reset, and bounded teardown.
- `src/transport/websocket.rs` - Reusable validated tungstenite bounds and bounded-close primitive with deterministic tests.

## Decisions Made

- Fresh demand is represented by monotonically identified live leases, so a cancelled retry lease cannot be mistaken for continuing old demand.
- Clean peer completion is terminal without failure-history advancement; stability resets failure history only after the configured interval.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Preserved clean completion and stable-interval backoff reset**
- **Found during:** Task 3 plan-wide verification
- **Issue:** EOF after a clean adapter close would still be converted to a generic failure, and production did not refresh stable-session history.
- **Fix:** Added a clean completed exit and a stable-interval branch that refreshes the passive gate without initiating work.
- **Files modified:** `src/transport/connection.rs`
- **Verification:** Connection and WebSocket module suites plus all-target Clippy pass.
- **Committed in:** `5c715d0`

**Total deviations:** 1 auto-fixed (1 Rule 1).
**Impact on plan:** The fix was required for the locked clean-close and stability semantics; no additional feature scope was added.

## Issues Encountered

- Legacy reconnect-oriented tests blocked after retry ownership changed; they were rewritten to create explicit fresh demand and now pass deterministically.

## User Setup Required

None - no external service configuration required.

## Verification

- `cargo test --lib transport::connection -- --nocapture` — pass (20 tests)
- `cargo test --lib transport::websocket -- --nocapture` — pass (5 tests)
- `cargo test --all-targets` — pass (89 library tests)
- `cargo fmt --all -- --check` — pass
- `cargo clippy --all-targets -- -D warnings` — pass

## Next Phase Readiness

- Phase 02-05 can remove the remaining public session identifiers at the relay boundary and consume the terminal/fresh-demand semantics established here.
- No blockers remain for the next gap-closure plan.

## Self-Check: PASSED

- Modified implementation files exist.
- All seven plan commits are present in repository history.
- Required named tests and the complete quality gate pass.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-02*
