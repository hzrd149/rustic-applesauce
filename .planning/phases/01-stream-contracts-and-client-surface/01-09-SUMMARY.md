---
phase: 01-stream-contracts-and-client-surface
plan: 09
subsystem: transport
tags: [rust, tokio, websocket, typed-errors, backpressure]
requires:
  - phase: 01-02
    provides: bounded stream primitives and typed lag/admission outcomes
  - phase: 01-08
    provides: client-only crate facade direction
provides:
  - client-only transport registry without server or Unix adapters
  - typed validation for retained connection setup boundaries
  - executable distinction between lifecycle, protocol, timeout, cancellation, lag, and saturation outcomes
affects: [01-10, relay-client, connection-pool]
actuals:
  tokens: 12556
  tasks: 3
  commits: 4
tech-stack:
  added: []
  patterns: [fallible public constructors, scoped typed outcomes, explicit cancellation event]
key-files:
  created: []
  modified: [Cargo.toml, src/lib.rs, src/streams/multicast.rs, src/transport/mod.rs, src/transport/connection.rs, src/relay/protocol.rs]
key-decisions:
  - "Connection setup validates configuration and WebSocket URLs before allocating driver resources."
  - "Driver shutdown emits one scoped ConnectionEvent::Cancelled to live receivers; primitive drop remains silent."
  - "Protocol parent-signal contracts live with the retained client protocol after removal of the generic socket adapter module."
patterns-established:
  - "Public setup input returns typed errors instead of reaching channel assertions."
  - "Failure categories remain owned by their transport, protocol, or stream layer rather than a universal error enum."
requirements-completed: [STRM-03, REL-01, REL-02]
coverage:
  - id: D1
    description: "Only retained client connection transport is registered."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "test ! -e src/transport/server.rs && test ! -e src/transport/socket.rs"
        status: pass
    human_judgment: false
  - id: D2
    description: "Every retained public setup boundary rejects invalid ordinary input with typed errors."
    requirement: REL-02
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#public_constructor_inventory_is_fallible"
        status: pass
      - kind: unit
        ref: "src/transport/connection.rs#connection_config_rejects_each_invalid_field"
        status: pass
    human_judgment: false
  - id: D3
    description: "Six scoped stream and relay outcome categories remain typed and distinct."
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "src/transport/connection.rs#typed_outcome_categories_are_distinct"
        status: pass
      - kind: integration
        ref: "cargo test --lib"
        status: pass
    human_judgment: false
duration: 6min
completed: 2026-08-31
status: complete
---

# Phase 01 Plan 09: Typed Client Transport Outcomes Summary

**Client-only WebSocket transport with fallible setup validation and six distinct typed lifecycle/protocol outcomes.**

## Performance

- **Duration:** 6 min
- **Started:** 2026-08-31T17:21:11Z
- **Completed:** 2026-08-31T17:27:43Z
- **Tasks:** 3
- **Files modified:** 8

## Accomplishments

- Removed the deferred WebSocket server and Unix transport adapters from the retained client library.
- Replaced public connection setup assertions with distinct configuration and URL errors, including a fallible replay constructor inventory.
- Proved lifecycle, decode, timeout, observed cancellation, lag, and saturation are separate typed outcomes, with cancellation emitted once to live receivers.

## Task Commits

1. **Task 1: Remove transport server and Unix adapters** - `49f5640` (refactor)
2. **Task 2 RED: Add failing setup boundary inventory** - `d7c0ca6` (test)
3. **Task 2 GREEN: Exhaustively migrate retained public setup boundaries** - `b99369f` (feat)
4. **Task 3: Prove six scoped STRM-03 outcome categories** - `36060a1` (feat)

## Files Created/Modified

- `src/transport/mod.rs` - Registers only demand-driven client connections.
- `src/transport/connection.rs` - Adds typed configuration/setup, saturation, and observed cancellation outcomes.
- `src/relay/protocol.rs` - Retains protocol-owned decode and parent-signal contracts.
- `src/streams/multicast.rs` - Makes replay setup fallible for invalid public capacities.
- `src/lib.rs` - Removes facade exports for deleted server and socket modules.
- `Cargo.toml` - Removes the deleted benchmark and disables automatic discovery of deferred binaries.
- `src/transport/server.rs` - Removed.
- `src/transport/socket.rs` - Removed.

## Decisions Made

- Validate the complete `ConnectionConfig` and WebSocket request before channel allocation so all ordinary setup failures are synchronous and typed.
- Keep cancellation as a transport event and decode errors as protocol values; no cross-layer universal outcome enum was introduced.
- Move the small protocol parent-signal port to `relay::protocol`, its retained owner, after deleting the over-broad socket adapter module.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Completed fallible Replay construction promised by Plan 02**
- **Found during:** Task 2
- **Issue:** `Replay::new` still asserted on zero depth/capacity, contradicting the constructor inventory premise.
- **Fix:** Added public `Replay::try_new` using validated `Capacity` values.
- **Files modified:** `src/streams/multicast.rs`
- **Verification:** `public_constructor_inventory_is_fallible` and `cargo test --lib` pass.
- **Committed in:** `b99369f`

**2. [Rule 3 - Blocking] Removed stale build registrations left by deferred source removal**
- **Found during:** Tasks 2 and 3
- **Issue:** Cargo still registered a deleted benchmark, stale facade exports referenced deleted modules, and automatic binary discovery compiled removed demo modules.
- **Fix:** Removed the benchmark target, narrowed facade exports, and disabled automatic binary discovery pending the next registry migration plan.
- **Files modified:** `Cargo.toml`, `src/lib.rs`
- **Verification:** Exact task gates, `cargo test --lib`, and `cargo check --lib` pass.
- **Committed in:** `b99369f`, `36060a1`

---

**Total deviations:** 2 auto-fixed (2 blocking)
**Impact on plan:** Both fixes were required to execute the specified test gates; no deferred implementation was restored.

## Issues Encountered

- Earlier phase removals left Cargo and facade registrations pointing at deleted sources; these were narrowed to the retained library surface.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

- The retained library compiles and all 49 library tests pass.
- Plan 10 can migrate the final client registry/demo surface onto these fallible setup APIs.

## Self-Check: PASSED

- All retained key files exist and both planned adapter files are absent.
- Task commits `49f5640`, `d7c0ca6`, `b99369f`, and `36060a1` exist.
- All task acceptance gates and the plan-level `cargo check --lib` pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
