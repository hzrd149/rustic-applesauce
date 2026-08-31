---
phase: 01-stream-contracts-and-client-surface
plan: 10
subsystem: crate-facade
tags: [rust, public-api, client-only, websocket, nip-01]
requires:
  - phase: 01-09
    provides: validated client transport and typed NIP-01 outcomes
provides:
  - Client-only crate registry with canonical stream, transport, and relay modules
  - Root stream exports limited to Source, Driver, and StreamError
  - Executable registry retaining only the WebSocket client demo
affects: [phase-01-plan-11, packaging, public-api]
actuals:
  tokens: 1201
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [declaration-before-re-export, canonical internal module paths, compile-surface pruning]
key-files:
  created: []
  modified: [src/lib.rs, src/relay/protocol.rs, src/main.rs, src/demos/mod.rs]
key-decisions:
  - "Common root stream exports are limited to Source, Driver, and StreamError; retained client layers remain available through canonical modules."
  - "The executable registry retains only the WebSocket client demonstration."
patterns-established:
  - "Public registries expose the narrow client surface while internal code imports through canonical owning modules."
requirements-completed: [REL-01]
coverage:
  - id: D1
    description: "The library facade exposes only retained client modules and the approved common stream types."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "cargo check --lib plus negative facade registry scan"
        status: pass
    human_judgment: false
  - id: D2
    description: "The executable registry contains only the retained WebSocket client demo route."
    requirement: REL-01
    verification:
      - kind: integration
        ref: "negative deleted-demo route scan over src/main.rs and src/demos/mod.rs"
        status: pass
    human_judgment: false
duration: 4min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 10: Client Facade Sealing Summary

**Canonical client modules, three approved common stream exports, and one WebSocket demo route now define the registered v0.1 surface.**

## Performance

- **Duration:** 4 min
- **Started:** 2026-08-31T17:30:00Z
- **Completed:** 2026-08-31T17:33:48Z
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments

- Removed compatibility aliases and broad wildcard exports from the crate root while retaining canonical client modules.
- Limited common root stream exports to `Source`, `Driver`, and `StreamError`.
- Removed every deleted deferred demo route and module declaration, leaving only the WebSocket client path.

## Task Commits

1. **Task 1: Seal crate, relay, and transport facades** - `049e500`
2. **Task 2: Narrow executable dispatch** - `c1fdcc1`

## Files Created/Modified

- `src/lib.rs` - Declares canonical client modules and the narrow approved root exports.
- `src/relay/protocol.rs` - Uses the canonical transport path after compatibility alias removal.
- `src/main.rs` - Dispatches only the WebSocket client demo and documents only its options.
- `src/demos/mod.rs` - Registers only the retained relay helper and WebSocket client demo.

## Decisions Made

- Preserved `event`, `streams`, `transport`, and `relay` as canonical public modules while removing compatibility aliases.
- Retained only `relay-websocket` in executable dispatch; package target activation remains assigned to Plan 11.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking] Updated a retained protocol import after compatibility alias removal**
- **Found during:** Task 1
- **Issue:** `cargo check --lib` failed because `src/relay/protocol.rs` imported `SocketFrame` through the removed `crate::connection` alias.
- **Fix:** Changed the import to `crate::transport::connection::SocketFrame`.
- **Files modified:** `src/relay/protocol.rs`
- **Verification:** `cargo check --lib` and `cargo test --lib` pass.
- **Committed in:** `049e500`

---

**Total deviations:** 1 auto-fixed (1 blocking issue)
**Impact on plan:** The canonical import is required for the planned alias removal and introduces no additional surface.

## Issues Encountered

The retained executable source is not currently a Cargo target because `autobins = false`; Plan 11 owns manifest and package migration. Registry verification and the complete library suite pass in this plan.

## Verification

- `cargo check --lib` - passed.
- Negative crate/relay/transport facade scan - passed with no forbidden registrations.
- Negative deleted-demo route scan - passed with no matches.
- `cargo test --lib` - passed, 49 tests.
- `cargo fmt --all -- --check` - passed.
- `git diff --check` - passed.

## User Setup Required

None.

## Next Phase Readiness

The client-only registries are sealed. Plan 11 can rename and trim the package manifest without carrying deferred modules or demo routes forward.

## Self-Check: PASSED

- All modified source files exist.
- Task commits `049e500` and `c1fdcc1` are present in git history.
- Both task gates and the full library test suite pass.
- No stubs or new threat surfaces were introduced.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
