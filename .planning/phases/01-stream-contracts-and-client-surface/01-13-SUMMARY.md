---
phase: 01-stream-contracts-and-client-surface
plan: 13
subsystem: relay-client
tags: [rust, tokio, websocket, nip01, streams, bounded-delivery]
requires:
  - phase: 01-12
    provides: executable audit of retained stream and transport contracts
provides:
  - concrete inert ManagedSocket-to-Nip01Codec-to-Relay composition
  - typed preservation of connection lifecycle and bounded delivery loss
  - active local protocol and WebSocket composition tests
affects: [relay-pool, client-surface, phase-02]
actuals:
  tokens: 3275
  tasks: 2
  commits: 3
tech-stack:
  added: []
  patterns: [lazy Source subscription, typed parent-event union, correlation-id routing]
key-files:
  created: []
  modified: [src/transport/connection.rs, src/relay/protocol.rs]
key-decisions:
  - "ManagedSocket implements the canonical Source/Sender/Duplex contracts directly; only the protocol-specific RawRelaySocket mapping lives in relay::protocol."
  - "Managed lifecycle and fan-out loss remain separate variants of ManagedSocketEvent across the protocol boundary."
patterns-established:
  - "Demand-bearing subscriptions are created inside the async stream body so construction remains inert until first poll."
  - "Only ConnectionEvent::Frame is consumed by the NIP-01 decoder; every other transport outcome remains a typed parent event."
requirements-completed: [STRM-01, STRM-02, STRM-03, STRM-04, STRM-05, REL-02]
coverage:
  - id: D1
    description: "Concrete managed WebSocket requests compose through NIP-01 to normal EOSE completion."
    requirement: STRM-03
    verification:
      - kind: e2e
        ref: "src/relay/protocol.rs#managed_websocket_request_composes_end_to_end"
        status: pass
    human_judgment: false
  - id: D2
    description: "Malformed frames, exact wire shapes, cancellation cleanup, and typed parent loss are actively covered."
    requirement: REL-02
    verification:
      - kind: unit
        ref: "cargo test --lib relay::protocol"
        status: pass
    human_judgment: false
duration: 8min
completed: 2026-09-01
status: complete
---

# Phase 01 Plan 13: Managed WebSocket NIP-01 Composition Summary

**Lazy managed WebSocket transport now composes directly into typed NIP-01 relay operations while retaining lifecycle, cancellation, saturation, and delivery-loss outcomes.**

## Performance

- **Duration:** 8 min
- **Completed:** 2026-09-01T13:28:22Z
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments

- Added canonical lazy `Source`, `Sender`, and `Duplex` behavior to `ManagedSocket` without starting connector work during construction.
- Added a concrete `RawRelaySocket` bridge that decodes only frames and preserves all lifecycle and bounded-loss values as typed parents.
- Enabled a focused deterministic local suite covering loopback REQ-to-EOSE, malformed-frame continuation, exact message arity, typed parent preservation, correlation shapes, and drop-driven CLOSE.

## Task Commits

1. **Task 1: Trace one managed WebSocket request through the NIP-01 relay stack** - `5b79f35` (feat)
2. **Task 2: Replace the disabled protocol suite with focused active behavior tests** - `a9448b2` (test)
3. **Task 2 refactor: Remove the obsolete disabled protocol suite** - `a30ddf8` (refactor)

## Files Created/Modified

- `src/transport/connection.rs` - Generic lazy stream/send bridge and typed managed parent union.
- `src/relay/protocol.rs` - Raw relay composition, strict relay-message arity, and active focused tests.

## Decisions Made

- Kept generic connection traits in the transport module and protocol-specific event splitting in the protocol module.
- Represented bounded subscriber loss explicitly as `ManagedSocketEvent::Delivery(StreamError)` rather than collapsing it into termination or text.

## Deviations from Plan

None - plan executed within its specified files and architecture.

## Issues Encountered

- The obsolete legacy suite referenced removed backends and aliases; it was deleted and replaced by the canonical focused suite.

## User Setup Required

None - all tests use deterministic local loopback WebSockets.

## Verification

- `cargo fmt --all -- --check` — passed
- `cargo test --lib relay::protocol` — 6 passed
- `cargo test --lib transport::connection` — 13 passed
- `cargo clippy --all-targets -- -D warnings` — passed
- Protocol test inventory contains six active `relay::protocol::tests` cases.

## Next Phase Readiness

- The concrete client stack is ready for demand-driven relay pool composition.
- No plan-owned blockers remain.

## Self-Check: PASSED

- Both modified source files exist.
- Task commits `5b79f35`, `a9448b2`, and `a30ddf8` exist in git history.
- All task and plan-level verification gates passed.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-09-01*
