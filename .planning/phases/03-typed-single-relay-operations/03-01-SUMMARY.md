---
phase: 03-typed-single-relay-operations
plan: 01
subsystem: relay-protocol
tags: [rust, nostr, nip-01, streams, tokio]
requires:
  - phase: 01-stream-contracts-and-client-surface
    provides: inert OperationSpec activations and bounded Source contracts
  - phase: 02-demand-driven-websocket-lifecycle
    provides: atomic demand-driven transport sessions and typed lifecycle events
provides:
  - inert reusable typed live-subscription factories
  - exact activation-local EVENT, EOSE, and CLOSED routing
  - relay-wide decoded-message and diagnostic sources
  - typed admission, capability, lag, and transport operation failures
affects: [03-02, 03-03, relay-pool, multi-relay-composition]
actuals:
  tokens: 5584
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [subscribe-before-send, activation-local-correlation, armed-drop-cleanup, relay-scoped-diagnostics]
key-files:
  created: []
  modified: [src/relay/protocol.rs, src/relay/mod.rs]
key-decisions:
  - "Live subscription IDs, routing views, and cleanup guards are allocated only when an activation is first polled."
  - "NOTICE and decode failures are exposed through a separate relay-wide diagnostic source and ignored by individual subscription operations."
patterns-established:
  - "Typed operations open their bounded view before awaiting outbound admission."
  - "Best-effort CLOSE is armed only after admission and attempted at most once without stopping the shared socket."
requirements-completed: [NIP1-01, NIP1-02, NIP1-03, NIP1-06]
coverage:
  - id: D1
    description: Reusable inert live subscriptions create independent first-poll activations with exact typed routing and cleanup.
    requirement: NIP1-03
    verification:
      - kind: integration
        ref: src/relay/protocol.rs#live_subscription_traces_inert_factory_to_exact_cleanup
        status: pass
      - kind: integration
        ref: src/relay/protocol.rs#concurrent_subscription_activations_route_independently
        status: pass
    human_judgment: false
  - id: D2
    description: NIP-01 decoding validates Phase 3 shapes and subscription-ID boundaries without panicking.
    requirement: NIP1-01
    verification:
      - kind: unit
        ref: src/relay/protocol.rs#codec_rejects_every_invalid_phase_three_shape
        status: pass
    human_judgment: false
  - id: D3
    description: Relay NOTICE and malformed-frame diagnostics use one relay-wide source rather than operation values.
    requirement: NIP1-02
    verification:
      - kind: integration
        ref: src/relay/protocol.rs#relay_diagnostics_are_emitted_once_not_per_operation
        status: pass
    human_judgment: false
duration: 15min
completed: 2026-09-04
status: complete
---

# Phase 3 Plan 1: Typed Subscription Tracer Summary

**Reusable first-poll NIP-01 subscriptions with exact local correlation, typed terminal failures, bounded relay sources, and admission-scoped CLOSE cleanup**

## Performance

- **Duration:** 15 min
- **Started:** 2026-09-04T16:15:00Z
- **Completed:** 2026-09-04T16:30:00Z
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments

- Added `Relay::subscribe` as a cloneable inert `OperationSpec` whose activations allocate fresh subscription IDs and views only on first poll.
- Routed typed EVENT, EOSE, and CLOSED values by exact activation ID while preserving normal CLOSED completion and live EOSE behavior.
- Exposed separate cloneable decoded-message and relay-diagnostic sources, with structural codec validation and explicit typed operation failures.

## Task Commits

Each task was committed atomically:

1. **Task 1: Trace one inert live subscription through typed routing and cleanup** - `8f00ab5` (feat)
2. **Task 2: Separate relay-wide typed messages and diagnostics from operation values** - `20f3861` (feat)

## Files Created/Modified

- `src/relay/protocol.rs` - Typed subscription factory, operation errors, public sources, diagnostics, validation, and deterministic lifecycle tests.
- `src/relay/mod.rs` - Curated explicit public exports for the Phase 3 relay surface.

## Decisions Made

- Kept the existing finite request and publish streams intact for their assigned follow-up plans while adding the new live subscription factory as the Phase 3 tracer.
- Represented bounded lag as a structured operation error and retained concrete parent values for terminal transport failures.

## Deviations from Plan

None - plan executed exactly as written.

## TDD Gate Compliance

The project configuration had `workflow.tdd_mode: false`; task behavior tests and implementation were therefore committed together in their atomic task commits rather than separate RED and GREEN commits.

## Issues Encountered

The initial test polling helper used an unavailable macro and was replaced with a direct one-poll future before committing. No product issue remained.

## Known Stubs

None.

## User Setup Required

None - no external service configuration required.

## Next Phase Readiness

Finite request and publish factories can now compose over the same activation-local routing, typed failure, and relay diagnostic boundaries. No blockers remain.

## Self-Check: PASSED

- Verified both task commits exist.
- Verified `src/relay/protocol.rs` and `src/relay/mod.rs` exist.
- Full tests, doctests, formatting, and Clippy with warnings denied pass.

---
*Phase: 03-typed-single-relay-operations*
*Completed: 2026-09-04*
