---
phase: 01-stream-contracts-and-client-surface
plan: 17
subsystem: relay-protocol
tags: [nostr, nip01, epochs, lifecycle, cleanup]
requires:
  - phase: 01-stream-contracts-and-client-surface
    provides: atomic lifecycle snapshots and epoch-bound REQ admission
provides:
  - epoch-bound EVENT admission with carrying-epoch outcome correlation
  - admission-aware REQ cleanup ownership
  - deterministic regressions for reconnect attribution and cleanup safety
affects: [relay-protocol, transport-lifecycle, phase-01-verification]
actuals:
  tokens: 4996
  tasks: 2
  commits: 4
tech-stack:
  added: []
  patterns: [epoch-bound-admission, carrying-epoch-correlation, armed-drop-guard]
key-files:
  created: []
  modified: [src/relay/protocol.rs]
key-decisions:
  - "Publish success and connection loss are correlated only with the epoch that admitted the EVENT."
  - "REQ drop cleanup remains inert until the first request admission succeeds."
patterns-established:
  - "Epoch-aware typed sends return the carrying epoch before an operation emits its public Sent or Opened outcome."
  - "Drop guards that can mutate shared transport state are explicitly armed only after remote state may exist."
requirements-completed: [STRM-03]
coverage:
  - id: D1
    description: "A publish crossing a reconnect sends once on the replacement epoch and accepts only its correlated acknowledgement."
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "src/relay/protocol.rs#publish_reconnect_between_epoch_sample_and_send_admission_sends_once_on_matching_epoch"
        status: pass
    human_judgment: false
  - id: D2
    description: "Unsupported and failed pre-admission requests cannot enqueue CLOSE or stop the shared backend."
    requirement: STRM-03
    verification:
      - kind: unit
        ref: "src/relay/protocol.rs#unsupported_request_does_not_close_or_shutdown_before_admission and failed_request_admission_does_not_close_or_shutdown"
        status: pass
    human_judgment: false
duration: 4min
completed: 2026-09-01
status: complete
---

# Phase 01 Plan 17: Epoch-Correlated Publish and Admission-Aware Cleanup Summary

**Epoch-bound EVENT admission and armed REQ cleanup make publish outcomes and shared-transport cancellation truthful across reconnect and startup failures.**

## Performance

- **Duration:** 4 min
- **Started:** 2026-09-01T21:22:54Z
- **Completed:** 2026-09-01T21:26:32Z
- **Tasks:** 2
- **Files modified:** 1

## Accomplishments

- Added a compatibility-preserving epoch-aware EVENT send contract and delegated it through the retained NIP-01 and Multiplex wrappers.
- Tracked the epoch that actually admitted each EVENT, ignored obsolete disconnects, and retained a single terminal failure for carrying-epoch disconnects without replay.
- Kept epoch-agnostic typed backends on their existing `send_event` path.
- Moved request capability validation ahead of cleanup ownership and armed CLOSE-on-drop only after successful REQ admission.
- Added deterministic counter- and gate-backed regressions for both structured Phase 01 verification blockers.

## Task Commits

1. **Task 1 RED: Publish epoch-correlation regressions** - `1a15884` (test)
2. **Task 1 GREEN: Bind publish outcomes to carrying epochs** - `d82a1ca` (fix)
3. **Task 2 RED: Request cleanup admission regressions** - `c2466d9` (test)
4. **Task 2 GREEN: Arm request cleanup after admission** - `91527f0` (fix)

## Files Created/Modified

- `src/relay/protocol.rs` - Adds epoch-aware EVENT admission, disconnect-epoch introspection, carrying-epoch publish state, admission-aware request cleanup, and deterministic lifecycle regressions.

## Decisions Made

- Kept the addition at the typed relay boundary rather than exposing a generic sender, replay primitive, operation descriptor, or cloneable execution API.
- Used the transport's acknowledged carrying epoch as the sole source of truth for `PublishEvent::Sent` and disconnect correlation.
- Preserved permanent shared shutdown only as escalation for failed cleanup after a REQ may have reached the relay.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

None.

## Known Stubs

None.

## User Setup Required

None - no external service configuration required.

## Verification

- Both deterministic publish regressions pass: replacement-epoch admission completes with one EVENT and carrying-epoch disconnect terminates once without replay.
- Unsupported, epoch-agnostic failed, and epoch-aware failed requests record zero CLOSE and zero shutdown calls.
- Successfully admitted request drop records one CLOSE, and saturated admitted cleanup remains observable through shared cancellation.
- `cargo test --lib relay::protocol` passes all 15 protocol tests.
- `cargo fmt --all -- --check`, `cargo test --all-targets` (64 tests), `cargo test --doc` (2 doctests), and `cargo clippy --all-targets -- -D warnings` pass.

## Next Phase Readiness

The remaining Phase 01 structured verification blockers are closed. Publish attribution and request cleanup ownership now match the connection and admission facts that downstream relay composition will depend on.

## Self-Check: PASSED

- Modified source file `src/relay/protocol.rs` exists.
- Commits `1a15884`, `d82a1ca`, `c2466d9`, and `91527f0` exist.
- All task acceptance criteria and plan-level verification commands pass.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-09-01*
