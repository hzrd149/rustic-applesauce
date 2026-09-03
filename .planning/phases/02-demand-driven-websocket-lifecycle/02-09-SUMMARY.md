---
phase: 02-demand-driven-websocket-lifecycle
plan: 09
subsystem: relay-protocol
tags: [nostr, nip-01, cleanup, backpressure, websocket]
requires:
  - phase: 02-07
    provides: Active finite-tree relay regression coverage
provides:
  - Idempotent operation-owned CLOSE cleanup for finite requests at EOSE and drop
  - Saturation-safe cleanup that never shuts down the shared relay socket
  - Exact-name regressions for admitted, pre-admission, EOSE, saturation, and stopped-driver outcomes
affects: [phase-03, relay-protocol, connection-pool, release-validation]
actuals:
  tokens: 3130
  tasks: 2
  commits: 0
tech-stack:
  added: []
  patterns: [idempotent operation cleanup, bounded best-effort disposal, shared-socket isolation tests]
key-files:
  created:
    - .planning/phases/02-demand-driven-websocket-lifecycle/02-09-SUMMARY.md
  modified:
    - src/relay/protocol.rs
key-decisions:
  - "Finite EOSE and Drop share one disarming cleanup attempt so CLOSE cannot be omitted or duplicated."
  - "A failed nonblocking CLOSE is local best-effort cleanup and never escalates to shared socket shutdown."
patterns-established:
  - "Disarm-before-attempt: request cleanup marks itself complete immediately before its single bounded CLOSE attempt."
  - "Cleanup isolation: saturation and stopped-driver failures cannot cancel unrelated operations on the same relay handle."
requirements-completed: [CONN-05]
coverage:
  - id: D1
    description: Finite requests attempt exactly one matching CLOSE at EOSE before completing, while live requests stay open.
    requirement: CONN-05
    verification:
      - kind: unit
        ref: relay::protocol::tests::finite_request_eose_sends_close_before_completion
        status: pass
      - kind: unit
        ref: relay::protocol::tests::live_request_eose_remains_open_until_drop
        status: pass
    human_judgment: false
  - id: D2
    description: Request cleanup remains admission-scoped and exactly once across EOSE and Drop.
    requirement: CONN-05
    verification:
      - kind: unit
        ref: relay::protocol::tests::admitted_request_drop_sends_one_close
        status: pass
      - kind: unit
        ref: relay::protocol::tests::pre_admission_request_drop_sends_no_close
        status: pass
    human_judgment: false
  - id: D3
    description: Saturated and stopped cleanup never shuts down the shared socket or prevents unrelated operation progress.
    requirement: CONN-05
    verification:
      - kind: unit
        ref: relay::protocol::tests::saturated_request_cleanup_never_shuts_down_shared_socket
        status: pass
      - kind: unit
        ref: relay::protocol::tests::stopped_driver_cleanup_is_local_and_non_panicking
        status: pass
    human_judgment: false
duration: 8min
completed: 2026-09-03
status: complete
---

# Phase 02 Plan 09: Operation-Scoped Finite Request Cleanup Summary

**Finite requests now release remote NIP-01 subscription state exactly once without allowing cleanup backpressure to terminate the shared relay socket.**

## Performance

- **Duration:** 8 min
- **Started:** 2026-09-03T16:20:00Z
- **Completed:** 2026-09-03T16:28:02Z
- **Tasks:** 2
- **Files modified:** 2

## Accomplishments

- Centralized admitted request cleanup in one idempotent helper used by finite EOSE completion and stream drop.
- Preserved admission scoping, live-subscription EOSE behavior, event ordering, and bounded nonblocking cleanup.
- Removed the socket-wide shutdown fallback and proved saturated or stopped cleanup leaves unrelated shared-socket operations usable.

## Task Commits

Normal commits with hooks were attempted after each task, but the executor sandbox cannot create the shared worktree Git `index.lock`. The orchestrator must create the required atomic commits from this verified worktree state.

1. **Task 1: Close finite requests at EOSE exactly once** - pending orchestrator commit
2. **Task 2: Keep saturated cleanup local to its request** - pending orchestrator commit
3. **Plan metadata:** pending orchestrator commit

## Files Created/Modified

- `src/relay/protocol.rs` - Adds idempotent finite-request cleanup and deterministic admission, EOSE, saturation, stopped-driver, and isolation regressions.
- `.planning/phases/02-demand-driven-websocket-lifecycle/02-09-SUMMARY.md` - Records implementation, verification, and executor commit constraints.

## Decisions Made

- Cleanup disarms itself before calling `close_req`, guaranteeing one attempt even if the bounded send fails.
- The existing best-effort contract is retained on failure; no global diagnostic or retry mechanism was invented for an already-completing operation.

## Deviations from Plan

None - plan behavior was implemented exactly as specified.

## Issues Encountered

- Normal task and summary commits cannot be created because the Git administrative directory for this worktree is outside the writable sandbox. Each `git commit` attempt failed with `Read-only file system` while creating `.git/worktrees/agent-p09-1788452646-1026422/index.lock`; hooks were not bypassed.

## Verification

- Exact-name enumeration for `finite_request_eose_sends_close_before_completion` — passed.
- Exact-name enumeration for `saturated_request_cleanup_never_shuts_down_shared_socket` — passed.
- Task 1 exact EOSE, admitted-drop, pre-admission, and live-EOSE tests — passed.
- Task 2 saturated-drop, saturated-EOSE, and stopped-driver tests — passed.
- `cargo test --lib relay::protocol -- --nocapture` — passed (11 tests).
- `cargo test --all-targets` — passed (85 library tests; binary target passed).
- `cargo test --doc` — passed (2 doctests).
- `cargo fmt --all -- --check` — passed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- Production `CloseReqOnDrop` structural search for `.shutdown(` — no matches.

## User Setup Required

None.

## Next Phase Readiness

- Relay cleanup meets the remaining CONN-05 verifier requirement and is ready for orchestrator commit/merge handling.
- `STATE.md` and `ROADMAP.md` were intentionally untouched per executor instructions.

## Self-Check: PASSED

- All key files exist.
- All task acceptance criteria and plan-level verification commands pass.
- Production cleanup contains no request-drop path that invokes `TypedRelaySocket::shutdown`.
- Summary exists; normal commit creation was attempted and is pending orchestrator recovery because Git metadata is read-only.

---
*Phase: 02-demand-driven-websocket-lifecycle*
*Completed: 2026-09-03*
