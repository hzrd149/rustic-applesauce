---
phase: 04-pool-and-multi-relay-composition
plan: 04
subsystem: relay-composition
tags: [rust, tokio, bounded-streams, relay-pool, completion]
requires:
  - phase: 04-pool-and-multi-relay-composition
    provides: normalized pooled relays, reusable complete_when, fixed and dynamic groups
provides:
  - Runtime-effective bounded pooled-operation delivery with typed lag
  - Starvation-free complete_when arbitration
  - Activation-local nested group request completion and dynamic grace completion
affects: [phase-04-verification, release-readiness]
actuals:
  tokens: 9898
  tasks: 3
  commits: 11
plan_head_before: 403bd208c6069fbe5de496359e1d1315cc053ab1
tech-stack:
  added: []
  patterns: [bounded shared operation guard, activation-local condition tree, completion-before-timeout]
key-files:
  created: []
  modified: [src/relay/pool.rs, src/streams/operators.rs, src/relay/group.rs, tests/phase04_nyquist.rs]
key-decisions:
  - "Each pooled handle captures its effective operation capacity, and derived overrides validate without mutating siblings or pool defaults."
  - "complete_when preserves one downstream value, then gives a queued completion observer priority so source demand cannot starve."
  - "Group request condition descriptions remain immutable while nested match and settled state is allocated per activation."
patterns-established:
  - "Bounded pool guard: every pooled operation crosses one Shared boundary that maps ShareError::Lagged into PooledRelayError::Lagged."
  - "Condition activation: cloneable public descriptions construct private mutable latch trees for each request."
requirements-completed: [POOL-03, GRUP-04]
coverage:
  - id: D1
    description: Pool operation capacity controls runtime buffering and reports typed lag.
    requirement: POOL-03
    verification:
      - kind: unit
        ref: src/relay/pool.rs#operation_capacity_bounds_delivery_and_reports_lag
        status: pass
      - kind: integration
        ref: tests/phase04_nyquist.rs#pool_operation_capacity_is_runtime_effective_and_overridable
        status: pass
    human_judgment: false
  - id: D2
    description: complete_when cannot starve its completion observer behind a ready downstream.
    requirement: GRUP-04
    verification:
      - kind: unit
        ref: src/streams/operators.rs#complete_when_ready_condition_cannot_starve_behind_ready_downstream
        status: pass
    human_judgment: false
  - id: D3
    description: Fixed and dynamic group requests latch separate matches and complete before outer timeout.
    requirement: GRUP-04
    verification:
      - kind: unit
        ref: src/relay/group.rs#all_condition_latches_predicates_across_distinct_events
        status: pass
      - kind: integration
        ref: tests/phase04_nyquist.rs#group_requests_use_complete_when_before_outer_timeout
        status: pass
      - kind: integration
        ref: tests/phase04_nyquist.rs#group_all_condition_is_activation_local_across_separate_events
        status: pass
    human_judgment: false
duration: 24min
completed: 2026-09-06
status: complete
commits: 15
---

# Phase 04 Plan 04: Runtime Contract Gap Closure Summary

**Bounded pooled delivery now exposes lag, complete_when terminates fairly, and fixed/dynamic group requests use activation-local completion before their whole-operation timeout.**

## Performance

- **Duration:** 24 min
- **Completed:** 2026-09-06
- **Tasks:** 3
- **Files modified:** 4

## Accomplishments

- Made the pool's operation-capacity default operational at the common guard for all pooled operations, with validated per-handle overrides and typed lag.
- Guaranteed prompt completion-view progress while retaining triggering downstream visibility and one shared source tree.
- Added nested `Any`/`All` activation-local latches and completion-before-timeout behavior for fixed and dynamic finite requests.
- Closed post-execution review gaps by routing both request types through `OperationSpec::complete_when`, adding dynamic options and event-ID deduplication, and exercising pool capacity against real protocol traffic.

## Task Commits

1. **Task 1 RED:** `83e1498`
2. **Task 1 GREEN:** `bb08979`
3. **Task 2 RED:** `217b9be`
4. **Task 2 GREEN:** `0bfa95a`
5. **Task 3 RED:** `b30f866`
6. **Task 3 GREEN:** `f49ae20`
7. **Quality-gate fix:** `52fdafc`
8. **Audit RED coverage:** `2e84fca`
9. **Audit remediation:** `2292209`

## Files Created/Modified

- `src/relay/pool.rs` - Bounded pooled delivery, lag error, and operation-local capacity override.
- `src/streams/operators.rs` - Fair complete_when arbitration and adversarial regression.
- `src/relay/group.rs` - Activation-local condition trees and dynamic request completion ordering.
- `tests/phase04_nyquist.rs` - Cross-module capacity, latching, grace, and timeout regressions.

## Decisions Made

- The bounded pool boundary reuses `Shared` with immediate reset so its producer task remains owned by the returned operation tree and is aborted on final-view drop.
- A completion observer receives priority only after downstream has made initial progress, preserving the triggering value while bounding starvation.
- Dynamic first-EOSE completion wraps membership/child composition inside the existing whole-operation timeout.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 1 - Bug] Removed Clippy failures introduced by the condition-state implementation**
- **Found during:** Full quality gate
- **Issue:** The new predicate field triggered `type_complexity`, and nested condition matching triggered `collapsible_if` under `-D warnings`.
- **Fix:** Added a focused predicate alias and collapsed the matching branch.
- **Files modified:** `src/relay/group.rs`
- **Verification:** `cargo clippy --all-targets -- -D warnings`
- **Committed in:** `52fdafc`

**Total deviations:** 1 auto-fixed (Rule 1)

### Post-Execution Audit Remediation

- Replaced both bespoke/manual request completion loops with actual `OperationSpec::complete_when` composition inside the outer timeout.
- Added `DynamicRelayGroup::request_with_options`, activation-time membership observation for composite conditions, and bounded event-ID deduplication after relay tagging.
- Strengthened the Nyquist pool capacity test to prove capacity-one typed lag and a larger override's lossless burst delivery through a real request.
- Preserved triggering EOSE delivery by allowing the completion operator to forward a simultaneously queued downstream item before teardown.

## Issues Encountered

The GSD RED-evidence checker parses TAP rather than Rust harness output; each genuine Rust assertion failure was normalized into an equivalent persisted TAP record before gate validation.

## User Setup Required

None.

## Verification

- `cargo test --all-targets`
- `cargo test --doc`
- `cargo fmt --all -- --check`
- `cargo clippy --all-targets -- -D warnings`

All passed.

## Self-Check: PASSED

All four modified implementation/test files exist, all task and audit-remediation commits are present, and the complete quality gate passes.

## Next Phase Readiness

Phase 04's previously reported POOL-03 and GRUP-04 runtime-contract gaps are closed and ready for re-verification.

---
*Phase: 04-pool-and-multi-relay-composition*
*Completed: 2026-09-06*
