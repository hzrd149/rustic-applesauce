---
phase: 04-pool-and-multi-relay-composition
plan: "02"
subsystem: streams
tags: [tokio, streams, sharing, lru, composition]
requires:
  - phase: 04-01
    provides: validated Capacity and direct lru dependency
provides:
  - one-activation completion observation for OperationSpec
  - ref-counted replay-latest shared views
  - readiness-order keyed merge and selective bounded deduplication
affects: [04-03, relay-groups]
actuals:
  tokens: 3499
  tasks: 2
  commits: 4
tech-stack:
  added: []
  patterns: [activation-local shared ownership, StreamMap keyed merge, bounded LRU deduplication]
key-files:
  created: []
  modified: [src/streams/operation.rs, src/streams/operators.rs, src/streams/share.rs, src/streams/mod.rs]
key-decisions:
  - "complete_when owns two views of one immediate-reset Shared generation and exposes ShareError at its boundary."
  - "Replay-latest is an opt-in ShareConfig mode whose snapshot and live receiver are established under one generation lock."
  - "TaggedMerge uses StreamMap and dedup_lru_by accepts a caller-controlled optional-key extractor."
requirements-completed: [GRUP-02, GRUP-04, GRUP-05]
coverage:
  - id: D1
    description: Operation completion shares one source activation and tears down its tree.
    requirement: GRUP-04
    verification:
      - kind: unit
        ref: src/streams/operators.rs#complete_when_drops_one_shared_tree
        status: pass
    human_judgment: false
  - id: D2
    description: Shared replay-latest views remain bounded, ref-counted, and reset with their generation.
    requirement: GRUP-05
    verification:
      - kind: unit
        ref: src/streams/share.rs#replay_latest_is_ref_counted_atomic_and_resets
        status: pass
    human_judgment: false
  - id: D3
    description: Tagged child streams preserve readiness provenance and optional-key LRU dedup retains first observed values.
    requirement: GRUP-02
    verification:
      - kind: unit
        ref: src/streams/operators.rs#tagged_merge_preserves_child_order_and_ready_arrival
        status: pass
      - kind: unit
        ref: src/streams/operators.rs#dedup_preserves_first_tag_and_reemits_after_eviction
        status: pass
    human_judgment: false
duration: 10min
completed: 2026-09-06
status: complete
commits: 36
plan_head_before: ed55660e261eb84abc1be88e50b7e896dc912415
---

# Phase 04 Plan 02: Stream Composition Kernel Summary

**Reusable cold-operation completion, replay-latest sharing, keyed readiness merge, and bounded selective deduplication for relay-group composition.**

## Performance

- **Duration:** 10 min
- **Started:** 2026-09-06T18:51:56Z
- **Completed:** 2026-09-06T19:01:55Z
- **Tasks:** 2/2
- **Files modified:** 4

## Accomplishments

- Added `OperationSpec::complete_when` and `factory_complete_when`, sharing exactly one source activation between downstream and condition views.
- Added opt-in `ShareConfig::with_replay_latest`, atomically replaying the live generation's latest value and clearing it on reset.
- Added public `Tagged`, `TaggedMerge`, and `dedup_lru_by` operators with bounded, activation-local state.

## Task Commits

1. **Task 1: Share one activation with its completion observer and latest membership views**
   - `837af90` test RED
   - `e2ddd0d` feature GREEN
2. **Task 2: Merge tagged children by readiness and deduplicate selected IDs in bounded state**
   - `e278707` test RED
   - `a8ba85f` feature GREEN

## Decisions Made

- Completion conditions emit `Result` values with `ShareError`, preserving source and bounded-lag failures at the composition boundary.
- Replay storage lives in each `Shared` generation and is populated under the same lock that attaches live receivers.
- The generic deduplicator remains domain-neutral through its caller-supplied optional extractor.

## Deviations from Plan

None - plan executed as specified.

## Verification

- `cargo test --doc`
- `cargo test --lib relay::protocol -- --nocapture`
- `cargo fmt --all -- --check`
- `cargo clippy --all-targets -- -D warnings`
- `cargo test --all-targets`

## Next Phase Readiness

Plan 04-03 can compose fixed and dynamic relay-group operations from the public stream primitives without introducing a second coordinator.

## Self-Check: PASSED

- Confirmed all four modified stream files exist.
- Confirmed task commits `837af90`, `e2ddd0d`, `e278707`, and `a8ba85f` exist in git history.
