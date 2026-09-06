---
phase: 04-pool-and-multi-relay-composition
plan: "03"
subsystem: relay-groups
tags: [rust, tokio, nostr, relay, pool, stream-composition]
requires:
  - phase: 04-01
    provides: canonical relay identity and pooled relay ownership
  - phase: 04-02
    provides: completion, sharing, merge, and bounded deduplication primitives
provides:
  - cold fixed and replay-latest dynamic relay-group operations
  - relay-provenance tagged outcomes and bounded exact-ID deduplication
  - typed request timeout and membership failure boundaries
affects: [v0.1-release-validation]
actuals:
  tokens: 10197
  tasks: 2
  commits: 5
tech-stack:
  added: []
  patterns: [operation-local group trees, keyed membership set diffs, tagged relay outcomes]
key-files:
  created: [src/relay/group.rs]
  modified: [src/relay/mod.rs, src/lib.rs]
key-decisions:
  - "Group values retain their RelayIdentity before merge and deduplication." 
  - "Dynamic membership uses replay-latest sharing with immediate zero-demand reset and operation-local child maps."
  - "Whole request deadlines emit one group-level timeout rather than fabricated per-relay cancellations."
requirements-completed: [GRUP-01, GRUP-02, GRUP-03, GRUP-04, GRUP-05, GRUP-06, GRUP-07]
duration: 14min
completed: 2026-09-06
status: complete
commits: 31
plan_head_before: 7f32cd3799094b2c3ebb7d379de4841805003016
---

# Phase 04 Plan 03: Relay Groups Summary

**Cold fixed and dynamic relay groups that preserve relay provenance, normalize membership, bound event-ID deduplication, and retain caller-owned pool-driver execution.**

## Performance

- **Duration:** 14 min
- **Completed:** 2026-09-06T19:17:10Z
- **Tasks:** 2/2
- **Files modified:** 5

## Accomplishments

- Added validated group defaults, fixed `RelayGroup` builders, tagged subscription/request/publish outcomes, selective event-ID deduplication, request conditions, grace, and whole-operation timeout handling.
- Added generic `DynamicRelayGroup` membership sharing with replay-latest attachment, normalized set diffs, exact child insertion/removal, frozen completion, typed membership failure, empty-source pending behavior, and request/publish builders.
- Curated the public relay exports and crate documentation without broad root-level relay re-exports.

## Task Commits

1. **Task 1: Deliver fixed-group fan-out, tagged partial outcomes, bounded dedup, and request completion**
   - `54cc934` test RED
   - `1f4c998` feature GREEN
2. **Task 2: Add shared replay-latest dynamic membership and exact churn lifecycle**
   - `0662573` test RED
   - `f31f3fa` feature GREEN
   - `a71d0a1` lifecycle test coverage

## Verification

- `cargo test --doc`
- `cargo test --lib relay::protocol -- --nocapture`
- `cargo fmt --all -- --check`
- `cargo clippy --all-targets -- -D warnings`
- `cargo test --all-targets`

## Decisions Made

- Group-local errors remain embedded in `RelayTagged` values, while timeout and membership-source failures are group-operation errors.
- A dynamic group shares only membership demand; each consumer owns its own merged relay-child operation tree.
- Normalized `RelayIdentity` is the sole membership key, so duplicates and reordering do not restart unchanged children.

## Deviations from Plan

### Auto-fixed Issues

**1. [Rule 3 - Blocking issue] Resolved Clippy type-complexity failures without erasing concrete public error types**

- **Found during:** Task 2 verification
- **Issue:** Clippy rejected the intentionally concrete relay/protocol error signatures under `-D warnings`.
- **Fix:** Added narrowly scoped, documented `type_complexity` allowances at the public contracts that must preserve typed relay and membership errors.
- **Files modified:** `src/relay/group.rs`
- **Verification:** `cargo clippy --all-targets -- -D warnings`
- **Committed in:** `f31f3fa`

## TDD Gate Compliance

Both task-level RED tests failed intentionally on their named behavior assertions before their corresponding feature commits. Focused GREEN commands and the full quality gate pass after implementation.

## Self-Check: PASSED

- Confirmed `src/relay/group.rs`, `src/relay/mod.rs`, and `src/lib.rs` exist.
- Confirmed all five task commits are present in git history.
- The persisted plan ledger measures five commits from `7f32cd3` to this summary's parent head.

---
*Phase: 04-pool-and-multi-relay-composition*
*Completed: 2026-09-06*
