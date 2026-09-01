---
phase: 01-stream-contracts-and-client-surface
fixed_at: 2026-09-01T22:00:00Z
review_path: .planning/phases/01-stream-contracts-and-client-surface/01-REVIEW.md
iteration: 1
findings_in_scope: 2
fixed: 2
skipped: 0
status: all_fixed
---

# Phase 01: Code Review Fix Report

**Fixed at:** 2026-09-01T22:00:00Z
**Source review:** `.planning/phases/01-stream-contracts-and-client-surface/01-REVIEW.md`
**Iteration:** 1

**Summary:**
- Findings in scope: 2
- Fixed: 2
- Skipped: 0

## Fixed Issues

### CR-01: Publish acknowledgements are not correlated with the epoch that carried the EVENT

**Files modified:** `src/relay/protocol.rs`
**Commit:** 0603fb0
**Applied fix:** Preserved transport epochs on decoded relay messages and required a successful EVENT admission plus carrying-epoch equality before accepting an `OK`. Added regressions for old-epoch and pre-admission acknowledgements.
**Status:** fixed: requires human verification

### CR-02: An admitted request can shut down the shared backend after its remote state is already gone

**Files modified:** `src/relay/protocol.rs`
**Commit:** 27c12f8
**Applied fix:** Disarmed cleanup before yielding a carrying-epoch disconnect, finite-request EOSE, CLOSED, or operation-finished parent event. Added coverage for dropping at every terminal yield while retaining active-request cleanup.
**Status:** fixed: requires human verification

## Verification

Verification ran in the isolated review-fix worktree:

- `cargo test --lib relay::protocol -- --nocapture` — 18 passed
- `cargo clippy --lib -- -D warnings` — passed

---

_Fixed: 2026-09-01T22:00:00Z_
_Fixer: the agent (gsd-code-fixer)_
_Iteration: 1_
