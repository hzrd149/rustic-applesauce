---
phase: "04"
slug: "pool-and-multi-relay-composition"
status: draft
nyquist_compliant: true
wave_0_complete: false
wave_0_execution: plan-owned-red-first
created: "2026-09-06"
---

# Phase 04 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Rust built-in test harness plus Tokio 1.53.1 `#[tokio::test]` and `test-util` |
| **Config file** | None — Cargo manifest and colocated `#[cfg(test)]` modules |
| **Quick run command** | `cargo test --lib relay:: -- --nocapture` |
| **Full suite command** | `cargo test --doc && cargo test --lib relay::protocol -- --nocapture && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings && cargo test --all-targets` |
| **Estimated runtime** | Focused commands must remain under 60 seconds; record measured runtimes during execution |

---

## Sampling Rate

- **After every task commit:** Run the task's focused module test plus `cargo fmt --all -- --check`
- **After every plan wave:** Run `cargo test --lib`
- **Before `$gsd-verify-work`:** Full suite must be green
- **Max feedback latency:** Measure during Wave 0 and keep the focused command suitable for per-task use

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 04-01-01 | 01 | 1 | POOL-01, POOL-02 | T-04-01, T-04-02 | Reject ambiguous identities and linearize equivalent concurrent lookup to one pair | unit + async unit | `cargo test --lib relay::identity::tests -- --nocapture && cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | ❌ W0 — Task 1 RED owner | ⬜ pending |
| 04-01-02 | 01 | 1 | POOL-03, POOL-04 | T-04-03, T-04-04 | Keep defaults immutable; stale/remove/shutdown paths terminate and await exactly once | unit + paused-time async | `cargo test --lib relay::pool::tests::defaults_are_immutable_and_overridable -- --exact --nocapture && cargo test --lib relay::pool::tests::removal_stales_handles_and_recreation_gets_a_fresh_generation -- --exact --nocapture && cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture` | ❌ W0 — Task 2 RED owner | ⬜ pending |
| 04-02-01 | 02 | 2 | GRUP-04, GRUP-05 | T-04-06, T-04-07 | Share one activation, retain one bounded latest value, and drop the total tree on completion | async + paused-time unit | `cargo test --lib streams::operators::tests::complete_when_drops_one_shared_tree -- --exact --nocapture && cargo test --lib streams::share::tests::replay_latest_is_ref_counted_atomic_and_resets -- --exact --nocapture` | ❌ W0 — Task 1 RED owner | ⬜ pending |
| 04-02-02 | 02 | 2 | GRUP-02 | T-04-08, T-04-09 | Preserve tagged readiness/internal order and bound activation-local dedup state | async + unit | `cargo test --lib streams::operators::tests::tagged_merge_preserves_child_order_and_ready_arrival -- --exact --nocapture && cargo test --lib streams::operators::tests::dedup_preserves_first_tag_and_reemits_after_eviction -- --exact --nocapture` | ❌ W0 — Task 2 RED owner | ⬜ pending |
| 04-03-01 | 03 | 3 | GRUP-01, GRUP-02, GRUP-03, GRUP-04, GRUP-07 | T-04-12, T-04-13, T-04-14 | Fan out once, retain provenance/partial outcomes, and make completion/timeout/empty behavior deterministic | async + paused-time unit | `cargo test --lib relay::group::tests::fixed_group_fans_out_once_per_identity -- --exact --nocapture && cargo test --lib relay::group::tests::merge_retains_relay_tag_and_terminal_outcome -- --exact --nocapture && cargo test --lib relay::group::tests::default_request_forwards_eose_then_completes_after_grace -- --exact --nocapture && cargo test --lib relay::group::tests::fixed_empty_operations_complete_without_items -- --exact --nocapture` | ❌ W0 — Task 1 RED owner | ⬜ pending |
| 04-03-02 | 03 | 3 | GRUP-05, GRUP-06, GRUP-07 | T-04-11, T-04-15 | Diff membership exactly and fuse completion/failure/timeout teardown once | async + paused-time unit | `cargo test --lib relay::group::tests::dynamic_group_diffs_members_without_restarts -- --exact --nocapture && cargo test --lib relay::group::tests::equivalent_membership_is_a_noop -- --exact --nocapture && cargo test --lib relay::group::tests::membership_completion_freezes_and_failure_drops_children_once -- --exact --nocapture && cargo test --lib relay::group::tests::empty_group_behavior_is_documented_in_tests -- --exact --nocapture && cargo test --lib relay::group::tests::dynamic_request_timeout_fuses_and_drops_every_dependency -- --exact --nocapture` | ❌ W0 — Task 2 RED owner | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

`nyquist_compliant: true` records that every behavior task now has a runnable command, a named RED-first fixture owner, and an explicit dependency gate. `wave_0_complete: false` remains accurate until execution creates and runs these implementation-time tests; this planning revision does not claim that missing Rust modules already exist.

- [ ] Plan 04-01 Task 1 — create `src/relay/identity.rs` canonicalization/rejection tests and the `src/relay/pool.rs` fake factory/driver construction fixture before tracer production edits.
- [ ] Plan 04-01 Task 2 — extend the pool fixture with defaults, stale-handle, removal/recreation, and aggregate-cleanup counters before lifecycle production edits; blocked on Task 1 GREEN.
- [ ] Plan 04-02 Task 1 — create `src/streams/operators.rs` complete_when tests and `src/streams/share.rs` replay-one/ref-count tests before production edits; blocked on Plan 04-01.
- [ ] Plan 04-02 Task 2 — add readiness-order tagged merge and selective LRU dedup tests before production edits; blocked on Task 1 GREEN.
- [ ] Plan 04-03 Task 1 — create `src/relay/group.rs` controllable pooled-child/fixed-group fixtures before production edits; blocked on Plans 04-01 and 04-02.
- [ ] Plan 04-03 Task 2 — extend the group fixture with dynamic membership/churn/race cases before production edits; blocked on Task 1 GREEN.

Dependency chain: `04-01 Task 1 → 04-01 Task 2 → 04-02 Task 1 → 04-02 Task 2 → 04-03 Task 1 → 04-03 Task 2`. The plan frontmatter enforces the cross-plan edges; XML task order plus each plan's `<wave_0_validation_gate>` enforces the intra-plan edges.

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [x] All six implementation tasks have a runnable `<automated>` verify and a named RED-first Wave 0 owner
- [x] Sampling continuity: every task ends with focused automated verification
- [x] Wave 0 planning covers all five missing fixture locations with explicit owners and dependency gates
- [x] No watch-mode flags
- [ ] Wave 0 fixture files exist and have recorded RED evidence — executor-owned; remains false before implementation
- [ ] Feedback latency measured and acceptable for per-task sampling
- [x] `nyquist_compliant: true` set for the complete plan-level verification map

**Approval:** plan coverage approved; implementation evidence pending
