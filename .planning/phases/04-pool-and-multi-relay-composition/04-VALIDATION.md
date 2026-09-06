---
phase: "04"
slug: "pool-and-multi-relay-composition"
status: draft
nyquist_compliant: false
wave_0_complete: false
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
| **Full suite command** | `cargo test --lib && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` |
| **Estimated runtime** | Measure during Wave 0 |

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
| 04-01-01 | 01 | 1 | POOL-01 | T-04-01 | Reject credentials/fragments and preserve identity-bearing URL data | unit | `cargo test --lib relay::identity::tests -- --nocapture` | ❌ W0 | ⬜ pending |
| 04-01-02 | 01 | 1 | POOL-02 | T-04-02 | Equivalent concurrent lookups cannot multiply owned drivers | async unit | `cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-01-03 | 01 | 1 | POOL-03 | T-04-02 | Defaults and overrides remain bounded and inert | unit | `cargo test --lib relay::pool::tests::defaults_are_immutable_and_overridable -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-01-04 | 01 | 1 | POOL-04 | T-04-02 | Removal and shutdown await all child cleanup | paused-time async | `cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-02-01 | 02 | 2 | GRUP-01 | T-04-02 | Fan-out is once per normalized identity | async unit | `cargo test --lib relay::group::tests::fixed_group_fans_out_once_per_identity -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-02-02 | 02 | 2 | GRUP-02 | Dedup state is bounded and operation-local | unit | `cargo test --lib streams::operators::tests::dedup_preserves_first_tag_and_reemits_after_eviction -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-02-03 | 02 | 2 | GRUP-03 | Relay provenance and terminal outcomes remain observable | async unit | `cargo test --lib relay::group::tests::merge_retains_relay_tag_and_terminal_outcome -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-03-01 | 03 | 3 | GRUP-04 | T-04-02 | Completion drops one shared upstream tree | paused-time async | `cargo test --lib streams::operators::tests::complete_when_drops_one_shared_tree -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-03-02 | 03 | 3 | GRUP-05 | T-04-02 | Membership churn starts and drops only changed children | async unit | `cargo test --lib relay::group::tests::dynamic_group_diffs_members_without_restarts -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-03-03 | 03 | 3 | GRUP-06 | Equivalent membership emissions are no-ops | async unit | `cargo test --lib relay::group::tests::equivalent_membership_is_a_noop -- --exact --nocapture` | ❌ W0 | ⬜ pending |
| 04-03-04 | 03 | 3 | GRUP-07 | Empty fixed and dynamic groups have deterministic behavior | async unit | `cargo test --lib relay::group::tests::empty_group_behavior_is_documented_in_tests -- --exact --nocapture` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `src/relay/identity.rs` — tests for every locked canonicalization and rejection case
- [ ] `src/relay/pool.rs` — fake factory/driver fixture with construction, stale-handle, removal, and aggregate-cleanup counters
- [ ] `src/relay/group.rs` — controllable membership and child-operation fixtures
- [ ] `src/streams/operators.rs` — tests for `complete_when`, selective LRU dedup, and readiness-order tagged merge
- [ ] `src/streams/share.rs` — replay-one/ref-count lifecycle tests, including latest-value attachment, zero-demand inertness, and reset/restart behavior

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency measured and acceptable for per-task sampling
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
