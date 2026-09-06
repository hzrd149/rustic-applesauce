---
phase: "04"
slug: "pool-and-multi-relay-composition"
status: validated
nyquist_compliant: true
wave_0_complete: true
wave_0_execution: completed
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
| **Quick run command** | `cargo test --test phase04_nyquist -- --nocapture` |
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
| 04-01-01 | 01 | 1 | POOL-01, POOL-02 | T-04-01, T-04-02 | Canonical identity plus one-entry concurrent pooling | unit + async unit | `cargo test --lib relay::identity::tests -- --nocapture && cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | ✅ | ✅ green |
| 04-01-02 | 01 | 1 | POOL-03, POOL-04 | T-04-03, T-04-04 | Immutable defaults and lifecycle cleanup | integration + paused-time async | `cargo test --test phase04_nyquist pool_defaults_remain_immutable_across_independent_overrides -- --exact --nocapture && cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture` | ✅ `tests/phase04_nyquist.rs` | ✅ green |
| 04-02-01 | 02 | 2 | GRUP-04, GRUP-05 | T-04-06, T-04-07 | Shared completion and replay-latest lifecycle | async + paused-time unit | `cargo test --lib streams::operators::tests::complete_when_drops_one_shared_tree -- --exact --nocapture && cargo test --lib streams::share::tests::replay_latest_is_ref_counted_atomic_and_resets -- --exact --nocapture` | ✅ | ✅ green |
| 04-02-02 | 02 | 2 | GRUP-02 | T-04-08, T-04-09 | Bounded first-seen deduplication and provenance | integration unit | `cargo test --test phase04_nyquist group_deduplication_keeps_first_provenance_and_reemits_after_bounded_eviction -- --exact --nocapture` | ✅ `tests/phase04_nyquist.rs` | ✅ green |
| 04-03-01 | 03 | 3 | GRUP-01, GRUP-02, GRUP-03, GRUP-04, GRUP-07 | T-04-12, T-04-13, T-04-14 | Cold normalized fan-out, tagged partial outcomes, grace, empty-pending behavior, and whole-timeout teardown | integration + paused-time async | `cargo test --test phase04_nyquist fixed_group_is_cold_deduplicates_members_and_activations_stay_independent -- --exact --nocapture && cargo test --test phase04_nyquist fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace -- --exact --nocapture && cargo test --test phase04_nyquist dynamic_all_silent_request_times_out_at_group_boundary_and_tears_down_once -- --exact --nocapture` | ✅ `tests/phase04_nyquist.rs` | ✅ green |
| 04-03-02 | 03 | 3 | GRUP-05, GRUP-06, GRUP-07 | T-04-11, T-04-15 | Open-empty transition, exact removal, normalized membership, fused timeout, and competing terminal schedules | integration + paused-time async | `cargo test --test phase04_nyquist dynamic_open_empty_membership_waits_then_starts_exactly_one_child -- --exact --nocapture && cargo test --test phase04_nyquist dynamic_membership_removal_cancels_only_the_removed_live_child -- --exact --nocapture && cargo test --test phase04_nyquist dynamic_request_timeout_is_one_group_terminal_outcome -- --exact --nocapture && cargo test --test phase04_nyquist dynamic_request_competing_terminal_schedules_fuse_one_outcome_and_cleanup_once -- --exact --nocapture && cargo test --test phase04_nyquist dynamic_request_completion_membership_change_child_terminal_and_drop_are_single_terminal_paths -- --exact --nocapture` | ✅ `tests/phase04_nyquist.rs` | ✅ green |
| 04-04-01 | 04 | 4 | POOL-03 | T-04-03, T-04-04 | Capacity controls activation-local bounded delivery; overflow is observable and teardown is structural | async unit + integration | `cargo test --lib relay::pool::tests::operation_capacity_bounds_delivery_and_reports_lag -- --exact --nocapture && cargo test --test phase04_nyquist pool_operation_capacity_is_runtime_effective_and_overridable -- --exact --nocapture` | ✅ `src/relay/pool.rs`, `tests/phase04_nyquist.rs` | ✅ green |
| 04-04-02 | 04 | 4 | GRUP-04 | T-04-06 | A queued completion signal cannot starve behind a continually ready source and drops one shared tree | async unit | `cargo test --lib streams::operators::tests::complete_when_ready_condition_cannot_starve_behind_ready_downstream -- --exact --nocapture && cargo test --lib streams::operators::tests::complete_when_drops_one_shared_tree -- --exact --nocapture` | ✅ `src/streams/operators.rs` | ✅ green |
| 04-04-03 | 04 | 4 | GRUP-04 | T-04-14, T-04-15 | Distinct-event and nested completion latches are activation-local; group timeout remains a fused group-level outcome | async unit + paused-time integration | `cargo test --lib relay::group::tests::all_condition_latches_predicates_across_distinct_events -- --exact --nocapture && cargo test --test phase04_nyquist group_requests_use_complete_when_before_outer_timeout -- --exact --nocapture && cargo test --test phase04_nyquist group_all_condition_is_activation_local_across_separate_events -- --exact --nocapture` | ✅ `src/relay/group.rs`, `tests/phase04_nyquist.rs` | ✅ green |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

`nyquist_compliant: true` is now backed by executed behavioral checks. The integration fixture uses only public pool/group contracts and controllable typed relay sockets; it does not inspect implementation state.

- [x] Phase-owned implementation tests executed during Plan 04 completion.
- [x] Nyquist integration fixture added in `tests/phase04_nyquist.rs` for the previously partial requirements.

Dependency chain: `04-01 Task 1 → 04-01 Task 2 → 04-02 Task 1 → 04-02 Task 2 → 04-03 Task 1 → 04-03 Task 2 → 04-04 Tasks 1–3`. The plan frontmatter enforces the cross-plan edges; XML task order plus each plan's `<wave_0_validation_gate>` enforces the intra-plan edges.

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [x] All nine implementation tasks have a runnable `<automated>` verify and a named RED-first Wave 0 owner
- [x] Sampling continuity: every task ends with focused automated verification
- [x] Wave 0 planning covers all five missing fixture locations with explicit owners and dependency gates
- [x] No watch-mode flags
- [x] Behavioral fixture file exists and all six focused tests pass
- [x] Focused integration suite measured at under one second after compilation
- [x] `nyquist_compliant: true` set for the complete plan-level verification map

**Approval:** validated by executed public-API behavioral tests and the full Cargo quality gate.

## Validation Audit 2026-09-06

| Metric | Count |
|--------|-------|
| Gaps found | 7 |
| Resolved | 7 |
| Escalated | 0 |

### Audit Trail

| Requirement | Behavioral test | Result |
|-------------|-----------------|--------|
| POOL-03 | `pool_defaults_remain_immutable_across_independent_overrides` | green |
| GRUP-01 | `fixed_group_is_cold_deduplicates_members_and_activations_stay_independent` | green |
| GRUP-02 | `group_deduplication_keeps_first_provenance_and_reemits_after_bounded_eviction` | green |
| GRUP-03 | `fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace` | green |
| GRUP-04 | `fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace` | green |
| GRUP-05 | `dynamic_open_empty_membership_waits_then_starts_exactly_one_child`; `dynamic_membership_removal_cancels_only_the_removed_live_child` | green |
| GRUP-07 | `dynamic_open_empty_membership_waits_then_starts_exactly_one_child`; `dynamic_request_timeout_is_one_group_terminal_outcome` | green |
| T-04-14 / GRUP-04 | `dynamic_all_silent_request_times_out_at_group_boundary_and_tears_down_once` | green — paused clock, two active silent children, one group timeout, exact child and membership teardown |
| T-04-15 / GRUP-04, GRUP-05, GRUP-07 | `dynamic_request_competing_terminal_schedules_fuse_one_outcome_and_cleanup_once`; `dynamic_request_completion_membership_change_child_terminal_and_drop_are_single_terminal_paths` | green — completion, membership change/error, child terminal, drop, and deadline schedules fuse without duplicate teardown |

## Validation Audit 2026-09-06 (Security Gaps)

| Metric | Count |
|--------|-------|
| Gaps found | 2 |
| Resolved | 2 |
| Escalated | 0 |

## Validation Audit 2026-09-06 (Post-04-04 Coverage Re-audit)

| Metric | Count |
|--------|-------|
| Gaps found | 0 behavioral / 3 traceability entries |
| Resolved | 3 |
| Escalated | 0 |

All 04-04 behavioral requirements already had passing adversarial tests. This re-audit added their omitted task-level verification-map entries and reran the relevant test suites and full quality gate.
