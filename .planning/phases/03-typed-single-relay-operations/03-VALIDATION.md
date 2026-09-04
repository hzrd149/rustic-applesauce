---
phase: 03
slug: typed-single-relay-operations
status: draft
nyquist_compliant: true
wave_0_complete: true
created: 2026-09-04
---

# Phase 03 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Rust built-in harness + Tokio 1.53.1 `#[tokio::test]` and paused time |
| **Config file** | `Cargo.toml` |
| **Quick run command** | `cargo test --lib relay::protocol --quiet` |
| **Full suite command** | `cargo test --all-targets` |
| **Estimated runtime** | ~10 seconds |

---

## Sampling Rate

- **After every task commit:** Run `cargo test --lib relay::protocol --quiet`
- **After every plan wave:** Run `cargo test --all-targets`
- **Before `$gsd-verify-work`:** Full suite must be green
- **Max feedback latency:** 10 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 03-01-02 | 03-01 | 1 | NIP1-01 | T-03-01 | Malformed and oversized wire input is rejected without panic | unit/table | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| 03-01-01 | 03-01 | 1 | NIP1-02 | T-03-02 | Correlation identifiers cannot cross-route messages between operations | unit/integration | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| 03-02-01 | 03-02 | 2 | NIP1-03 | T-03-02-02 | Explicit retry reconstructs a fresh atomic operation | unit/paused-time | `cargo test --lib streams::operators::tests --quiet` | ✅ extend existing | ⬜ pending |
| 03-02-01 | 03-02 | 2 | NIP1-03 | T-03-02-03 | Factory sharing is first-poll lazy, bounded with typed lag, and cancels its sole child on final-subscriber drop | unit/concurrency | `cargo test --lib streams::operators::tests::shared_factory_is_inert_bounded_and_last_drop_cancels_child -- --exact --nocapture` | ❌ planned exact-name test | ⬜ pending |
| 03-02-02 | 03-02 | 2 | NIP1-04 | T-03-02-01 | Whole-request timeout is not reset by events | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| 03-03-01 | 03-03 | 3 | NIP1-05 | T-03-03-01 | Publish failure classification does not trigger ambiguous replay | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| 03-01-01 | 03-01 | 1 | NIP1-06 | T-03-03 | N/A | unit | `cargo test --lib relay::protocol::tests --quiet` | ✅ existing basis | ⬜ pending |
| 03-03-01 | 03-03 | 3 | NIP1-07 | T-03-03-01 | Convenience publishing never retries an admitted event | unit/doc | `cargo test --lib relay::protocol::tests --quiet` | ✅ planned exact-name test | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [x] Plan 03-01 Task 1 extends the fake typed socket/session harness for concurrent views, admission, terminals, and send/CLOSE counting before implementation.
- [x] Plans 03-02 Task 2 and 03-03 Task 1 require paused-time deadline tests before implementation.
- [x] Plan 03-01 Task 1 requires compile-oriented inert factory and distinct activation tests.
- [x] Plan 03-01 Task 2 requires relay-wide single-emission diagnostic tests.
- [x] Plan 03-03 Task 1 requires convenience-versus-explicit-retry replay-safety tests.

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [x] All tasks have `<automated>` verify or Wave 0 dependencies
- [x] Sampling continuity: no 3 consecutive tasks without automated verify
- [x] Wave 0 covers all MISSING references
- [x] No watch-mode flags
- [x] Feedback latency < 10 seconds
- [x] `nyquist_compliant: true` set in frontmatter

**Approval:** plan task map complete; execution pending
