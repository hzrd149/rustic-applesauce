---
phase: 03
slug: typed-single-relay-operations
status: draft
nyquist_compliant: false
wave_0_complete: false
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
| TBD | TBD | TBD | NIP1-01 | T-03-01 | Malformed and oversized wire input is rejected without panic | unit/table | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| TBD | TBD | TBD | NIP1-02 | T-03-02 | Correlation identifiers cannot cross-route messages between operations | unit/integration | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| TBD | TBD | TBD | NIP1-03 | — | N/A | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| TBD | TBD | TBD | NIP1-04 | — | N/A | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| TBD | TBD | TBD | NIP1-05 | T-03-03 | Publish failure classification does not trigger ambiguous replay | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing | ⬜ pending |
| TBD | TBD | TBD | NIP1-06 | — | N/A | unit | `cargo test --lib relay::protocol::tests --quiet` | ✅ existing basis | ⬜ pending |
| TBD | TBD | TBD | NIP1-07 | T-03-03 | Convenience publishing never retries an admitted event | unit/doc | `cargo test --lib relay::protocol::tests --quiet` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] Extend `src/relay/protocol.rs` tests with a reusable fake typed socket/session harness supporting concurrent views, admission control, terminal events, and send/CLOSE counting.
- [ ] Add paused-time request and publish deadline tests before implementing timeout composition.
- [ ] Add compile-oriented API tests proving factory clone inertness and distinct IDs/views across activations.
- [ ] Add diagnostic-source tests proving NOTICE and decode diagnostics are emitted once relay-wide.
- [ ] Add publish replay-safety tests contrasting the convenience API with explicitly composed retry.

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 10 seconds
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
