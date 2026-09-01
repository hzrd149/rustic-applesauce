---
phase: 01-stream-contracts-and-client-surface
verified: 2026-09-01T21:28:37Z
status: passed
score: 5/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 4/5
  gaps_closed:
    - "Publish admission and terminal outcomes are now correlated to the epoch that carries the EVENT."
    - "REQ cleanup remains unarmed until successful admission, so failed startup cannot CLOSE or stop the shared backend."
  gaps_remaining: []
  regressions: []
---

# Phase 1: Stream Contracts and Client Surface Verification Report

**Phase Goal:** Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Verified:** 2026-09-01T21:28:37Z
**Status:** passed
**Re-verification:** Yes — after gap-closure Plan 01-17

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Constructing and cloning operation values is inert; polling/dropping visibly acquires/releases demand. | ✓ VERIFIED | Regression suite passes inert construction, independent-operation, activation, completion, and managed demand-release tests. |
| 2 | Lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes are typed and unambiguous. | ✓ VERIFIED | `send_event_at_epoch` returns the carrying epoch; publish records `sent_epoch` before processing queued lifecycle events and only terminates on its matching disconnect. `CloseReqOnDrop` starts unarmed and is armed only after successful admission. Six exact behavioral regressions pass. |
| 3 | Slow consumers cannot indefinitely block shared work and bounded loss is explicit. | ✓ VERIFIED | Bounded multicast/read tests pass, including missed counts, independent lag, recovery, strict fusion, and producer saturation. |
| 4 | A consumer can stop a driver deterministically from every lifecycle state. | ✓ VERIFIED | Driver and managed-connection shutdown tests pass, including a full work queue and every wait category. |
| 5 | The compiled public crate is client-only and excludes deferred experiments. | ✓ VERIFIED | `src/lib.rs` exposes only event, relay, streams, and transport; Cargo has one client binary and no deferred server/store/model/Unix/JSONL/NAK modules or targets. |

**Score:** 5/5 truths verified (0 behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/operation.rs` | Lazy operation contract | ✓ VERIFIED | Substantive, exported, and behaviorally tested. |
| `src/streams/read.rs`, `src/streams/multicast.rs` | Bounded typed delivery | ✓ VERIFIED | Substantive, wired, and behaviorally tested. |
| `src/streams/driver.rs` | Permanent deterministic shutdown | ✓ VERIFIED | Substantive and tested across shutdown wait categories. |
| `src/transport/connection.rs` | Managed lifecycle and epoch-checked admission | ✓ VERIFIED | Expected-epoch sends return typed stale/not-open outcomes; reconnect and shutdown tests pass. |
| `src/relay/protocol.rs` | Typed operations, epoch correlation, and admission-aware cleanup | ✓ VERIFIED | Wired through `Nip01Codec`, retained Multiplex forwarding, `Relay::publish`, and `Relay::req_with_mode`; exact Plan 17 regressions pass. |
| Cargo registries and facade | Client-only compiled surface | ✓ VERIFIED | Only the v0.1 client foundation is registered and compiled. |
| `README.md` | Public lifecycle contracts | ✓ VERIFIED | Documentation remains present and both rustdoc examples compile. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| operation poll/drop | demand lease | activation and RAII | ✓ WIRED | Exact release and fusion are tested. |
| bounded source | independent consumers | `StreamError::Lagged` | ✓ WIRED | Explicit loss and recovery are tested. |
| `Multiplex::relay_events_with_open_epoch` | inner typed socket | atomic forwarding | ✓ WIRED | Existing Plan 16 regressions pass. |
| REQ sampled epoch | managed send | `send_req_at_epoch` → `send_at_epoch` | ✓ WIRED | Admission returns the carrying epoch; stale attempts do not report Opened. |
| publish sampled epoch | managed send | `send_event_at_epoch` → `send_at_epoch` | ✓ WIRED | A stale epoch-1 admission writes no EVENT; epoch 2 carries exactly one EVENT. |
| `PublishEvent::Sent` and disconnect | admitted EVENT epoch | `sent_epoch` | ✓ WIRED | State is updated before yielding Sent; obsolete disconnects are ignored and carrying-epoch disconnect is terminal without replay. |
| successful REQ admission | cleanup guard | `CloseReqOnDrop::armed` | ✓ WIRED | Capability/send failures leave the guard inert; successful admission arms exactly one CLOSE owner. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| `Multiplex<Nip01Codec<ManagedSocket>>` | current epoch | managed lifecycle snapshot | Yes | ✓ FLOWING |
| REQ startup | `ReqEvent::Opened.epoch` | acknowledged expected-epoch admission | Yes | ✓ FLOWING |
| publish startup | Sent/disconnect correlation | carrying epoch returned by admitted send | Yes | ✓ FLOWING |
| REQ cleanup | whether remote state may exist | guard armed only by successful admission | Yes | ✓ FLOWING |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Publish replacement-epoch admission | exact named Plan 17 test | 1 passed | ✓ PASS |
| Carrying-epoch disconnect without replay | exact named Plan 17 test | 1 passed | ✓ PASS |
| Unsupported REQ has no pre-admission cleanup | exact named Plan 17 test | 1 passed | ✓ PASS |
| Failed epoch-aware and epoch-agnostic REQ admission has no cleanup | exact named Plan 17 test | 1 passed | ✓ PASS |
| Admitted REQ drop closes exactly once | exact named Plan 17 test | 1 passed | ✓ PASS |
| Saturated admitted cleanup remains observable | exact named Plan 17 test | 1 passed | ✓ PASS |
| Complete targets | `cargo test --all-targets` | 64 passed, 0 failed, 0 ignored | ✓ PASS |
| Rustdoc | `cargo test --doc` | 2 passed | ✓ PASS |
| Format and warnings-denied lint | `cargo fmt --all -- --check`; `cargo clippy --all-targets -- -D warnings` | Pass | ✓ PASS |

### Probe Execution

No standalone probe scripts are declared or present.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| STRM-01 | 01-01, 01-12–15 | ✓ SATISFIED | Inert construction/cloning and first-poll activation are behaviorally tested. |
| STRM-02 | 01-01, 01-12–15 | ✓ SATISFIED | Poll/drop demand acquisition and exact release are behaviorally tested. |
| STRM-03 | 01-01/02/03/09, 01-12–17 | ✓ SATISFIED | Typed outcome tests pass; Plan 17 closes publish epoch attribution and pre-admission cleanup ambiguity. |
| STRM-04 | 01-02, 01-12–14 | ✓ SATISFIED | Bounded fan-out, explicit missed counts, independent lag, and recovery are tested. |
| STRM-05 | 01-03, 01-12–15 | ✓ SATISFIED | Synchronous permanent shutdown and lifecycle wakeups are tested. |
| REL-01 | 01-04–12, 01-14–16 | ✓ SATISFIED | Compiled registry is client-only; retained wrapper composition tests pass. |
| REL-02 | 01-02/09, 01-12–14 | ✓ SATISFIED | Invalid capacities/configuration/setup return typed errors and are tested. |

All seven Phase 1 IDs are claimed by PLAN frontmatter and mapped to Phase 1; none is orphaned. Stale checkbox/traceability labels in `REQUIREMENTS.md` are planning-state metadata, not contradictory implementation evidence.

### Test Quality Audit

| Test Area | Linked Req | Active | Skipped | Circular | Assertion Level | Verdict |
|---|---|---:|---:|---|---|---|
| operation contracts | STRM-01/02 | 4+ | 0 | No | Behavioral | PASS |
| bounded delivery | STRM-03/04, REL-02 | 10+ | 0 | No | Behavioral/value | PASS |
| managed lifecycle | STRM-03/05 | 14+ | 0 | No | Behavioral | PASS |
| Multiplex and epoch-bound REQ | STRM-03, REL-01 | 3+ | 0 | No | Behavioral/value | PASS |
| publish epoch correlation | STRM-03 | 2 | 0 | No | Deterministic behavioral | PASS |
| admission-aware REQ cleanup | STRM-03 | 4 | 0 | No | Behavioral/value | PASS |

**Disabled requirement tests:** 0. **Circular patterns:** 0. **Insufficient assertions:** 0.

The replacement race uses `Notify` gates rather than sleeps and asserts outcome counts plus the exact carrying-epoch send record. Cleanup tests use independent counters for admission, CLOSE, and shutdown, proving absence as well as success behavior.

### Anti-Patterns Found

No unreferenced `TBD`, `FIXME`, `XXX`, disabled requirement tests, placeholder implementation, or hardcoded empty user-visible flow was found in phase artifacts.

### Decision Coverage

All 18 trackable `CONTEXT.md` decisions are honored by shipped artifacts. This warning-only gate reported 18/18 honored.

### Human Verification Required

N/A — infrastructure/foundation phase with no user-facing elements. Every behavior-dependent lifecycle invariant has a passing deterministic test.

### Deferred Items

None.

### Gaps Summary

No remaining gaps. Plan 17 closes both prior blockers with substantive production wiring and deterministic behavioral evidence: EVENT admission and terminal outcomes share one carrying epoch, while REQ cleanup ownership begins only after successful admission. Previously verified Phase 1 truths pass regression checks, and the complete format, target, doctest, and warnings-denied Clippy gates are green.

---

_Verified: 2026-09-01T21:28:37Z_
_Verifier: the agent (gsd-verifier)_
