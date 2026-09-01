---
phase: 01-stream-contracts-and-client-surface
verified: 2026-09-01T13:36:43Z
status: gaps_found
score: 2/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 3/5
  gaps_closed:
    - "ManagedSocket now implements the retained stream/RawRelaySocket bridge and active protocol composition tests pass."
    - "Cargo now registers the retained binary and the demo/README use current public APIs."
  gaps_remaining: []
  regressions:
    - "Operations created while a shared connection is already open miss the non-replayed Opened event."
    - "Managed-driver shutdown and demand notifications have check-to-wait lost-wakeup races."
    - "REQ cleanup silently discards command-queue saturation."
gaps:
  - truth: "A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes rather than panics or ambiguous stream termination."
    status: failed
    reason: "CloseReqOnDrop ignores a saturated CLOSE enqueue, so cancellation failure is silent."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "CloseReqOnDrop::drop discards close_req's Result at lines 708-711."
      - path: "src/transport/connection.rs"
        issue: "ManagedSocket::try_send reports LeaseSendError::Saturated, but REQ cleanup discards it."
    missing:
      - "Out-of-band/driver-owned REQ cancellation or an observable failure/teardown policy."
      - "A capacity-one saturated-cleanup behavioral test."
  - truth: "A consumer can stop a driver deterministically from any lifecycle state."
    status: failed
    reason: "Lifecycle loops check predicates before registering Notify waiters; notify_waiters stores no permit, so shutdown/demand wakeups can be lost."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "Dormant, connecting, backoff, and open waits register changed.notified() after condition checks (lines 787-963)."
    missing:
      - "Race-safe waiter registration and barrier-controlled tests for every lifecycle state."
  - truth: "The compiled public crate exposes a usable v0.1 client stream/WebSocket/NIP-01 surface and excludes deferred experiments."
    status: failed
    reason: "The bridge compiles, but a second request/publish on an already-open epoch waits for a future non-replayed Opened event and may never send."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "REQ/publish sending is gated on consuming a future Opened event (lines 592-672)."
      - path: "src/transport/connection.rs"
        issue: "subscribe() does not atomically seed the current open epoch; Opened is broadcast only at connection establishment."
    missing:
      - "Atomic subscribe/current-epoch handshake or latest-state replay."
      - "Sequential/concurrent tests starting another operation on an open epoch."
---

# Phase 1: Stream Contracts and Client Surface Verification Report

**Phase Goal:** Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Verified:** 2026-09-01T13:36:43Z
**Status:** gaps_found
**Re-verification:** Yes — after gap-closure plans 01-13 and 01-14

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Construct/clone is inert; poll/drop visibly acquires/releases demand. | ✓ VERIFIED | Active primitive and concrete tests prove inert construction, first-poll acquisition, exact RAII release, independent activation, failure, and fusion. |
| 2 | Lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid configuration remain typed and unambiguous. | ✗ FAILED | Saturated REQ cleanup is explicitly discarded, making cancellation failure silent. |
| 3 | Slow consumers cannot indefinitely block shared work and loss is explicit. | ✓ VERIFIED | Active multicast and managed-transport tests prove independent bounded receivers, missed counts, recovery, and strict fusion. |
| 4 | A driver stops deterministically from every lifecycle state. | ✗ FAILED | The concrete managed driver has lost-wakeup windows around `Notify`; generic shutdown tests do not exercise them. |
| 5 | The compiled crate provides a usable client WebSocket/NIP-01 surface and excludes deferred experiments. | ✗ FAILED | Binary/bridge/pruning pass, but operations begun on an already-open shared epoch may never send. |

**Score:** 2/5 truths verified (0 behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/operation.rs` | Lazy operation contract | ✓ VERIFIED | Substantive, exported, actively tested. |
| `src/streams/read.rs`, `src/streams/multicast.rs` | Bounded typed delivery | ✓ VERIFIED | Substantive and behaviorally tested. |
| `src/streams/driver.rs` | Generic shutdown contract | ✓ VERIFIED | Four generic wait categories tested. |
| `src/transport/connection.rs` | Managed WebSocket and stream bridge | ⚠ PARTIAL | Bridge exists; current-epoch seeding and race-safe wakeups do not. |
| `src/relay/protocol.rs` | Typed NIP-01 operations | ⚠ PARTIAL | Active composition tests exist; already-open startup and saturated cancellation are defective. |
| `Cargo.toml`, `src/main.rs`, demo | Compiled executable path | ✓ VERIFIED | Cargo metadata lists one library and one binary; target discovery reaches the demo. |
| crate registries | Client-only facade | ✓ VERIFIED | Store/model/server/Unix/JSONL/NAK surfaces are absent. |
| `README.md` | Accurate public contracts | ⚠ PARTIAL | Examples are current, but shutdown/cancellation claims overstate behavior. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `Operation::poll_next` | lease | activation/RAII | ✓ WIRED | Exact release and fusion tested. |
| bounded broadcast | consumers | `StreamError::Lagged` | ✓ WIRED | Explicit loss/recovery tested. |
| `ManagedSocket` | `Nip01Codec` | `RawRelaySocket`/stream traits | ✓ WIRED | Gap plan 13 added the production bridge. |
| current open epoch | new operation | parent `Opened` | ✗ NOT WIRED | Event feed is non-replaying and no atomic epoch seed exists. |
| request drop | `CLOSE` | bounded `try_send` | ✗ PARTIAL | Saturation is ignored. |
| shutdown | lifecycle waits | atomic + `Notify` | ✗ PARTIAL | Permanent predicate exists, waiter registration is race-prone. |
| Cargo registry | demo | `[[bin]]`/main route | ✓ WIRED | All-target checks compile it. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| `Nip01Codec<ManagedSocket>` | frames/lifecycle/loss | WebSocket driver | Yes on first epoch | ✓ FLOWING |
| operation on open epoch | outgoing NIP-01 message | current epoch | No prior `Opened` replay | ✗ DISCONNECTED |
| dropped saturated REQ | `CLOSE`/failure | command queue | No guaranteed flow | ✗ DISCONNECTED |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Compiled targets | `cargo test --all-targets` | 55 tests pass; binary compiles | ✓ PASS |
| Rustdoc | `cargo test --doc` | 2 pass | ✓ PASS |
| Lints | `cargo clippy --all-targets -- -D warnings` | Pass | ✓ PASS |
| Formatting | `cargo fmt --all -- --check` | Wrapping diff in `src/main.rs` | ✗ FAIL |
| Concrete request | `managed_websocket_request_composes_end_to_end` in full suite | First-epoch path passes | ✓ PASS |
| Binary registration | `cargo run -- relay-websocket not-a-websocket-url` | Reaches demo | ✓ PASS |
| Already-open operation | test enumeration/code trace | No test; future non-replayed event required | ✗ FAIL |
| Saturated cancellation | test enumeration/code trace | No test; result discarded | ✗ FAIL |

### Probe Execution

No standalone probe scripts are declared or present. README ledger checks map to the Cargo/test commands run above.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| STRM-01 | 01-01, 12-14 | ✓ SATISFIED | Inert primitive/concrete construction actively tested. |
| STRM-02 | 01-01, 12-14 | ✓ SATISFIED | Poll/drop demand RAII actively tested. |
| STRM-03 | 01-01/02/03/09, 12-14 | ✗ BLOCKED | Saturated cancellation failure is erased. |
| STRM-04 | 01-02, 12-14 | ✓ SATISFIED | Slow/fast and lag behavior tested. |
| STRM-05 | 01-03, 12-14 | ✗ BLOCKED | Managed wait loops can lose shutdown/demand notification. |
| REL-01 | 01-04 through 14 | ✗ BLOCKED | Pruning/targets pass, but shared already-open composition is unusable. |
| REL-02 | 01-02/09, 12-14 | ✓ SATISFIED | Typed invalid capacity/config tests pass. |

All seven Phase 1 IDs are claimed by plans and mapped in `.planning/REQUIREMENTS.md`; none is orphaned.

### Test Quality Audit

| Area | Linked Req | Active | Disabled | Assertion | Verdict |
|---|---|---:|---:|---|---|
| operation | STRM-01/02 | 4 | 0 | Behavioral | PASS |
| bounded delivery | STRM-03/04, REL-02 | 10+ | 0 | Behavioral/value | PASS |
| generic shutdown | STRM-03/05 | 4 | 0 | Behavioral | INSUFFICIENT for managed Notify race |
| managed connection | STRM-03/05, REL-02 | 13 | 0 | Behavioral | Missing check-to-wait race coverage |
| protocol/composition | STRM-03, REL-01 | 6 | 0 | Behavioral/value | Missing already-open and saturated-cleanup coverage |

Disabled requirement tests: 0. Circular patterns: 0. Three critical behavioral edge paths remain uncovered.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `src/relay/protocol.rs` | 710 | ignored cleanup result | 🛑 Blocker | Cancellation saturation disappears. |
| `src/transport/connection.rs` | 787-963 | predicate check before waiter registration | 🛑 Blocker | Wakeups can be lost. |
| `src/relay/protocol.rs` | 592-672 | send waits on future non-replayed `Opened` | 🛑 Blocker | Shared operations can hang. |
| `src/main.rs` | 15 | rustfmt mismatch | ⚠ Warning | Quality gate fails. |

### Decision Coverage

`check.decision-coverage-verify` reports all 18 trackable context decisions honored. This non-blocking heuristic does not supersede runtime defects.

### Human Verification Required

N/A — infrastructure/foundation phase. Failures are programmatically determinable and need regression tests, not subjective UAT.

### Gaps Summary

Plans 13-14 closed the original structural gaps, but three goal-level defects remain: already-open shared operations can wait forever, concrete shutdown can lose notifications, and saturated REQ cleanup is silent. The formatting gate also fails. These are not deferred: Phase 2 depends on deterministic lifecycle behavior and Phase 3 depends on a usable operation surface.

---

_Verified: 2026-09-01T13:36:43Z_
_Verifier: the agent (gsd-verifier)_
