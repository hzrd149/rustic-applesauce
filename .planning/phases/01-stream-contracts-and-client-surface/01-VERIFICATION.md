---
phase: 01-stream-contracts-and-client-surface
verified: 2026-09-01T15:25:19Z
status: gaps_found
score: 4/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 3/5
  gaps_closed:
    - "Multiplex now forwards relay_events_with_open_epoch and preserves the already-open epoch snapshot."
    - "REQ startup now admits sends against an expected epoch and reports only the acknowledged carrying epoch."
  gaps_remaining: []
  regressions:
    - "Publish startup remains epoch-agnostic and can report failure after sending on a replacement transport."
    - "REQ cleanup is armed before admission and can permanently stop the shared backend for an unsupported or failed request."
gaps:
  - truth: "A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes rather than panics or ambiguous stream termination."
    status: failed
    reason: "Publish admission is not bound to its sampled epoch, and pre-admission REQ cleanup can shut down the shared backend even though no REQ reached the relay."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "publish samples current_epoch but calls epoch-agnostic send_event; an old Disconnected event can terminate after the EVENT was sent on a replacement epoch."
      - path: "src/relay/protocol.rs"
        issue: "CloseReqOnDrop is installed before capability checks or successful admission and escalates any failed CLOSE into permanent socket shutdown."
    missing:
      - "Epoch-bound publish admission with sent-epoch tracking and a deterministic reconnect regression."
      - "An unarmed cleanup guard until successful REQ admission, plus tests that pre-admission exits neither CLOSE nor shut down the backend."
---

# Phase 1: Stream Contracts and Client Surface Verification Report

**Phase Goal:** Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Verified:** 2026-09-01T15:25:19Z
**Status:** gaps_found
**Re-verification:** Yes — after gap-closure plan 01-16

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Constructing and cloning operation values is inert; polling/dropping visibly acquires/releases demand. | ✓ VERIFIED | Active operation and managed-composition tests cover inert construction, first-poll activation, independent leases, exact release, and fusion. |
| 2 | Lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes are typed and unambiguous. | ✗ FAILED | Publish can emit connection loss after its EVENT crossed to a replacement epoch; an unadmitted invalid/failed REQ can shut down unrelated users. |
| 3 | Slow consumers cannot indefinitely block shared work and bounded loss is explicit. | ✓ VERIFIED | Independent bounded receiver, missed-count, recovery, strict-fusion, saturation, and managed-lag tests pass. |
| 4 | A consumer can stop a driver deterministically from every lifecycle state. | ✓ VERIFIED | Out-of-band shutdown and register-before-recheck waits are exercised across lifecycle waits. |
| 5 | The compiled public crate is client-only and excludes deferred experiments. | ✓ VERIFIED | Facade and Cargo inspection show retained client stream/event/WebSocket/NIP-01 modules only; deferred store/model/server/Unix/JSONL/NAK registries are absent. Plan 16's Multiplex tests pass. |

**Score:** 4/5 truths verified (0 behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/operation.rs` | Lazy operation contract | ✓ VERIFIED | Substantive, exported, behaviorally tested. |
| `src/streams/read.rs`, `src/streams/multicast.rs` | Bounded typed delivery | ✓ VERIFIED | Substantive, wired, behaviorally tested. |
| `src/streams/driver.rs` | Permanent deterministic shutdown | ✓ VERIFIED | Substantive and tested across wait categories. |
| `src/transport/connection.rs` | Managed lifecycle and epoch-checked admission | ✓ VERIFIED | `send_at_epoch` reaches `ConnectionLease::send`, preserving typed stale rejection. |
| `src/relay/protocol.rs` | Typed operations and retained wrappers | ✗ PARTIAL | Plan 16's REQ/Multiplex fixes are substantive; publish remains epoch-agnostic and REQ cleanup is armed too early. |
| Cargo registries and facade | Client-only compiled surface | ✓ VERIFIED | One library and one retained WebSocket client binary; deferred registries are absent. |
| `README.md` | Public lifecycle contracts | ⚠ PARTIAL | Compiles, but cannot establish correctness of the uncovered lifecycle paths. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| operation poll/drop | demand lease | activation and RAII | ✓ WIRED | Exact release and fusion tested. |
| bounded source | independent consumers | `StreamError::Lagged` | ✓ WIRED | Loss and recovery tested. |
| `Multiplex::relay_events_with_open_epoch` | inner typed socket | atomic forwarding | ✓ WIRED | Inner epoch is returned unchanged; only parent events are wrapped. |
| REQ sampled epoch | managed send | `send_req_at_epoch` → `send_at_epoch` | ✓ WIRED | Stale admission is typed and replacement epoch deduplicated. |
| publish sampled epoch | managed send | `send_event` | ✗ NOT WIRED | The sample is discarded and send waits for whichever epoch opens. |
| REQ admission | cleanup guard | `CloseReqOnDrop` | ✗ NOT WIRED | Guard is active before capability validation or successful admission. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| `Multiplex<Nip01Codec<ManagedSocket>>` | current epoch | managed state snapshot | Yes | ✓ FLOWING |
| REQ startup | `ReqEvent::Opened.epoch` | acknowledged epoch-bound send | Yes | ✓ FLOWING |
| publish startup | send/disconnect correlation | pre-send sample plus epoch-agnostic send | No reliable correlation | ✗ DISCONNECTED |
| REQ cleanup | whether REQ was admitted | no armed state | No | ✗ DISCONNECTED |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Complete targets | `cargo test --all-targets` | 59 passed, 0 failed, 0 ignored | ✓ PASS |
| Rustdoc | `cargo test --doc` | 2 passed | ✓ PASS |
| Format/lint | `cargo fmt --all -- --check`; `cargo clippy --all-targets -- -D warnings` | Pass | ✓ PASS |
| Multiplex already-open request/publish | Plan 16 named tests | Both pass | ✓ PASS |
| REQ reconnect admission | named Plan 16 reconnect test | Pass | ✓ PASS |
| Publish reconnect admission | test inventory/code trace | No regression; epoch-agnostic path remains | ✗ FAIL |
| Unadmitted REQ cleanup | test inventory/code trace | No regression; unconditional guard remains | ✗ FAIL |

### Probe Execution

No standalone probe scripts are declared or present.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| STRM-01 | 01-01, 12-15 | ✓ SATISFIED | Inert specifications and concrete first-poll behavior tested. |
| STRM-02 | 01-01, 12-15 | ✓ SATISFIED | Poll/drop demand acquisition and exact release tested. |
| STRM-03 | 01-01/02/03/09, 12-16 | ✗ BLOCKED | Publish epoch attribution is ambiguous and an unadmitted REQ can cancel the shared backend. |
| STRM-04 | 01-02, 12-14 | ✓ SATISFIED | Bounded fan-out, explicit missed counts, recovery tested. |
| STRM-05 | 01-03, 12-15 | ✓ SATISFIED | Synchronous shutdown and lifecycle wakeups tested. |
| REL-01 | 01-04 through 16 | ✓ SATISFIED | Compiled registry is client-only and Plan 16 repairs retained Multiplex composition. |
| REL-02 | 01-02/09, 12-14 | ✓ SATISFIED | Public invalid configuration/setup returns typed errors and is tested. |

All seven Phase 1 IDs are claimed by PLAN frontmatter and mapped to Phase 1 in `.planning/REQUIREMENTS.md`; none is orphaned.

### Test Quality Audit

| Test Area | Linked Req | Active | Skipped | Assertion | Verdict |
|---|---|---:|---:|---|---|
| operation contracts | STRM-01/02 | 4 | 0 | Behavioral | PASS |
| bounded delivery | STRM-03/04, REL-02 | 10+ | 0 | Behavioral/value | PASS |
| managed lifecycle | STRM-03/05 | 14+ | 0 | Behavioral | PASS for covered paths |
| Multiplex and epoch-bound REQ | STRM-03, REL-01 | 3 | 0 | Behavioral/value | PASS |
| publish reconnect boundary | STRM-03 | 0 | 0 | None | BLOCKER |
| pre-admission cleanup | STRM-03 | 0 | 0 | None | BLOCKER |

Disabled requirement tests: 0. Circular patterns: 0. The suite does not exercise the two current review findings.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `src/relay/protocol.rs` | 765-787 | sampled epoch discarded before epoch-agnostic publish send | 🛑 Blocker | False failure after possible successful publication; retry can duplicate. |
| `src/relay/protocol.rs` | 669-674, 818-825 | cleanup guard armed before admission | 🛑 Blocker | Invalid/failed operation can permanently stop unrelated shared users. |

No disabled tests or unreferenced `TBD`, `FIXME`, or `XXX` markers were found in phase production files.

### Decision Coverage

All 18 trackable CONTEXT.md decisions are honored by shipped artifacts. This warning-only heuristic does not supersede runtime defects.

### Human Verification Required

N/A — foundation phase. Both failures are programmatically traceable and need deterministic regressions, not subjective UAT.

### Deferred Items

None. Later phases build on truthful epoch/lifecycle outcomes; the roadmap does not explicitly defer either defect.

### Gaps Summary

Plan 16 closes both previously structured gaps: Multiplex preserves the current epoch, and REQ admission/reporting is epoch-bound. The current review identifies two newly confirmed blockers in adjacent operation paths. Publish still crosses observation-to-admission without epoch binding, and the REQ cleanup guard can shut down the shared backend before any REQ was admitted. Phase 1 remains `gaps_found` with one failed roadmap truth and STRM-03 blocked.

---

_Verified: 2026-09-01T15:25:19Z_
_Verifier: the agent (gsd-verifier)_
