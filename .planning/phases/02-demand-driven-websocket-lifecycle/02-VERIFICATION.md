---
phase: 02-demand-driven-websocket-lifecycle
verified: 2026-09-03T16:30:00Z
status: gaps_found
score: 7/9 must-haves verified
behavior_unverified: 1
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 1/7
  gaps_closed:
    - "Session-local command queues and an active race test prevent stale commands reaching replacements."
    - "Premature WebSocket EOF is abnormal and advances passive backoff."
    - "Managed and relay tests are active under cfg(test)."
  gaps_remaining:
    - "Generic Shared does not own or construct the finite WebSocket session."
    - "Promised relay cleanup/saturation behavior and tests remain incomplete."
  regressions: []
gaps:
  - truth: "The exported managed path constructs generic Shared as owner of each cold finite WebSocket session."
    status: failed
    reason: "StreamShared's factory returns a permanently pending stream; DriverRunner separately creates and owns the real transport and command channel."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "StreamShared::new at 873-884 is hollow; actual session creation/disposal is at 1018-1036."
      - path: "src/streams/share.rs"
        issue: "Substantive primitive is not connected to the managed session resource."
    missing:
      - "Make Shared's cold factory own the transport, events, and session-local command endpoints, or formally revise the contract."
  - truth: "Every still-valid relay cleanup/saturation regression is active and cleanup remains operation-scoped."
    status: failed
    reason: "No saturation test exists; finite EOSE omits CLOSE, while failed drop cleanup invokes backend-wide shutdown."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "EOSE disarms CloseReqOnDrop at 604-611; cleanup failure shuts down the socket at 682-692."
    missing:
      - "Send CLOSE after finite request EOSE."
      - "Keep saturated cleanup operation-scoped and add EOSE/saturation regressions."
behavior_unverified_items:
  - truth: "All concurrent terminal, send, demand-drop, and shutdown schedules leave no old resource reachable by replacement."
    test: "Run a held-out schedule/property test permuting terminal, queued send, demand drop, shutdown, and renewed demand."
    expected: "Old commands resolve with old terminal outcomes and no old receiver/transport is reachable."
    why_human: "This plan truth is verification: backstop; one deterministic race test does not cover the stated concurrency space."
---

# Phase 2: Demand-Driven WebSocket Lifecycle Verification Report

**Phase Goal:** Consumers can use a shared finite Nostr WebSocket session whose physical lifetime follows operation demand predictably across idle, failure, operation-scoped reconstruction, and shutdown states.
**Verified:** 2026-09-03T16:30:00Z
**Status:** gaps_found
**Re-verification:** Yes — after gap-closure plans 02-06 and 02-07

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | CONN-01: validation, inert construction, first-demand open | ✓ VERIFIED | Public-path validation/first-demand test passes; invalid endpoint causes zero connector calls. |
| 2 | CONN-02: final demand starts configurable 60-second keep-alive | ✓ VERIFIED | Active paused-time default and zero-duration tests pass. |
| 3 | CONN-03: returning demand reuses the socket | ✓ VERIFIED | Active reuse test asserts one connector attempt. |
| 4 | CONN-04: retry is passive, bounded, cancellable, demand-scoped | ✓ VERIFIED | Active cooldown/drop/resubscription tests pass. |
| 5 | CONN-05: stale work cannot cross replacement | ✓ VERIFIED | Session-local queue is drained before replacement; active stale-command race passes. |
| 6 | CONN-06: status observation is passive | ✓ VERIFIED | Active tests observe state with zero connector calls. |
| 7 | CONN-07: control, close, abnormal EOF, shutdown | ✓ VERIFIED | Single adapter and managed EOF/control/timeout tests pass. |
| 8 | Plan 07 relay cleanup/saturation contract | ✗ FAILED | No saturation test; EOSE omits CLOSE; saturated cleanup globally shuts down. |
| 9 | Exhaustive concurrent ownership backstop | ⚠️ PRESENT_BEHAVIOR_UNVERIFIED | Deterministic race exists, but no held-out/property evidence. |

**Score:** 7/9 truths verified (1 present, behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/share.rs` | Managed finite-generation owner | ⚠️ HOLLOW | Strong isolated implementation/tests; managed instance wraps only `pending()`. |
| `src/transport/websocket.rs` | Sole bounded native adapter | ✓ VERIFIED | Control, terminal, validation, and close-timeout tests pass. |
| `src/transport/connection.rs` | Managed lifecycle | ⚠️ PARTIAL | Behaviors pass; Shared is not resource owner and `wait_open` has a state/sender snapshot warning. |
| `src/relay/protocol.rs` | Epoch-free boundary and regressions | ✗ PARTIAL | Active tests, but cleanup/saturation contract incomplete. |
| `src/demos/relay_websocket.rs` | Public composition | ✓ VERIFIED | Uses managed socket and explicit driver. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `connection.rs` | `share.rs` | `StreamShared::new` | ⚠️ HOLLOW | Constructor exists but factory never creates a session. |
| `connection.rs` | `websocket.rs` | cold config/native adapter | ✓ WIRED | Validation and native adaptation are centralized. |
| `ConnectionLease` | session queue | captured `SessionSender` | ✓ WIRED | Old sender retains typed terminal result. |
| `protocol.rs` | managed socket | epoch-free events/sends | ✓ WIRED | Structural test finds no public lifecycle IDs. |

### Data-Flow Trace (Level 4)

| Artifact | Value | Source | Real Data | Status |
|---|---|---|---|---|
| `ManagedSocket` | demand/frames/state | leases and connector | Yes | ✓ FLOWING |
| `NativeTransport` | frames/terminal outcomes | tungstenite | Yes | ✓ FLOWING |
| `StreamShared<(), ConnectionError>` | unit events | permanent pending factory | No | ⚠️ HOLLOW |
| relay cleanup | CLOSE/shutdown | drop or EOSE | Incorrect | ✗ PARTIAL |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Workspace | `cargo test --all-targets` | 79 passed, 0 failed/ignored | ✓ PASS |
| Docs | `cargo test --doc` | 2 passed | ✓ PASS |
| Format | `cargo fmt --all -- --check` | exit 0 | ✓ PASS |
| Lints | `cargo clippy --all-targets -- -D warnings` | exit 0 | ✓ PASS |
| Named lifecycle tests | `cargo test --lib -- --list` | all six relevant names enumerate | ✓ PASS |
| Relay cleanup/saturation | enumeration/source trace | no EOSE-close or saturation test | ✗ FAIL |

### Probe Execution

No Phase 02 probe is declared or present. SKIPPED.

### Requirements Coverage

| Requirement | Status | Evidence |
|---|---|---|
| CONN-01 | ✓ SATISFIED | Validation, inertness, first demand tested. |
| CONN-02 | ✓ SATISFIED | Keep-alive tests pass. |
| CONN-03 | ✓ SATISFIED | Reuse test passes. |
| CONN-04 | ✓ SATISFIED | Passive/cancellable backoff tests pass. |
| CONN-05 | ✓ SATISFIED | Session-local stale-command test passes. |
| CONN-06 | ✓ SATISFIED | Passive observation tests pass. |
| CONN-07 | ✓ SATISFIED | Native adapter behavior tests pass. |

All seven requirements appear in plan frontmatter; none is orphaned. REQUIREMENTS.md is administratively stale. Plan-specific architectural and cleanup truths still block completion.

### Test Quality Audit

| Test File | Linked Req | Active | Skipped | Circular | Assertion | Verdict |
|---|---|---:|---:|---|---|---|
| `src/streams/share.rs` | 02/03/05 | 8 | 0 | No | Behavioral | Strong in isolation only. |
| `src/transport/connection.rs` | 01-07 | 26 | 0 | No | Behavioral | Strong named-path coverage. |
| `src/transport/websocket.rs` | 01/07 | 5 | 0 | No | Behavioral | Strong. |
| `src/relay/protocol.rs` | 05 / Plan 07 | 5 | 0 | No | Behavioral | Insufficient cleanup/saturation coverage. |

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `connection.rs` | 873 | Hollow Shared factory | 🛑 Blocker | Planned ownership is nominal only. |
| `protocol.rs` | 604 | EOSE disarms cleanup | 🛑 Blocker | Remote REQ remains active. |
| `protocol.rs` | 682 | Saturation calls global shutdown | 🛑 Blocker | One operation can stop unrelated work. |
| `connection.rs` | 760 | `wait_open` state/sender race | ⚠️ Warning | Success can capture no sender. |

No debt markers, ignored tests, placeholders, or always-false core test gates were found.

### Decision Coverage

The advisory checker reports 24/24 CONTEXT decisions honored. Direct code tracing of the hollow ownership link remains authoritative.

### Human Verification Required

Not separately routed because `gaps_found` takes precedence. One backstop race truth remains in frontmatter. This library phase has no visual UAT.

### Deferred-Item Filter

Phase 3 owns full NIP-01 semantics, but Plan 02-07 explicitly claimed retained cleanup/saturation behavior. Generic Shared ownership is explicitly Phase 2. Neither blocker is deferred.

### Gaps Summary

The stale-command, abnormal-EOF, and disabled-suite gaps are closed, and all seven CONN requirements have active behavioral evidence. The phase remains blocked because generic Shared is wired only nominally and the plan-added relay cleanup/saturation contract is untested and observably incorrect. One concurrency backstop also remains unverified.

---

_Verified: 2026-09-03T16:30:00Z_
_Verifier: the agent (gsd-verifier)_
