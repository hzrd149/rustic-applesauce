---
phase: 02-demand-driven-websocket-lifecycle
verified: 2026-09-02T21:07:52Z
status: gaps_found
score: 1/7 must-haves verified
behavior_unverified: 4
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 2/7
  gaps_closed:
    - "Managed setup now rejects non-ws/wss endpoints and forwards bounded WebSocket configuration."
    - "Managed keep-alive now defaults to 60 seconds and terminal reconstruction requires renewed demand."
    - "ConstructionBackoff is invoked by production connection construction."
    - "Production transport and relay APIs no longer expose lifecycle identifiers."
  gaps_remaining:
    - "The driver-lifetime outbound queue can carry a command across a failed session boundary."
    - "Premature WebSocket EOF is classified as clean completion on the managed path."
    - "The managed path does not compose the planned generic Shared primitive."
    - "Most managed and relay tests, including three gap-plan acceptance tests, are compiled out."
  regressions: []
gaps:
  - truth: "A terminal session atomically disposes its complete operation tree before replacement, so stale commands cannot cross the boundary."
    status: failed
    reason: "The outbound mpsc queue belongs to the whole SocketDriver. A command admitted while Open can remain queued when run_open selects a disconnect, then be consumed by a replacement transport."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "Shared.commands and DriverRunner.commands span every physical session; terminal paths neither close nor drain a session-local queue."
    missing:
      - "Bind command admission/receiving to one finite session and reject its queued commands before reconstruction."
      - "Add an active race test proving a dying session's queued command cannot reach its replacement."
  - truth: "Ping, pong, clean close, abnormal close, and bounded shutdown behave correctly on the actual managed path."
    status: failed
    reason: "TokioTransport returns None when the WebSocket ends without a close frame, and DriverRunner treats every None as Completed, bypassing abnormal-close reporting and backoff."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "Poll::Ready(None) is normal completion without proof that code 1000 was observed."
      - path: "src/transport/websocket.rs"
        issue: "Its separate classifier treats missing close data as abnormal, exposing contradictory adapter semantics."
    missing:
      - "Classify EOF without an observed normal close as a typed abnormal error."
      - "Add an active managed-path peer-drop test."
  - truth: "The exported managed connection is composed from the planned generic Shared finite-session primitive."
    status: failed
    reason: "The manager defines an unrelated private struct named Shared and never imports or constructs crate::streams::share::Shared."
    artifacts:
      - path: "src/streams/share.rs"
        issue: "Substantive and tested but not wired into the managed path."
      - path: "src/transport/connection.rs"
        issue: "No generic Shared import or Shared::new call exists."
    missing:
      - "Wire generic Shared into the managed path, or formally revise the contract and prove equivalent finite-tree ownership."
  - truth: "Phase requirements are protected by active managed-path and relay regression tests."
    status: failed
    reason: "Large suites are behind #[cfg(any())]. Three 02-04 acceptance tests exist in source but are absent from cargo test --lib -- --list."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "The tests module at line 1152 is always disabled."
      - path: "src/relay/protocol.rs"
        issue: "Most historical protocol regression coverage is always disabled."
    missing:
      - "Port valid tests to the epoch-free API under #[cfg(test)] and delete obsolete tests."
behavior_unverified_items:
  - truth: "CONN-01: managed ws/wss validation and first-demand bounded construction."
    test: "Activate public_managed_path_uses_validated_bounded_cold_share."
    expected: "No allocation before demand; first demand creates one bounded transport."
    why_human: "Production wiring is present, but the planned managed-path test is compiled out."
  - truth: "CONN-02: final demand starts the managed 60-second keep-alive."
    test: "Exercise final release against ManagedSocket with paused time."
    expected: "The socket remains open until 60 seconds and then closes."
    why_human: "The active 60-second test covers generic Shared only."
  - truth: "CONN-03: managed demand returning during keep-alive reuses the physical socket."
    test: "Activate last_demand_starts_keepalive_and_new_demand_cancels_it."
    expected: "Renewed demand cancels idle closure and connector count stays one."
    why_human: "The managed test is in the disabled suite."
  - truth: "CONN-04: retry waits through passive cancellable backoff only while renewed demand exists."
    test: "Activate terminal_session_requires_retry_resubscription and cancelled_cooldown_never_constructs."
    expected: "No work occurs until newer demand; dropping it prevents construction."
    why_human: "Both plan acceptance tests are compiled out."
---

# Phase 2: Demand-Driven WebSocket Lifecycle Verification Report

**Phase Goal:** Consumers can use a shared finite Nostr WebSocket session whose physical lifetime follows operation demand predictably across idle, failure, operation-scoped reconstruction, and shutdown states.
**Verified:** 2026-09-02T21:07:52Z
**Status:** gaps_found
**Re-verification:** Yes — after gap closure plans 02-04 and 02-05

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | CONN-01: public managed ws/wss validation, bounded configuration, lazy construction | ⚠️ PRESENT_BEHAVIOR_UNVERIFIED | Setup validates config and `ColdWebSocket` before channel allocation (`connection.rs:860-872`); native connector forwards bounds (`connection.rs:470-489`). Its planned public-path test is disabled. |
| 2 | CONN-02: first demand opens and final demand starts the 60-second idle policy | ⚠️ PRESENT_BEHAVIOR_UNVERIFIED | Default is 60 seconds (`connection.rs:378-388`) and construction/idle are demand-gated (`connection.rs:928-966`, `1069-1132`), but managed tests are disabled. |
| 3 | CONN-03: returning demand during keep-alive reuses the socket | ⚠️ PRESENT_BEHAVIOR_UNVERIFIED | `run_open` clears `idle_until` without reconstructing (`connection.rs:1081-1095`); the managed test is disabled. |
| 4 | CONN-04: operation retry uses passive cancellable bounded backoff with no idle construction | ⚠️ PRESENT_BEHAVIOR_UNVERIFIED | Production creates/waits on `ConstructionBackoff` only after newer demand (`connection.rs:893-1029`); cancellation/resubscription tests are disabled. |
| 5 | CONN-05: terminal tree is atomic and stale work cannot cross | ✗ FAILED | Lifecycle IDs are gone, but the driver-lifetime queue (`connection.rs:580-582`, `872-900`) survives terminal exits and can be consumed after reconstruction (`connection.rs:1019-1047`, `1069-1132`). |
| 6 | CONN-06: status is passively observable | ✓ VERIFIED | State methods subscribe only to `Latest` (`connection.rs:668-677`); active passive-observation test passes. |
| 7 | CONN-07: control, close, and bounded shutdown behavior is correct | ✗ FAILED | Ping/Pong, close frames, and close timeout exist, but raw EOF returns `None` (`connection.rs:508-535`) and becomes clean completion (`connection.rs:1097-1106`). |

**Score:** 1/7 truths verified (4 present, behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/share.rs` | Generic share/reset ownership | ⚠️ ORPHANED | Substantive with eight active tests; exported manager does not construct it. |
| `src/streams/operators.rs` | Tap/retry composition | ✓ VERIFIED | Substantive; active operator tests pass. |
| `src/transport/websocket.rs` | Bounded finite WebSocket/close helpers | ✓ VERIFIED | Bounds and timeout are wired; duplicate adapter semantics still diverge. |
| `src/transport/connection.rs` | Public finite managed lifecycle | ✗ PARTIAL | Most wiring exists, but command ownership crosses sessions and core tests are disabled. |
| `src/transport/mod.rs` | Curated epoch-free exports | ✓ VERIFIED | Explicit exports contain no lifecycle identifiers. |
| `src/relay/protocol.rs` | Epoch-free relay boundary | ⚠️ PARTIAL | Production is identifier-free; most regression tests are disabled. |
| `src/demos/relay_websocket.rs` | Retained consumer composition | ✓ VERIFIED | Builds managed socket/driver and composes codec, multiplex, and Relay. |
| `COVERAGE.md` | Coverage rationale | ✓ VERIFIED | Exists and is substantive. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `connection.rs` | `websocket.rs` | validation, bounded configuration, close timeout | ✓ WIRED | Imports/uses `ColdWebSocket`, `WebSocketConfig`, and `bounded_close`. |
| `connection.rs` | generic `streams::Shared` | demand-owned public session | ✗ NOT_WIRED | No generic Shared import or constructor; the private manager struct is unrelated. |
| `connection.rs` | `ConstructionBackoff` | retry construction gate | ✓ WIRED | Created at setup; wait/record/refresh are used by the runner. |
| `relay/protocol.rs` | `ManagedSocket` | unqualified events/sends | ✓ WIRED | `RawRelaySocket` maps frame events and uses identifier-free sends. |
| `relay_websocket.rs` | `Relay` | managed composition | ✓ WIRED | Demo composes the public managed stack and drives its driver. |

### Data-Flow Trace (Level 4)

| Artifact | Runtime value | Source | Produces real behavior | Status |
|---|---|---|---|---|
| `ManagedSocket` | demand/outbound frames | Relay operation or lease | Yes | ⚠️ FLOWING, but queue ownership crosses session boundary |
| `TokioWebSocketConnector` | bounded frames | `connect_async_with_config` | Yes | ✓ FLOWING |
| connection/backoff state | passive latest state | Driver transitions | Yes | ✓ FLOWING |
| generic `streams::Shared` | reset-controlled source values | cold factory | Isolated only | ✗ DISCONNECTED from manager |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Workspace tests | `cargo test --all-targets` | 54 passed, 0 failed | ✓ PASS, disabled modules excluded |
| Documentation tests | `cargo test --doc` | 2 passed | ✓ PASS |
| Formatting | `cargo fmt --all -- --check` | exit 0 | ✓ PASS |
| Warnings | `cargo clippy --all-targets -- -D warnings` | exit 0 | ✓ PASS |
| Managed tracer enumerates | planned exact test lookup | absent | ✗ FAIL |
| Retry/cancellation tests enumerate | two planned exact test lookups | both absent | ✗ FAIL |

### Probe Execution

No Phase 02 probe is declared or present. Step 7c: SKIPPED.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| CONN-01 | 01, 03, 04 | ? NEEDS BEHAVIORAL EVIDENCE | Wiring present; public-path test disabled. |
| CONN-02 | 01, 02, 04 | ? NEEDS BEHAVIORAL EVIDENCE | State machine present; managed tests disabled. |
| CONN-03 | 01, 02 | ? NEEDS BEHAVIORAL EVIDENCE | Code present; active test covers only generic Share. |
| CONN-04 | 02, 03, 04, 05 | ? NEEDS BEHAVIORAL EVIDENCE | Gate wired; cancellation/retry tests disabled. |
| CONN-05 | 01, 02, 03, 05 | ✗ BLOCKED | Driver-global command queue can cross sessions. |
| CONN-06 | 02, 03 | ✓ SATISFIED | Active passive-observation test passes. |
| CONN-07 | 03, 04 | ✗ BLOCKED | Unframed EOF silently completes. |

All seven Phase 02 requirements appear in PLAN frontmatter; none is orphaned. REQUIREMENTS.md still marks CONN-03 and CONN-06 pending; CONN-06 now has direct active evidence.

### Test Quality Audit

| Test File | Linked Req | Active | Disabled | Assertion Level | Verdict |
|---|---|---:|---:|---|---|
| `src/streams/share.rs` | 02/03/05 | 8 | 0 | Behavioral | Strong in isolation; not managed wiring. |
| `src/transport/connection.rs` | 01-07 | 2 | large module | Passive observation only | 🛑 BLOCKER: gap-plan acceptance tests excluded. |
| `src/transport/websocket.rs` | 01/07 | 5 | 0 | Value + behavioral helper | No managed premature-EOF coverage. |
| `src/relay/protocol.rs` | 05 | 2 | large module | Behavioral + source assertion | ⚠️ Most request/publish coverage excluded. |

No disabled test is reported by the harness because `#[cfg(any())]` removes both modules before test discovery. No circular expected-value generation was found.

### Prohibition Verification

- No public lifecycle identifiers: verified by active production-region enforcement.
- Passive observation creates no demand: verified by an active managed test.
- No autonomous reconnect: source requires a newer demand sequence, but behavioral enforcement is disabled.
- No stale tree work: violated by driver-global command ownership.
- Control frames stay internal and buffers are bounded: verified; premature EOF remains incorrect.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `connection.rs` | 580-582 | Driver-lifetime command queue | 🛑 Blocker | Stale command can execute on replacement. |
| `connection.rs` | 531-535 | Premature EOF is normal completion | 🛑 Blocker | Abnormal loss evades error/backoff. |
| `connection.rs` | 1152 | `#[cfg(any())]` disables requirement tests | 🛑 Blocker | Acceptance commands cannot run. |
| `protocol.rs` | 696 | `#[cfg(any())]` disables broad relay tests | ⚠️ Warning | Migration regression coverage is lost. |
| `connection.rs` | 431-434 | WebSocket validation errors map to `ZeroEventCapacity` | ⚠️ Warning | Typed diagnostics misidentify invalid bounds/timeouts. |
| connection/websocket adapters | — | Duplicate native terminal adaptation | ⚠️ Warning | EOF semantics already diverged. |

No `TBD`, `FIXME`, `XXX`, ignored tests, or placeholders were found in phase-owned production source.

### Decision Coverage

The advisory text heuristic reports 24/24 CONTEXT decisions honored. Code-level stale-command and generic-Shared discrepancies remain authoritative.

### Human Verification Required

Not separately requested because `gaps_found` takes precedence. Four behavior-unverified invariants remain in frontmatter. This foundation phase has no visual/user-facing flow.

### Deferred-Item Filter

Phase 3 owns typed operation semantics, but Phase 2 explicitly owns finite-tree disposal and WebSocket close behavior. No blocker is explicitly deferred by a later phase.

### Gaps Summary

Gap plans repaired most original wiring: public bounds, 60-second keep-alive, renewed-demand backoff, timed close, and identifier removal. The phase goal remains blocked because command ownership is not finite-session scoped, premature EOF is misclassified, the promised generic sharing link is absent, and managed acceptance coverage is compiled out.

---

_Verified: 2026-09-02T21:07:52Z_
_Verifier: the agent (gsd-verifier)_
