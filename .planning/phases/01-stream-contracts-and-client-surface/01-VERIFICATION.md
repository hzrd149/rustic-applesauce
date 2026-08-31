---
phase: 01-stream-contracts-and-client-surface
verified: 2026-08-31T18:05:00Z
status: gaps_found
score: 3/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
gaps:
  - truth: "A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes rather than panics or ambiguous stream termination."
    status: failed
    reason: "The generic and transport outcome types exist, but the retained WebSocket transport cannot be composed with Nip01Codec because ManagedSocket implements neither RawRelaySocket nor the required Source/Sender/Duplex traits. The only protocol tests are disabled, so consumers cannot receive the promised typed protocol outcomes from the advertised concrete client stack."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "Nip01Codec<S> requires S: RawRelaySocket, but there is no production RawRelaySocket implementation; the protocol test module is permanently disabled with cfg(all(test, any()))."
      - path: "src/transport/connection.rs"
        issue: "ManagedSocket exposes bespoke subscribe/try_send/shutdown methods but is not wired into the generic stream/relay contracts."
    missing:
      - "A retained public adapter or direct trait implementations connecting ManagedSocket to RawRelaySocket/Nip01Codec while preserving lifecycle parent events."
      - "Enabled behavioral tests for retained protocol decoding, routing, cancellation, and concrete WebSocket-to-NIP-01 composition."
  - truth: "The compiled public crate exposes a usable client stream, WebSocket, and NIP-01 relay surface, with deferred experimental surfaces absent."
    status: failed
    reason: "The negative surface pruning succeeded, but the positive client surface is disconnected and the advertised relay-websocket executable is not a Cargo target. `cargo run -- relay-websocket` fails before compilation with 'a bin target must be available'; the dormant demo also imports removed public symbols and a nonexistent websocket_socket constructor."
    artifacts:
      - path: "Cargo.toml"
        issue: "autobins = false and no [[bin]] target means src/main.rs and the retained demo are excluded from all-target checks."
      - path: "src/demos/relay_websocket.rs"
        issue: "Imports removed root exports and nonexistent websocket_socket, so the advertised construction path is stale and unbuildable."
      - path: "src/lib.rs"
        issue: "Exports transport and relay modules, but no usable concrete bridge joins them."
    missing:
      - "A compiled public construction path from managed WebSocket transport through Nip01Codec to Relay."
      - "Either a registered, compiling relay-websocket binary or removal of the executable claims and dormant source from the Phase 1 contract."
---

# Phase 1: Stream Contracts and Client Surface Verification Report

**Phase Goal:** Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Verified:** 2026-08-31T18:05:00Z
**Status:** gaps_found
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | A consumer can construct and clone inert operation specifications; first poll acquires demand and completion/drop releases it. | ✓ VERIFIED | `OperationSpec` is cloneable while `Operation` is not; activation occurs inside `Operation::poll_next`. Active tests cover inert construction/unpolled drop, independent cloned activations, activation failure, completion, exact release, and fused termination. |
| 2 | A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes. | ✗ FAILED | Generic and transport types/tests exist, but no production `RawRelaySocket` implementation connects `ManagedSocket` to `Nip01Codec`; the retained protocol test module is disabled. Typed protocol outcomes are therefore not executable through the concrete client stack. |
| 3 | Slow consumers cannot indefinitely block shared work; bounded fan-out loss is surfaced explicitly. | ✓ VERIFIED | Active tests `slow_view_lags_without_stalling_fast_view`, `multicast_reports_the_values_a_slow_view_missed`, `strict_view_fuses_while_default_view_recovers`, and `reports_lag_only_to_the_slow_subscriber` pass. |
| 4 | A consumer can stop a driver deterministically from any lifecycle state. | ✓ VERIFIED | Active tests cover synchronous/idempotent/permanent shutdown, full-queue bypass, four wait categories, observable cancellation/release-before-resolution, and managed-connection shutdown. |
| 5 | The compiled public crate exposes a usable v0.1 client stream/WebSocket/NIP-01 surface and excludes deferred experiments. | ✗ FAILED | Deferred modules are absent, but the positive stack is not composable. Cargo metadata reports only a library target; `cargo run -- relay-websocket` fails because no binary target exists, and the dormant demo references removed/nonexistent APIs. |

**Score:** 3/5 truths verified (0 present but behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/operation.rs` | Lazy, single-use operation contract | ✓ VERIFIED | Substantive, public through `streams`, and covered by active behavioral tests. |
| `src/streams/read.rs`, `src/streams/multicast.rs` | Bounded delivery, lag, strict termination, typed capacity/admission | ✓ VERIFIED | Substantive and actively tested; public contracts are wired through `src/streams/mod.rs`. |
| `src/streams/driver.rs` | Out-of-band shutdown and awaited cleanup contract | ✓ VERIFIED | Substantive, exported, documented, and covered by state/queue/cleanup tests. |
| `src/transport/connection.rs` | Managed WebSocket client transport | ⚠️ ORPHANED FROM RELAY | Substantive and well-tested in isolation, but does not implement the stream/relay adapter traits needed by `Nip01Codec`. |
| `src/relay/protocol.rs` | Typed NIP-01 codec and relay operations | ⚠️ ORPHANED FROM TRANSPORT | Substantive generic code, but no production `RawRelaySocket` implementation and all protocol tests are compiled out. |
| `Cargo.toml`, `src/main.rs`, `src/demos/relay_websocket.rs` | Retained executable/public construction path | ✗ FAILED | `autobins = false` with no `[[bin]]`; dormant demo uses removed/nonexistent API. |
| `src/lib.rs`, `src/relay/mod.rs`, `src/transport/mod.rs` | Narrow client-only facade | ✓ VERIFIED | Deferred store/model/server/Unix/JSONL/NAK modules are not registered or present. |
| `README.md` | Documentation matching executable public contracts | ✗ FAILED | Stream snippets largely match current APIs, but the claimed concrete client layers are not composable; its plain fenced `OperationSpec` example also does not satisfy the constructor's boxed `Result` stream signature and is not doctested. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `Operation::poll_next` | lease lifecycle | activation and RAII drop | ✓ WIRED | State machine retains the lease only in `Active` and drops it on terminal transition/drop. |
| bounded broadcast | `Source::events` / stream items | `StreamError::Lagged` | ✓ WIRED | Active tests prove independent consumers, explicit loss, resume, and strict fusion. |
| shutdown handle | driver cleanup | atomic state + `Notify` | ✓ WIRED | Shutdown bypasses bounded command queues and driver tests prove release before resolution. |
| `ManagedSocket` | `Nip01Codec` | `RawRelaySocket` / `Duplex` adapter | ✗ NOT WIRED | Repository-wide implementation scan finds no production `RawRelaySocket` implementation and no `ManagedSocket` implementation of the required generic traits. |
| Cargo target registry | retained WebSocket demo | binary target | ✗ NOT WIRED | Cargo metadata contains only the library target. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| `ManagedSocket` | `ConnectionEvent` | Tokio WebSocket connector/driver | Yes, in transport-only tests | ✓ FLOWING (transport scope) |
| `Nip01Codec<ManagedSocket>` | decoded `RelayMessage` and parent lifecycle | managed WebSocket frames | No construction path exists | ✗ DISCONNECTED |
| `Relay<Nip01Codec<...>>` | request/publish operation items | typed WebSocket codec | No concrete retained socket satisfies bounds | ✗ DISCONNECTED |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Full retained quality suite | `cargo fmt --all -- --check && cargo test --all-targets && cargo test --doc && cargo clippy --all-targets -- -D warnings` | 49 unit tests and 2 doctests pass; formatting and Clippy pass | ✓ PASS |
| Advertised WebSocket executable | `cargo run -- relay-websocket` | `error: a bin target must be available for cargo run` | ✗ FAIL |
| Cargo target inventory | `cargo metadata --no-deps --format-version 1` | Only `rustic_applesauce` library target is registered | ✗ FAIL |
| Protocol test availability | `cargo test -- --list` | No `relay::protocol` tests listed | ✗ FAIL |

### Probe Execution

No standalone probe scripts are declared or present. The README's nine-row “probe ledger” points to unit tests; the verifier ran the full suite once and separately enumerated enabled tests. The enumeration confirms that all protocol tests behind `#[cfg(all(test, any()))]` are absent.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| STRM-01 | 01-01, 01-12 | ✓ SATISFIED | Inert construction/cloning and independent activation are actively tested. |
| STRM-02 | 01-01, 01-12 | ✓ SATISFIED | First-poll activation and exact release on completion/drop are actively tested at the stream primitive boundary. |
| STRM-03 | 01-01, 01-02, 01-03, 01-09, 01-12 | ✗ BLOCKED | A discriminant/equality test proves type distinction only in isolation; no concrete typed WebSocket relay stack exists, and protocol behavioral tests are disabled. |
| STRM-04 | 01-02, 01-12 | ✓ SATISFIED | Active slow/fast and lag tests prove bounded nonblocking fan-out. |
| STRM-05 | 01-03, 01-12 | ✓ SATISFIED | Active generic and managed-connection tests cover shutdown across wait states and cleanup. |
| REL-01 | 01-04 through 01-12 | ✓ SATISFIED (negative scope) | Deferred store/model/server/Unix/JSONL/NAK source and facade registrations are absent. This does not cure the disconnected positive client surface. |
| REL-02 | 01-02, 01-09, 01-12 | ✓ SATISFIED | Capacity and connection configuration boundaries return typed errors; active tests cover each invalid field and zero capacity without unwinding. |

No orphaned Phase 1 requirement IDs were found: all seven roadmap IDs appear in plan frontmatter.

### Test Quality Audit

| Test Area | Linked Req | Active | Skipped/Disabled | Assertion Level | Verdict |
|---|---|---:|---:|---|---|
| operation lifecycle | STRM-01, STRM-02 | 4 | 0 | Behavioral | PASS |
| bounded delivery | STRM-03, STRM-04, REL-02 | 10+ | 0 | Behavioral/value | PASS |
| driver shutdown | STRM-03, STRM-05 | 4 | 0 | Behavioral | PASS |
| managed connection | STRM-03, STRM-05, REL-02 | 12 | 0 | Behavioral | PASS in transport scope |
| NIP-01 protocol/composition | STRM-03 | 0 | entire module (~380 lines) | None enabled | BLOCKER |

The disabled protocol suite is the only intended coverage for several protocol and concrete-stack behaviors. Its `#[cfg(all(test, any()))]` guard prevents even type-checking, allowing stale imports and removed constructors to survive while the reported suite remains green.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `src/relay/protocol.rs` | 676 | Permanently false test cfg | 🛑 Blocker | Retained codec/operation tests neither compile nor run. |
| `Cargo.toml` | 5 | `autobins = false` without `[[bin]]` | 🛑 Blocker | “all targets” excludes the advertised executable, masking stale code. |
| `src/demos/relay_websocket.rs` | 2-14 | Stale/deleted public API imports | 🛑 Blocker | No compiling advertised end-to-end client construction path. |
| `src/relay/protocol.rs` | 245-269 | Fixed-shape relay messages accept trailing fields | ⚠️ Warning | Malformed terminal messages may be accepted as valid; disabled tests provide no guard. |
| `README.md` | 22-39 | Non-doctested example mismatches `OperationSpec::new` signature | ⚠️ Warning | “Compiling examples” claim is broader than the two actual rustdoc tests. |

### Decision Coverage

All 18 trackable `01-CONTEXT.md` decisions are reported honored by `check.decision-coverage-verify`. This heuristic is non-blocking and does not override the concrete wiring failures above.

### Human Verification Required

N/A — infrastructure/foundation phase with no user-facing elements. The blocking failures are reproducible programmatically.

### Gaps Summary

Phase 1 successfully establishes the isolated lazy-operation, bounded-delivery, typed-configuration, and deterministic-shutdown primitives, and it removes the deferred experimental modules. It does not establish the promised usable client-only stack: the WebSocket transport and typed NIP-01 layer have no retained adapter between them, the protocol tests are disabled wholesale, and Cargo does not compile or expose the retained executable path. These are goal-level blockers, not deferred Phase 2 lifecycle enhancements; Phase 2 needs a compilable client stack to build upon.

---

_Verified: 2026-08-31T18:05:00Z_
_Verifier: the agent (gsd-verifier)_
