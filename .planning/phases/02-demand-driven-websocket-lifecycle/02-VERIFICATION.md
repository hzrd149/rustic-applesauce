---
phase: 02-demand-driven-websocket-lifecycle
verified: 2026-09-02T20:00:00Z
status: gaps_found
score: 2/7 must-haves verified
behavior_unverified: 0
overrides_applied: 0
gaps:
  - truth: "A consumer connects through one validated, bounded ws/wss managed WebSocket path."
    status: failed
    reason: "ColdWebSocket validates schemes and configures tungstenite bounds, but the exported ManagedSocket path does not use ColdWebSocket and calls connect_async directly."
    artifacts:
      - path: "src/transport/websocket.rs"
        issue: "Substantive but orphaned from ManagedSocket and the retained relay stack."
      - path: "src/transport/connection.rs"
        issue: "managed_socket_with_connector checks request syntax but not ws/wss scheme; TokioWebSocketConnector bypasses WebSocketConfig bounds."
    missing:
      - "Wire the validated ColdWebSocket/configured tungstenite adapter into the public managed connection path."
      - "Reject every non-ws/wss endpoint before connector allocation on the actual public path."
  - truth: "The shared public session uses the locked 60-second default keep-alive and reconstructs only through operation demand."
    status: failed
    reason: "The reusable Shared primitive has the planned policy, but ManagedSocket is a separate implementation with a 30-second default and a persistent driver-owned reconnect loop."
    artifacts:
      - path: "src/streams/share.rs"
        issue: "Substantive and tested, but not consumed by ManagedSocket, Nip01Codec, Relay, or the demo."
      - path: "src/transport/connection.rs"
        issue: "ConnectionConfig defaults idle_timeout to 30 seconds; DriverRunner autonomously reconnects while demand remains."
    missing:
      - "Compose the public managed session from Shared with the locked 60-second transport default."
      - "Remove driver-owned retry/reconnect and make reconstruction occur only when a retrying operation resubscribes."
  - truth: "Retrying operation demand reconstructs failed finite sessions through the passive cancellable bounded ConstructionBackoff gate."
    status: failed
    reason: "ConstructionBackoff is only exercised directly by its unit tests. Production DriverRunner never constructs or calls it and instead implements its own back_off loop."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "ConstructionBackoff has no production call sites; DriverRunner::back_off owns the retry timer and reconnection decision."
    missing:
      - "Wire ConstructionBackoff upstream of the cold session factory."
      - "Delete or bypass the transport-owned reconnect loop."
  - truth: "A terminal session disposes the old operation tree before replacement, with no public downstream epoch or generation identifier."
    status: failed
    reason: "The public transport and relay surfaces expose SessionId and epoch/generation correlation, and the same long-lived DriverRunner survives failures and reconnects."
    artifacts:
      - path: "src/transport/connection.rs"
        issue: "Public ConnectionState, ConnectionEvent, ConnectionLease, SocketEvents, and errors expose SessionId; the runner increments it across reconnects."
      - path: "src/relay/protocol.rs"
        issue: "Public ParentSignal, RawRelaySocket, RelayEvent, RelayCapabilities, TypedRelaySocket, and ReqEvent expose epoch/generation APIs and values."
    missing:
      - "Replace the retained long-lived connection tree with terminal finite trees reconstructed by downstream operation retry."
      - "Remove public downstream session/epoch/generation identifiers and epoch-qualified send/event APIs."
  - truth: "Ping, Pong, clean close, and deterministic bounded shutdown work on the actual managed WebSocket path."
    status: failed
    reason: "The ColdWebSocket helper classifies code 1000 normally, but ManagedSocket uses another adapter that maps every Close frame to RemoteClosed and retries it. Its close_timeout is unused and shutdown awaits transport.close() without a bound."
    artifacts:
      - path: "src/transport/websocket.rs"
        issue: "close_timeout is validated but never used; tests exercise a pure classify_close helper rather than a peer handshake or teardown."
      - path: "src/transport/connection.rs"
        issue: "TokioTransport maps normal Close to an error, and shutdown/idle close awaits have no timeout."
    missing:
      - "Use one WebSocket adapter for the managed path, treat code 1000 as normal, and retain abnormal code/reason."
      - "Drive local close until peer response or the configured timeout, then force release."
---

# Phase 2: Demand-Driven WebSocket Lifecycle Verification Report

**Phase Goal:** Consumers can use a shared finite Nostr WebSocket session whose physical lifetime follows operation demand predictably across idle, failure, operation-scoped reconstruction, and shutdown states.
**Verified:** 2026-09-02T20:00:00Z
**Status:** gaps_found
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | CONN-01: the public managed path validates ws/wss and applies bounded WebSocket configuration | ✗ FAILED | `ColdWebSocket` validates schemes at `websocket.rs:159-177` and configures tungstenite at `websocket.rs:192-200`, but `managed_socket_with_connector` only calls `into_client_request` at `connection.rs:882-895`; its native connector calls unconfigured `connect_async` at `connection.rs:476-483`. No production `ColdWebSocket` call site exists. |
| 2 | CONN-02: first live demand opens the socket and final demand starts the configured idle policy | ✗ FAILED | The legacy manager is demand-aware (`connection.rs:946-999`, `1078-1100`), but its public default is 30 seconds (`connection.rs:393-402`), contradicting locked D-07's 60-second transport default. The separate `Shared` 60-second tests do not wire into this path. |
| 3 | CONN-03: demand returning during keep-alive reuses the existing socket | ✓ VERIFIED | Production `run_open` clears `idle_until` and returns to `Open` without reconnecting (`connection.rs:1087-1100`); `last_demand_starts_keepalive_and_new_demand_cancels_it` passed. |
| 4 | CONN-04: operation-scoped retry uses a passive cancellable bounded backoff gate, with no idle work | ✗ FAILED | `ConstructionBackoff` has no production uses outside its own tests. `DriverRunner::run` decides `will_retry` and calls its driver-owned `back_off` loop (`connection.rs:1015-1041`, `1055-1076`). The passing `clean_remote_close_retries_while_demand_remains` test proves the prohibited behavior. |
| 5 | CONN-05: terminal trees are atomically replaced and no identifiers leak downstream | ✗ FAILED | `DriverRunner` remains alive and increments `session_id` (`connection.rs:946-1027`). Public `ConnectionState`/`ConnectionEvent` expose it (`connection.rs:105-176`). Public relay APIs expose `open_generation`, `send_at_epoch`, `RelayEvent::Message.epoch`, `connection_generations`, generation-qualified sends, and `ReqEvent::Opened.epoch` (`protocol.rs:17-130`, `360-468`, `651-656`). |
| 6 | CONN-06: current and changing connection/backoff state can be observed without demand | ✓ VERIFIED | `state()` and `backoff_state()` only subscribe to `Latest` subjects (`connection.rs:653-665`); `state_observation_is_passive_during_idle_and_cooldown` passed. |
| 7 | CONN-07: control frames, clean close, and bounded local shutdown are correct on the managed path | ✗ FAILED | The actual `TokioTransport` filters Ping/Pong but maps every Close to `RemoteClosed` (`connection.rs:491-515`). The cold helper's `close_timeout` is never used (`websocket.rs:60-105`, `180-225`), and driver teardown awaits `transport.close()` without timeout (`connection.rs:1083-1085`, `1116-1119`). |

**Score:** 2/7 truths verified (0 present, behavior-unverified)

## Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/share.rs` | Generic demand-driven share/reset ownership | ⚠️ ORPHANED | Exists, substantive, and unit-tested, but no managed transport/relay/demo production call site uses `Shared`. |
| `src/streams/operators.rs` | Transparent tap and retry composition | ⚠️ PARTIAL | `tap` is substantive and tested, but it is not used to compose public connection state; the manager sets state directly. |
| `src/transport/websocket.rs` | Validated bounded finite WebSocket | ⚠️ ORPHANED | Exists and contains real native I/O, but the public `managed_socket`/relay path uses the separate `TokioTransport`. Local close timeout is not implemented. |
| `src/transport/connection.rs` | Passive gate, focused state, finite managed composition | ✗ WRONG IMPLEMENTATION | Focused state exists, but production uses the older persistent driver/reconnect/session-ID architecture. |
| `src/transport/mod.rs` | Curated epoch-free transport exports | ✗ FAILED | Wildcard-exports public `SessionId` and all session-bearing connection types. |
| `src/relay/protocol.rs` | Epoch-free retained relay bridge | ✗ FAILED | Public epoch/generation traits, fields, capabilities, and operations remain. |
| `COVERAGE.md` | Complete source/decision audit | ⚠️ CONTRADICTED | Claims implementation that direct source inspection disproves, including D-02, D-10, D-21, and D-23. |

## Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `src/transport/websocket.rs` | `src/streams/share.rs` | cold session factory under sharing | ✗ NOT_WIRED | No cross-reference or composition call exists. The automated pattern probe was a false positive because it searched broad words in either file. |
| `src/streams/share.rs` | bounded multicast behavior | broadcast-based bounded generation | ✓ WIRED | `Shared` constructs a bounded broadcast channel and owns source/reset tasks. |
| `src/transport/connection.rs` | `src/transport/websocket.rs` | bounded cold factory behind passive gate | ✗ NOT_WIRED | `connection.rs` neither imports nor invokes `ColdWebSocket`, `WebSocketConfig`, or its session factory. |
| `src/transport/connection.rs` | passive state subjects | state/backoff observation | ✓ WIRED | `Latest<ConnectionState>` and `Latest<BackoffState>` are updated and exposed without a demand lease. |
| `src/relay/protocol.rs` | `src/transport/connection.rs` | epoch-free typed duplex | ✗ PARTIAL | The relay consumes `ManagedSocket`, but specifically translates `SessionId` into generation/epoch APIs rather than removing them. |
| `src/transport/websocket.rs` | tokio-tungstenite | bounded control/close adapter | ⚠️ PARTIAL | Bounds and incoming control filtering are wired inside the orphaned cold session. The close deadline is not used and the live managed path uses a different adapter. |

## Data-Flow Trace (Level 4)

This is an infrastructure phase rather than a rendered-data phase. The relevant runtime flow is connector/session composition:

| Artifact | Runtime value | Source | Produces real behavior | Status |
|---|---|---|---|---|
| `ColdWebSocket` | bounded WebSocket frames | `connect_async_with_config` | Yes, if polled directly | ⚠️ DISCONNECTED from public managed stack |
| `ManagedSocket` | connection frames/status | `DriverRunner` → unconfigured `TokioWebSocketConnector` | Yes | ✗ FLOWS THROUGH WRONG LIFECYCLE |
| `ConstructionBackoff` | passive cooldown | direct caller-owned future | Only unit tests call it | ✗ DISCONNECTED |
| `Shared` | finite generation values | supplied cold factory | Only isolated tests use the intended WebSocket-shaped lifecycle | ✗ DISCONNECTED |

## Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Workspace behavior | `cargo test --all-targets` | 84 passed, 0 failed | ✓ PASS (compilation/regression only) |
| Formatting | `cargo fmt --all -- --check` | exit 0 | ✓ PASS |
| Warnings | `cargo clippy --all-targets -- -D warnings` | exit 0 | ✓ PASS |
| Documentation tests | `cargo test --doc` | 2 passed | ✓ PASS |
| No downstream epoch/generation API | `rg -n 'epoch|generation|SessionId|session_id' src/transport src/relay/protocol.rs` | Extensive public matches | ✗ FAIL |
| Passive backoff is production-wired | production call-site search for `ConstructionBackoff::{wait,record_*}` | Calls occur only in `connection.rs` unit tests | ✗ FAIL |

## Probe Execution

No Phase 02 probe script is declared or present. Step 7c: SKIPPED (no probe contract).

## Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| CONN-01 | 02-01, 02-03 | ✗ BLOCKED | Validated/bounded cold implementation is not the exported managed relay path. |
| CONN-02 | 02-01, 02-02 | ✗ BLOCKED | Demand transitions exist, but locked 60-second default is not on the consumer path. |
| CONN-03 | 02-01, 02-02 | ✓ SATISFIED | Production keep-alive reuse test passes and code preserves the open transport. |
| CONN-04 | 02-02, 02-03 | ✗ BLOCKED | Retry remains transport/driver-owned; passive gate is unwired. |
| CONN-05 | 02-01, 02-02, 02-03 | ✗ BLOCKED | Long-lived tree and downstream identifiers remain public. |
| CONN-06 | 02-02, 02-03 | ✓ SATISFIED | Latest-value status/backoff observation does not lease demand. |
| CONN-07 | 02-03 | ✗ BLOCKED | Actual managed path mishandles normal close and lacks bounded close teardown. |

No Phase 02 requirements are orphaned from the three plan frontmatters.

## Test Quality Audit

| Test File | Linked Req | Active | Skipped | Circular | Assertion Level | Verdict |
|---|---|---:|---:|---|---|---|
| `src/streams/share.rs` | CONN-02/03/05 | 8 | 0 | No | Behavioral | Strong for isolated `Shared`; insufficient for public-stack wiring. |
| `src/transport/connection.rs` | CONN-02/03/04/05/06 | 17 | 0 | No | Behavioral | Several tests prove the legacy reconnect/session-ID design, contradicting locked Phase 02 semantics. |
| `src/transport/websocket.rs` | CONN-01/07 | 3 | 0 | No | Value/helper | No fake-peer Ping/Pong test or bounded local-close test exists; `close_timeout` is only checked for nonzero. |
| `src/relay/protocol.rs` | CONN-05 | 19 | 0 | No | Weak source substring | `retained_wire_protocol_is_epoch_free` checks only three narrowly constructed forbidden spellings while the same file publicly exposes many epoch/generation identifiers. BLOCKER. |

**Disabled tests on requirements:** 0  
**Circular patterns detected:** 0  
**Insufficient or misleading assertions:** 2 — blocker because they are the claimed enforcement for CONN-05/07 prohibitions.

## Prohibition Verification

All PLAN prohibitions are test-tier. They therefore fail closed when enforcement is absent or misleading:

- **No detached/reconnect ownership after reset:** unverified/violated — the public `SocketDriver` owns reconnection and survives session failure.
- **No public connection epoch/generation identifier:** unverified/violated — public session IDs and relay epoch/generation APIs remain.
- **No transport-owned reconnect loop:** unverified/violated — `DriverRunner::run` and `back_off` implement it directly.
- **Observation must not create demand:** verified by active behavior test.
- **Control frames must not reach applications:** partially demonstrated in two adapters, but the plan-promised fake-peer control test is absent.
- **No unbounded WebSocket buffers:** unverified on the actual managed path because it calls `connect_async` without `WebSocketConfig`.

## Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `src/transport/connection.rs` | 946 | Parallel legacy lifecycle implementation | 🛑 Blocker | Bypasses the newly added cold/share/passive-gate architecture. |
| `src/relay/protocol.rs` | 945 | Misleading source-search test | 🛑 Blocker | Test named epoch-free passes while public epoch/generation APIs remain in the same file. |
| `src/transport/websocket.rs` | 60 | Configuration field with no behavioral use (`close_timeout`) | 🛑 Blocker | Local close can wait without the promised bound. |

No `TBD`, `FIXME`, `XXX`, ignored tests, or placeholder markers were found in phase-owned source files.

## Decision Coverage

The automated decision-coverage heuristic reported 24/24 CONTEXT decisions honored. This is non-blocking and text-based. Direct behavioral verification contradicts several of those textual matches: D-02, D-07, D-10, D-12, D-21, and D-23 are not true on the public managed relay path.

## Human Verification Required

None. This is a foundation/infrastructure phase, and the blocking discrepancies are deterministically observable in source and tests.

## Deferred-Item Filter

Phase 3 owns NIP-01 operation policy and typed operations, but it does not explicitly promise to replace Phase 2's transport-owned reconnect loop, wire the cold/bounded adapter, implement bounded local close, or remove public generation identifiers. Moreover, those are explicit Phase 2 success criteria and locked decisions. No blocker is deferred.

## Gaps Summary

The phase created several useful primitives, but did not replace the consumer-facing lifecycle with them. `Shared`, `ColdWebSocket`, and `ConstructionBackoff` pass isolated tests while the exported `ManagedSocket` and retained relay continue using the prior persistent reconnect/session-ID architecture. The actual managed adapter bypasses WebSocket bounds, treats normal close as failure, and has no bounded close handshake. These are goal-level blockers, not documentation discrepancies.

---

_Verified: 2026-09-02T20:00:00Z_  
_Verifier: the agent (gsd-verifier)_
