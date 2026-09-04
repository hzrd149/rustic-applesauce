# Phase 3: Typed Single-Relay Operations - Research

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions

### Factory-Based Operation Composition
- **D-01:** Relay operations return reusable, cloneable, inert factories analogous to RxJS Observables. Subscribing to a factory creates a fresh pull-based, single-use Rust `Stream` execution. — **Reversibility:** costly — changing this later would alter every single-relay operation return type, operator contract, and the Phase 4 pool/group API built upon them.
- **D-02:** Factory wrappers are the common composition mechanism for timeout, retry, repeat, sharing, taps, and later stream behaviors. Ordinary Rust stream adapters may still transform each produced execution stream.
- **D-03:** Convenience methods provide composed defaults, but consumers may change those compositions or build directly from public lower-level factories and sources. Generic operators are not restricted by operation type; risky compositions are documented rather than prohibited.
- **D-04:** `retry` follows RxJS semantics: it preserves values already emitted by failed attempts, suppresses retryable intermediate errors while attempts remain, constructs fresh atomic attempts, and emits only the final exhausted error. Duplicate values across attempts are possible; deduplication is a separate explicit operator.

### Live Subscription Lifecycle
- **D-05:** A live subscription emits `EOSE` and remains live for subsequent matching events.
- **D-06:** A live subscription is atomic to one transport session. Transport loss surfaces a concrete typed terminal error and terminates the operation; it does not automatically resubscribe. Consumers explicitly compose repeat/retry behavior when wanted.
- **D-07:** Relay-declared `CLOSED` emits the relay reason and then completes normally. It is not automatically retried.
- **D-08:** Dropping a subscription sends best-effort `CLOSE`, releases demand promptly without waiting for acknowledgement, and prevents stale later messages from reaching the disposed operation.
- **D-09:** D-06 intentionally supersedes the automatic per-connection resubscription wording in NIP1-03 and Phase 3 success criterion 2. Planning must reconcile those artifacts with the locked atomic-operation and explicit-composition model.

### Finite Request Completion
- **D-10:** A finite request emits matching `EVENT` values, emits `EOSE`, and then completes.
- **D-11:** The convenience request factory composes a timeout covering the entire interval from subscription until `EOSE`. `EVENT` values do not disable or reset the timer; expiration is a terminal stream error.
- **D-12:** Request timeout uses a relay-level default with a per-request override.
- **D-13:** Retrying a request creates fresh attempt state, including protocol subscription ID, routing view, timer, demand, and best-effort cleanup. Values already emitted by prior attempts remain observable under D-04.

### Publish Outcomes
- **D-14:** A correlated `OK` emits a typed acknowledgement retaining `accepted`, rejection/acceptance status, and the relay message, then completes.
- **D-15:** The convenience publish factory composes the relay-level default timeout and permits per-operation override.
- **D-16:** Transport loss after local `EVENT` admission but before matching `OK` produces a concrete indeterminate terminal transport error. Default publish behavior does not replay because the relay may already have stored the event.
- **D-17:** Consumers may nevertheless apply generic `retry` to a publish factory or replace the convenience composition. Documentation must explain duplicate and indeterminate replay risk; the type system must not block advanced composition.

### Routing and Diagnostics
- **D-18:** Expose the shared decoded typed relay-message source publicly. Convenience operations filter it by subscription ID or event ID; neither the socket nor source maintains a central registry of downstream operations.
- **D-19:** A valid message that does not match an individual operation is simply ignored by that operation. After drop, later messages for its former ID naturally have no interested consumer; there is no global “unmatched operation” diagnosis.
- **D-20:** Uncorrelated NIP-01 `NOTICE` messages appear once on a relay-level diagnostic stream rather than being duplicated into every active operation.
- **D-21:** Malformed JSON or structurally invalid NIP-01 messages emit relay-level decode diagnostics and do not terminate the WebSocket or unrelated operations.
- **D-22:** Terminal lower-layer failures propagate as their concrete typed terminal errors through every affected convenience operation.

### the agent's Discretion
- Choose final Rust names for the reusable factory trait, subscription/activation method, concrete request/subscription/publish factory types, and operator extension traits while keeping the factory-versus-execution distinction explicit.
- Choose the exact relay-level default request and publish timeout durations; both must remain overridable per operation.
- Define the typed error and diagnostic enum shapes while preserving the terminal/nonterminal and relay-level/operation-level boundaries above.
- Define retry eligibility configuration and attempt-count vocabulary, provided generic consumers remain free to compose retry around any compatible factory.

### Deferred Ideas (OUT OF SCOPE)

None — discussion stayed within phase scope.
</user_constraints>

**Researched:** 2026-09-04
**Domain:** Typed NIP-01 client operations over finite, demand-driven Rust streams
**Confidence:** HIGH for in-repo architecture and protocol shapes; MEDIUM for external documentation

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| NIP1-01 | A consumer can encode outgoing and decode incoming typed NIP-01 client/relay messages required for subscriptions, requests, and publishing | Preserve and test the existing typed codec; separate decoded messages from relay diagnostics. |
| NIP1-02 | A consumer can open a live subscription that routes matching `EVENT`, `EOSE`, `CLOSED`, and diagnostic messages to the correct operation | Use per-activation subscription IDs and local filtering over the public decoded source; keep diagnostics relay-scoped. |
| NIP1-03 | An active live subscription resends exactly one `REQ` per new connection epoch and does not retry a relay-declared `CLOSED` response by default | D-06/D-09 supersede automatic epoch resubscription: one atomic activation sends one `REQ`; explicit retry/repeat creates a new activation, while `CLOSED` completes normally. |
| NIP1-04 | A consumer can make a finite request that emits events and completes under a documented EOSE-and-timeout policy even when a relay remains silent | Wrap the whole fresh request activation in one deadline; EOSE emits then completes and triggers best-effort CLOSE. |
| NIP1-05 | A consumer can publish a prebuilt event and receive a typed `OK`, rejection, timeout, transport, or cancellation outcome correlated by event ID | Correlate by event ID and distinguish acknowledged, timeout, admission, cancellation, and indeterminate-after-admission failures. |
| NIP1-06 | Dropping or completing a REQ-based operation sends a best-effort `CLOSE`, releases demand promptly, and prevents later emission from stale operation state | Retain an armed drop guard only after REQ admission; disarm/attempt once on EOSE or CLOSED; dropping the execution drops its routing view and lease. |
| NIP1-07 | Publish operations are never replayed ambiguously after reconnect unless an explicit future policy opts into that behavior | Convenience publish activates exactly once; generic retry remains available but is deliberately opt-in and documented as possibly duplicating admission. |
</phase_requirements>

## Summary

Phase 3 should be planned as a refactor of the retained protocol layer onto the already completed factory/session foundations, not as a new protocol stack. `OperationSpec<T, E, L>` is already an inert, cloneable factory whose `activate()` produces a fresh non-cloneable, fused execution and retains a lease until completion/drop. [VERIFIED: src/streams/operation.rs:10-17,30-63,65-81,83-128] The current relay layer already implements the required NIP-01 JSON arrays and local correlation, but returns direct boxed streams and mixes operation values, diagnostics, string-erased failures, and synthetic completion events. [VERIFIED: src/relay/protocol.rs:68-92,156-193,294-300,487-513,533-668]

The central planning boundary is three public surfaces: (1) a shared decoded message source, (2) a relay-level diagnostic source for `NOTICE` and decode failures, and (3) inert operation factories whose fresh executions locally correlate replies. One activation owns exactly one transport session, one routing view, one generated ID (for REQ), one timer where applicable, and one cleanup guard. [VERIFIED: src/relay/protocol.rs:15,355-378,533-698] This directly enforces D-06/D-09: automatic reconnect/resubscription is removed from the atomic operation; retry/repeat reconstruct the complete activation tree.

Official NIP-01 confirms that EOSE marks the boundary between stored and newly received events while the subscription remains active, CLOSED ends a server-side subscription, OK is correlated by event ID, and NOTICE has no specified routing/treatment rules. [CITED: https://github.com/nostr-protocol/nips/blob/master/01.md#communication-between-clients-and-relays] That supports keeping NOTICE relay-scoped, treating CLOSED as normal operation completion after a typed value, and making finite request completion a library policy layered over EOSE.

**Primary recommendation:** Refactor `Relay` around public reusable factory/source primitives, then implement subscription, request, and publish as thin per-activation state machines with typed terminal errors, a single whole-operation timeout, and an exactly-once best-effort REQ cleanup guard.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| NIP-01 encode/decode | API / Backend (library protocol layer) | Transport | Protocol owns typed JSON arrays; transport owns only WebSocket frames. [VERIFIED: src/relay/protocol.rs:68-292,380-448] |
| Shared decoded messages | API / Backend (relay layer) | Transport | Relay codec maps each transport view into typed messages while preserving concrete parent signals. [VERIFIED: src/relay/protocol.rs:294-318,380-405] |
| Operation correlation | API / Backend (operation activation) | — | Each fresh execution filters by its own subscription or event ID; no central operation registry is required. [VERIFIED: src/relay/protocol.rs:586-622,642-665] |
| Demand/cancellation | Transport | API / Backend | The transport lease owns physical demand; operation drop owns protocol CLOSE and drops its view/lease. [VERIFIED: src/streams/operation.rs:73-109; src/relay/protocol.rs:565-569,676-698] |
| Deadline/retry composition | Stream foundation | Relay convenience API | Generic composition belongs below protocol; relay methods supply safe defaults. [VERIFIED: src/streams/operators.rs:258-296; src/streams/operation.rs:13-17] |
| Diagnostics | API / Backend (relay layer) | Transport | NOTICE/decode failures are relay-wide protocol observations, while terminal parent failures flow into affected operations. [VERIFIED: src/relay/protocol.rs:294-300,383-405] |

## Project Constraints (from AGENTS.md)

- Use Rust 2024 and Tokio; v0.1 transport is Nostr WebSocket only. [VERIFIED: Cargo.toml:1-18; AGENTS.md]
- Connections remain demand-driven, and all internal queues/fan-out remain bounded with observable lag/backpressure. [VERIFIED: AGENTS.md]
- Prefer idiomatic Rust semantics over TypeScript API compatibility; Applesauce is behavioral inspiration only. [VERIFIED: AGENTS.md]
- Keep reusable library code free of routine console output and expose failures/state through typed returns or event streams. [VERIFIED: AGENTS.md]
- Keep tests colocated with implementation by default; name them as behavior statements and use `#[tokio::test]` for async tests. [VERIFIED: AGENTS.md]
- Public items require rustdoc; explain concurrency/lifecycle invariants adjacent to the implementation. [VERIFIED: AGENTS.md]
- Format with repository rustfmt (`tab_spaces = 2`), run `cargo fmt --all`, and keep `cargo clippy --all-targets` warning-free without broad undocumented allows. [VERIFIED: rustfmt.toml; AGENTS.md]
- This research artifact is being written inside the explicitly invoked GSD plan-phase workflow; implementation edits must later run through `/gsd-execute-phase`. [VERIFIED: AGENTS.md]

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Rust standard library | rustc 1.95.0 available | `Arc`, atomics, `Duration`, pinning, typed enums | Already establishes identity generation and ownership without new dependencies. [VERIFIED: environment probe; src/relay/protocol.rs:12-15] |
| Tokio | locked 1.53.1 | Async timing, paused-clock tests, bounded channels | Existing runtime; `tokio::time::timeout` cancels the wrapped future by drop when its deadline expires. [CITED: https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html] |
| futures-util / futures-core | locked 0.3.34 | `Stream`, `StreamExt`, boxed execution streams | Existing public composition model; `Stream` is single-consumer asynchronous iteration and termination is `None`. [CITED: https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html] |
| async-stream | locked 0.3.6 | Compact per-activation async state machines | Already used by relay and operator implementations. [VERIFIED: Cargo.lock; src/relay/protocol.rs:8,560-624] |
| serde / serde_json | locked 1.0.229 / 1.0.151 | Typed event/filter serialization and structural NIP-01 parsing | Existing codec uses typed deserialization and compact JSON arrays. [VERIFIED: Cargo.lock; src/relay/protocol.rs:11,76-92,231-292] |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| tokio-stream | locked 0.1.19 | Tokio receiver stream adapters | Reuse only where an existing bounded channel must become a `Stream`; do not introduce channels for operation routing. [VERIFIED: Cargo.lock; Cargo.toml:11] |
| tokio-tungstenite | locked 0.30.0 | WebSocket transport | Remains below the protocol layer; Phase 3 should not parse tungstenite frames directly outside `Nip01Codec`. [VERIFIED: Cargo.toml:14; src/relay/protocol.rs:380-405] |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Existing `OperationSpec` | A new protocol-specific observable trait | Rejected: duplicates activation/laziness semantics and creates two factory vocabularies before Phase 4. [VERIFIED: src/streams/operation.rs:13-69] |
| Local per-operation filtering | Central correlation registry | Rejected by D-18/D-19; central mutable lifecycle bookkeeping adds stale-registration races. |
| Existing typed codec | A third-party Nostr SDK | Out of scope and unnecessary; Phase 3 already has all required NIP-01 shapes and accepts prebuilt events. [VERIFIED: src/relay/protocol.rs:68-292] |

**Installation:** No new package installation is recommended. Use the locked dependency graph. [VERIFIED: Cargo.toml:9-21]

## Package Legitimacy Audit

Not applicable: the recommended plan installs no external packages. [VERIFIED: Cargo.toml:9-21]

## Architecture Patterns

### System Architecture Diagram

```text
consumer constructs Relay operation factory (inert)
                    |
                    v activate / first poll
fresh operation state: ID + decoded-source view + transport lease + cleanup guard
                    |
                    +--> send one REQ or EVENT through typed codec
                    |
WebSocket frames --> Nip01Codec --> decoded RelayMessage source
                    |                    |
                    |                    +--> NOTICE/decode issue --> relay diagnostics source
                    |                    |
                    |                    +--> matching id ----------> operation value
                    |                    +--> nonmatching id -------> ignored locally
                    |                    +--> terminal parent ------> typed operation error
                    |
                    +--> EOSE: subscription continues / request emits then completes
                    +--> CLOSED: emit reason then normal completion
                    +--> OK: emit acknowledgement then completion
                    +--> timeout/drop: typed terminal or cancellation + best-effort CLOSE
```

### Recommended Project Structure

```text
src/
├── streams/
│   ├── operation.rs   # reusable factory and single-use execution
│   └── operators.rs   # factory-aware retry/timeout/repeat/tap composition
├── relay/
│   ├── mod.rs         # curated public operation/diagnostic exports
│   └── protocol.rs    # codec, shared decoded source, typed operation state machines
└── transport/
    └── connection.rs  # finite demand lease and concrete terminal transport errors
```

### Pattern 1: Subscribe Before Send

Open the decoded source view before awaiting REQ/EVENT admission. This avoids missing a fast reply between send completion and subscription setup. The current implementation already follows this ordering. [VERIFIED: src/relay/protocol.rs:577-578,636-637]

### Pattern 2: One Fresh State Bundle Per Activation

Generate the subscription ID inside the factory activator, not when constructing/cloning the factory. Create the routing view, timer, demand lease, and cleanup guard in the same activation. `OperationSpec::new` defers its activator until first poll. [VERIFIED: src/streams/operation.rs:42-63,83-103] This is essential because the current `req_with_mode` allocates the ID before stream polling and therefore cannot simply be wrapped unchanged. [VERIFIED: src/relay/protocol.rs:549-560]

### Pattern 3: Typed Terminal Channel, Values Separate

Make execution items `Result<OperationValue, OperationError>` so intermediate protocol values (`Event`, `Eose`, `Closed`, acknowledgement) stay values while timeout, send admission, transport termination, cancellation, lag, and unsupported capability are typed errors as appropriate. The current `ReqEvent::Error(String)` and `PublishEvent::Error(String)` erase source identity and must not survive the refactor. The current variants are verbatim: `Parent(P)`, `Opened { id: String }`, `Event(Event)`, `Eose`, `Closed(String)`, `Notice(String)`, `DecodeError(Nip01DecodeError)`, `CapabilityMissing(RelayCapability)`, `Error(String)`, `Completed`; and `Parent(P)`, `Sent { event_id: String }`, `Ok { accepted: bool, message: String }`, `Notice(String)`, `DecodeError(Nip01DecodeError)`, `CapabilityMissing(RelayCapability)`, `Error(String)`, `Completed`. [VERIFIED: src/relay/protocol.rs:487-513]

### Pattern 4: Exactly-Once Armed Cleanup

Keep a drop guard initially disarmed; arm only after successful REQ admission; on finite EOSE explicitly attempt CLOSE before completion; on relay CLOSED disarm because the relay already ended the subscription; on transport terminal disarm because the owning session is gone. Its existing fields are verbatim: `socket: S`, `id: String`, `armed: bool`. [VERIFIED: src/relay/protocol.rs:565-581,604-618,676-698]

### Pattern 5: Retry Reconstructs, Never Resets

Factory-level retry must activate a new atomic attempt after dropping the failed one. The existing retry already preserves successful values and suppresses intermediate errors until attempts are exhausted, but its public input is an arbitrary `FnMut() -> Stream`; plan an adapter/extension over the selected factory vocabulary rather than protocol-specific retry loops. [VERIFIED: src/streams/operators.rs:258-296]

### Anti-Patterns to Avoid

- **Allocating IDs at factory construction:** cloned factories would share correlation state across independent executions. Generate IDs per activation.
- **Resetting request timeout on EVENT:** contradicts D-11 and allows a chatty relay to postpone EOSE forever.
- **Treating `CLOSED` as an error:** D-07 requires emitting the reason and completing normally; this also prevents generic retry from restarting it by default.
- **Duplicating NOTICE/decode diagnostics into operations:** uncorrelated diagnostics belong on one relay-level stream under D-20/D-21.
- **Stringifying lower-layer errors:** loses the distinction between timeout, cancellation, lag, admission failure, and indeterminate transport termination.
- **Retrying publish in the convenience method:** after EVENT admission, failure before OK is indeterminate; implicit replay can duplicate a stored event.
- **Central operation registry:** violates D-18/D-19 and creates extra shared mutable lifecycle state.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Reusable async operation | Clone/reset logic for a `Stream` | `OperationSpec` + fresh `Operation` | Streams are executions; factory activation owns reconstruction. [VERIFIED: src/streams/operation.rs:13-17,65-81] |
| Deadline scheduling | A spawned timer task/channel | `tokio::time::sleep_until` or `timeout` inside activation | Drop cancels Tokio timeout without extra cleanup. [CITED: https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html] |
| Retry loop in each relay operation | Separate request/subscription retry state machines | Generic factory operator | D-02/D-04 require common semantics; the existing retry algorithm is reusable. [VERIFIED: src/streams/operators.rs:258-296] |
| JSON array parsing | Indexing raw strings manually | `serde_json::Value` plus typed `Event`/`Filter` deserialization | Existing codec validates arity and scalar types before constructing variants. [VERIFIED: src/relay/protocol.rs:231-292] |
| Correlation dispatcher service | HashMap registry and background router | Independent filtered decoded-source views | Existing source already supports fresh views and local filtering. [VERIFIED: src/relay/protocol.rs:355-378,586-665] |

**Key insight:** The difficult behavior is lifetime composition, not wire syntax. Keep all owned resources in one activation tree so Rust drop order provides cancellation and stale-route disposal.

## Common Pitfalls

### Pitfall 1: Requirement/Decision Contradiction
**What goes wrong:** A plan implements NIP1-03 and roadmap criterion 2 literally by resending within one live operation.  
**Why it happens:** Those artifacts predate D-06/D-09.  
**How to avoid:** State in the plan that one activation sends exactly one REQ; retry/repeat creates a new activation and new transport session.  
**Warning signs:** public epoch IDs, an internal reconnect loop, or a REQ resend branch in the operation state machine.

### Pitfall 2: Timeout Starts Too Early
**What goes wrong:** Constructing a request factory starts elapsed time before anyone polls it.  
**Why it happens:** Timer/ID allocation occurs outside the activator.  
**How to avoid:** Construct the deadline during fresh activation/first poll. Tokio timers must also be constructed in a timer-enabled runtime. [CITED: https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html]  
**Warning signs:** a `Sleep` stored in the cloneable factory or flaky tests based on wall-clock time.

### Pitfall 3: Completion Marker as Data
**What goes wrong:** Consumers must interpret `Completed` and then also observe stream termination.  
**Why it happens:** The current API models completion twice. The existing variants include `Completed`. [VERIFIED: src/relay/protocol.rs:487-513]  
**How to avoid:** Represent completion as `None`; keep EOSE/CLOSED/OK as meaningful typed values.  
**Warning signs:** tests asserting `Completed` followed by `None`.

### Pitfall 4: Cleanup Before Admission or More Than Once
**What goes wrong:** An unadmitted operation sends CLOSE, or EOSE plus Drop sends two CLOSE messages.  
**Why it happens:** cleanup is not guarded by an armed/exchanged state.  
**How to avoid:** Preserve the arm-after-admission and clear-before-attempt invariant. [VERIFIED: src/relay/protocol.rs:565-581,682-697]  
**Warning signs:** cleanup tests count zero-or-two closes instead of exactly one.

### Pitfall 5: Diagnostics Become Fatal
**What goes wrong:** malformed or uncorrelated relay input tears down unrelated operations.  
**Why it happens:** decode diagnostics are mixed into operation error types.  
**How to avoid:** publish them on the relay diagnostic source and continue polling the transport. The codec currently converts bad text/binary frames into `RelayEvent::DecodeError` rather than terminating. [VERIFIED: src/relay/protocol.rs:383-405]  
**Warning signs:** decoder uses `?` in the transport stream loop or each operation emits the same NOTICE.

### Pitfall 6: Publish Transport Failure Is Misclassified
**What goes wrong:** a post-admission disconnect is treated as safe retry or definite rejection.  
**Why it happens:** current code stringifies it as `"connection lost before publish acknowledgement"`. [VERIFIED: src/relay/protocol.rs:642-660]  
**How to avoid:** use a concrete indeterminate-after-admission terminal error; convenience publish must not retry.

## Code Examples

The exact public names remain planner discretion, so the following is structural pseudocode, not a locked API. [ASSUMED]

### Fresh REQ Activation Skeleton

```rust
// Structural pseudocode; final enum/type names are planner discretion. [ASSUMED]
OperationSpec::new(move || {
  let id = next_subscription_id();
  let events = relay.decoded_messages();
  let lease = relay.acquire_operation()?;
  let stream = request_attempt(relay.clone(), id, filters.clone(), events, deadline);
  Ok((lease, Box::pin(stream)))
})
```

### Whole-Operation Deadline Skeleton

```rust
// Source pattern: Tokio timeout cancels the wrapped future when elapsed.
// https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html
match tokio::time::timeout(duration, wait_until_eose()).await {
  Ok(result) => result,
  Err(_) => Err(/* typed timeout */), // final name [ASSUMED]
}
```

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Direct single-use `BoxStream` from `Relay::req/request/publish` | Inert cloneable factory producing fresh atomic execution | Locked for Phase 3 by D-01 | IDs, timer, source view, demand and cleanup move inside activation. |
| Automatic per-connection resubscription | Atomic operation plus explicit factory retry/repeat | Locked by D-06/D-09 | Reconciles lifecycle with finite Phase 2 transport trees. |
| NOTICE/decode error copied into every operation | One relay diagnostic source | Locked by D-20/D-21 | Eliminates diagnostic duplication and unrelated-operation coupling. |
| `Error(String)` and synthetic `Completed` values | Typed terminal `Result` and normal stream termination | Required by D-22 and established stream contracts | Enables retry eligibility without parsing messages. |

**Deprecated/outdated:**
- Current direct `Relay::req`, `Relay::request`, and `Relay::publish` return types are implementation scaffolding to refactor. [VERIFIED: src/relay/protocol.rs:539-553,627-668]
- `BoxStream` rustdoc currently calls a single-use stream the RxJS Observable analogue; D-01 moves that analogy to the reusable factory/source. [VERIFIED: src/streams/read.rs:9-13]
- The roadmap's automatic epoch resend criterion is superseded by D-06/D-09.

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | Structural example names such as `decoded_messages`, `acquire_operation`, and `request_attempt` | Code Examples | Low; planner must choose final public/internal names. |
| A2 | Concrete default request and publish timeout durations | Open Questions | Medium; user delegated the choice, but product expectations do not supply a target. |

## Open Questions

1. **What default request and publish deadlines should be locked?**
   - What we know: both are relay-level defaults with per-operation override (D-12/D-15).
   - What's unclear: no product latency target or interoperability data specifies exact durations.
   - Recommendation: planner selects conservative documented constants and makes paused-time tests assert configuration/override behavior rather than arguing from an unverified industry default. [ASSUMED]
2. **Should cancellation appear as a yielded error or solely as drop semantics?**
   - What we know: explicit driver cancellation is a concrete connection event and D-22 requires terminal lower-layer failures to propagate. The connection values are verbatim: `Opened`, `Frame { frame: Arc<SocketFrame> }`, `Disconnected { cause: Arc<ConnectionError>, will_retry: bool }`, `Cancelled`. [VERIFIED: src/transport/connection.rs:177-190]
   - What's unclear: ordinary consumer drop cannot yield an item to that same dropped consumer.
   - Recommendation: propagate observed driver cancellation as a typed terminal error, while documenting direct stream drop as silent caller cancellation plus best-effort cleanup.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|------------|-----------|---------|----------|
| rustc | Rust 2024 build | ✓ | 1.95.0 | — |
| cargo | build/test/doc/clippy | ✓ | 1.95.0 | — |
| Tokio test-util | deterministic timeout tests | ✓ | locked dependency feature | manual wall-clock tests are not acceptable |
| Live Nostr relay | unit implementation | not required | — | fake typed socket / fake connector |

**Missing dependencies with no fallback:** None. [VERIFIED: environment probe]

**Missing dependencies with fallback:** Live relay interoperability is intentionally not required for deterministic Phase 3 unit tests; use the existing fake socket pattern. [VERIFIED: src/relay/protocol.rs:700-805]

## Validation Architecture

### Test Framework

| Property | Value |
|----------|-------|
| Framework | Rust built-in harness + Tokio 1.53.1 `#[tokio::test]` / paused time |
| Config file | `Cargo.toml`; tests colocated in `src/relay/protocol.rs` and stream modules |
| Quick run command | `cargo test --lib relay::protocol --quiet` |
| Full suite command | `cargo test --all-targets` |

The current library suite passes 87/87 tests on this machine. [VERIFIED: environment test run 2026-09-04]

### Phase Requirements → Test Map

| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| NIP1-01 | exact JSON shapes, arity/type validation, malformed input diagnostics | unit/table | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing |
| NIP1-02 | concurrent IDs route EVENT/EOSE/CLOSED only to matching operation; NOTICE/decode diagnostic emitted once relay-wide | unit/integration | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing |
| NIP1-03 | one REQ per atomic activation; CLOSED completes without retry; explicit retry makes fresh ID | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing |
| NIP1-04 | events do not reset deadline; EOSE emits then terminates; silent relay times out | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing |
| NIP1-05 | OK true/false retains message; pre/post-admission failures distinguished; timeout/cancellation typed | unit/paused-time | `cargo test --lib relay::protocol::tests --quiet` | ✅ extend existing |
| NIP1-06 | zero CLOSE pre-admission; exactly one after admission on drop/EOSE; stale later messages impossible | unit | `cargo test --lib relay::protocol::tests --quiet` | ✅ existing basis |
| NIP1-07 | convenience publish never reactivates; explicitly composed retry can reactivate and is documented | unit/doc | `cargo test --lib relay::protocol::tests --quiet` | ❌ Wave 0 behavior tests |

### Sampling Rate
- **Per task commit:** `cargo test --lib relay::protocol --quiet`
- **Per wave merge:** `cargo test --all-targets`
- **Phase gate:** `cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings && cargo test --all-targets && cargo test --doc`

### Wave 0 Gaps
- [ ] Add a reusable fake typed socket/session harness capable of concurrent views, admission control, concrete terminal events, and send/CLOSE counting.
- [ ] Add paused-time request and publish deadline tests before implementing timeout composition.
- [ ] Add compile-oriented API tests proving factory clone inertness and two activations get distinct IDs/views.
- [ ] Add diagnostic-source tests proving one NOTICE/decode diagnostic is not duplicated per operation.
- [ ] Add an explicit publish replay-safety test for convenience versus user-composed retry.

## Security Domain

Security enforcement is active at ASVS L1 with a high blocking threshold. [VERIFIED: .planning/config.json]

### Applicable ASVS Categories

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no | NIP-42 and signer identity are explicitly out of v0.1 scope. [VERIFIED: .planning/REQUIREMENTS.md] |
| V3 Session Management | no | This is a client library with no authenticated application session. [VERIFIED: phase scope] |
| V4 Access Control | no | Relay authorization is reported through typed CLOSED/OK messages, not enforced locally. [CITED: https://github.com/nostr-protocol/nips/blob/master/01.md#communication-between-clients-and-relays] |
| V5 Validation, Sanitization and Encoding | yes | Strict JSON-array arity/type validation, bounded subscription IDs, typed serde decoding, and nonfatal decode diagnostics. [VERIFIED: src/relay/protocol.rs:94-154,231-292] |
| V6 Cryptography | no new crypto | Phase accepts prebuilt events; do not implement signing or key custody. WSS/TLS remains transport-owned. [VERIFIED: .planning/REQUIREMENTS.md; Cargo.toml:14-15] |
| V7 Error Handling and Logging | yes | Preserve concrete typed errors; do not routinely log raw frames or relay-controlled messages from library code. [VERIFIED: AGENTS.md] |
| V13 API and Web Service | yes | Bound buffers/timeouts, treat frames as untrusted, and keep WebSocket protocol parsing isolated. [VERIFIED: AGENTS.md; src/relay/protocol.rs:380-405] |

### Known Threat Patterns for Rust Nostr Client Protocol

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Oversized/malformed relay JSON causes resource exhaustion or parser failure | Denial of Service | transport frame/message bounds plus structural decode errors that do not panic or terminate unrelated operations. [VERIFIED: src/relay/protocol.rs:231-292,383-405] |
| Relay spoofs correlation with unrelated subscription/event ID | Spoofing | compare exact per-activation ID/event ID and ignore nonmatches. [VERIFIED: src/relay/protocol.rs:601-621,658-664] |
| Raw relay-controlled message leaks into logs | Information Disclosure / Injection | library emits typed diagnostics without console output; applications decide escaped presentation. [VERIFIED: AGENTS.md] |
| Ambiguous publish replay duplicates side effect | Tampering | no convenience retry after admission; surface indeterminate typed terminal error. |
| Slow consumer exhausts shared delivery | Denial of Service | bounded fan-out and explicit lag error; never add unbounded per-operation queues. [VERIFIED: src/streams/read.rs:15-24,61-72] |

## Sources

### Primary (HIGH confidence)
- `src/streams/operation.rs` — factory/execution lifecycle and fusion.
- `src/streams/operators.rs` — existing retry semantics and composition surface.
- `src/relay/protocol.rs` — exact codec, message enums, routing, and cleanup behavior.
- `src/transport/connection.rs` — concrete terminal transport values.
- `Cargo.toml`, `Cargo.lock`, `.planning/config.json`, CONTEXT.md, REQUIREMENTS.md, AGENTS.md — locked stack and project constraints.

### Secondary (MEDIUM confidence)
- https://github.com/nostr-protocol/nips/blob/master/01.md — normative NIP-01 message and subscription semantics.
- https://docs.rs/tokio/1.53.1/tokio/time/fn.timeout.html — timeout and cancellation behavior.
- https://docs.rs/tokio/latest/tokio/time/fn.pause.html — paused-time test behavior.
- https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html — stream termination contract.
- https://docs.rs/futures-core/latest/futures_core/stream/trait.FusedStream.html — fused termination state.
- https://github.com/OWASP/ASVS/tree/v5.0.0/5.0/en — ASVS category cross-check.

### Tertiary (LOW confidence)
- None used for implementation decisions.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — unchanged locked dependencies and versions inspected locally.
- Architecture: HIGH — based on source-of-truth operation, relay, and transport code plus locked decisions.
- Pitfalls: HIGH — derived from concrete mismatches between current code and locked Phase 3 semantics.
- External protocol/docs: MEDIUM — official NIP-01, Tokio, futures, and OWASP documentation checked through web fallback because Context7/Jina tools were unavailable to this subagent.

**Research date:** 2026-09-04
**Valid until:** 2026-10-04 for repository architecture; recheck official NIP-01 before release documentation.
