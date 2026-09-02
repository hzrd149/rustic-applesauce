# Phase 2: Demand-Driven WebSocket Lifecycle - Context

**Gathered:** 2026-09-02
**Status:** Ready for planning

<domain>
## Phase Boundary

Phase 2 delivers composable WebSocket lifecycle primitives rather than a stateful reconnecting relay supervisor. A cold, finite WebSocket session connects only when subscribed, terminates on completion or error, and tears down when dropped. Generic `share`, `tap`, and socket-construction backoff composition provide demand sharing, keep-alive, non-demanding observability, and reconstruction through operation-scoped retry. NIP-01 retry eligibility and operation semantics remain Phase 3 concerns.

</domain>

<decisions>
## Implementation Decisions

### Cold Socket and Shared Demand
- **D-01:** A physical WebSocket session is a cold, finite, single-session stream. Constructing its specification is inert; subscribing/polling creates one physical connection; close, error, or drop terminates and disposes all session-scoped logic.
- **D-02:** Do not expose or require connection epochs. Retry reconstructs a fresh observable tree by resubscribing, so downstream pipes do not understand upstream connection generations. — **Reversibility:** costly — adding public epochs later would change socket, status, command, and downstream operation contracts.
- **D-03:** Expose a reusable generic equivalent of RxJS `share()` with connector selection plus independently configurable reset-on-error, reset-on-complete, and reset-on-ref-count-zero policies. — **Reversibility:** costly — this becomes a reusable public stream contract consumed by transport and later library layers.
- **D-04:** A shared upstream terminal signal is delivered to current subscribers, its shared state is discarded, and a later subscription may create a fresh upstream session.
- **D-05:** The first subscriber creates upstream demand; additional subscribers share the same session; removal of one subscriber affects only its demand; zero subscribers applies the configured reset policy.

### Keep-Alive as Share Reset
- **D-06:** Keep-alive is delayed reset-on-ref-count-zero behavior owned by `share`, not a separate lifetime-owning operator.
- **D-07:** Default keep-alive is 60 seconds. A zero duration means immediate upstream teardown and reset.
- **D-08:** New demand before the reset deadline cancels the pending reset and reuses the current physical WebSocket.
- **D-09:** A future `keep_alive(duration)` helper may exist only as ergonomic shorthand for the corresponding `share` configuration; it must not hide a detached driver or independently retain upstream ownership.

### Retry and Socket-Construction Backoff
- **D-10:** Retry is scoped to an individual relay operation and sits downstream of `share`. A socket failure terminates current subscribers; only operations configured to retry resubscribe, and overlapping renewed demand coalesces through `share`.
- **D-11:** Operation retry timing is deterministic and consumer-configurable; do not add default jitter.
- **D-12:** Provide a composable, stateful socket-construction backoff gate upstream of `share`. It remembers relevant failures and prevents construction of a new cold WebSocket until its deadline, but never initiates a retry itself.
- **D-13:** Subscribing while the gate is cooling down waits cancellably. If all waiting demand disappears, expiration of the timer must not construct a socket.
- **D-14:** Only setup failures, transport failures, and abnormal disconnects advance socket backoff. Normal completion, clean remote close, and demand-driven local teardown do not.
- **D-15:** A successful handshake does not immediately erase accumulated backoff. Reset it only after the connection remains healthy for a consumer-configurable stable interval.

### Tap-Fed Relay Observability
- **D-16:** Provide a generic Rust equivalent of RxJS `tap()`. Taps inside the observable tree publish selected transitions into relay-owned subjects atomically with the behavior being observed.
- **D-17:** Subscribing to relay-owned state or diagnostic subjects must not subscribe to the socket tree, increment socket demand, start timers, retry, or cause any other upstream side effect.
- **D-18:** Expose focused typed observables rather than one aggregate relay-state object or one universal lifecycle event stream.
- **D-19:** Connection state uses latest-value semantics: a new observer immediately receives the current state and then changes. Other relay observables choose latest, bounded transition-only, replay, or operation-scoped semantics according to the information they carry.
- **D-20:** Public connection state is structural and epoch-free. Connection, backoff, diagnostics, demand, and protocol concerns remain independently observable; exact final type names and the split of fields between connection and backoff state are planner discretion.

### WebSocket Control and Teardown
- **D-21:** Handle incoming WebSocket `PING` and `PONG` automatically at the socket layer. Do not forward control frames into relay operation streams; typed control-frame activity may be published through tap-fed diagnostics.
- **D-22:** Classify relay-initiated close by WebSocket close code. Normal closure completes the socket stream; protocol, policy, unsupported-data, and abnormal closure produce typed errors retaining the close code and reason.
- **D-23:** Demand-driven local teardown sends `CLOSE`, waits for a bounded consumer-configurable peer response timeout, and then forcibly releases the transport if necessary.
- **D-24:** Expose a composable cold duplex WebSocket primitive and typed frame/error streams. Keep Tokio connector and raw transport machinery private except for internal deterministic test support. — **Reversibility:** costly — this defines the public transport extension boundary for v0.1.

### Planner Discretion
- Choose Rust names and type shapes for share connectors, immediate/never/delayed reset policies, taps, and the socket-construction backoff gate while preserving the locked semantics.
- Choose bounded subject capacities and private synchronization primitives, with typed lag or loss wherever individual transitions matter.
- Choose the exact default connect timeout, close-handshake timeout, backoff delays, multiplier, maximum delay, and stability interval; every operational value must remain consumer-configurable.
- Decide whether control-frame diagnostics ship in Phase 2 or remain an allowed extension point, provided ping/pong behavior itself is correct and automatic.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Product and Phase Scope
- `.planning/PROJECT.md` — Defines the client-only v0.1 scope, explicit demand/lifecycle goals, bounded resources, and idiomatic-Rust priority.
- `.planning/REQUIREMENTS.md` — Defines CONN-01 through CONN-07. Planning must reconcile the existing internal-reconnect and epoch wording in CONN-04/CONN-05 with the discussion's locked resubscription-based, epoch-free design.
- `.planning/ROADMAP.md` — Defines Phase 2's goal and success criteria. Planning must reconcile the epoch wording in success criterion 3 with the locked atomic teardown-and-reconstruction model.
- `.planning/phases/01-stream-contracts-and-client-surface/01-CONTEXT.md` — Locks inert operations, first-poll demand, explicit driver ownership, bounded typed delivery, and the prior deferral of public multicast/operators until downstream proof.

### Existing Architecture
- `.planning/codebase/ARCHITECTURE.md` — Maps the prototype connection manager, stream contracts, driver ownership, and transport integration points.
- `.planning/codebase/STACK.md` — Records Tokio, futures, tokio-tungstenite, rustls, and paused-time test facilities.
- `.planning/codebase/CONVENTIONS.md` — Defines typed public errors, documentation, module boundaries, formatting, and colocated deterministic-test conventions.
- `src/streams/operators.rs` — Existing `share`, `retry`, and stream-composition prototypes to redesign around cold factories and configurable reset semantics.
- `src/streams/multicast.rs` — Existing bounded multicast, latest-value, and replay subjects that can serve connector and observability roles.
- `src/transport/connection.rs` — Existing stateful managed-connection prototype whose useful URL validation, frame adaptation, fake connectors, and paused-time tests should be separated from internal reconnect/epoch behavior.

### Behavioral Reference
- [Official RxJS `ShareConfig`](https://rxjs.dev/api/operators/ShareConfig) — Defines connector, reset-on-error, reset-on-complete, and reset-on-ref-count-zero controls, including boolean and notifier-driven delayed or conditional reset behavior.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `src/streams/multicast.rs`: `Multicast`, `Latest`, and `Replay` already model bounded transition, latest-value, and replaying subjects with atomic replay/live subscription behavior.
- `src/streams/operators.rs`: Existing `retry` already reconstructs a Rust stream through an explicit factory; existing `share` and `share_replay` establish explicit-driver precedent but need configurable ref-count/reset lifecycle.
- `src/streams/driver.rs`: Explicit `Driver` and shutdown contracts prevent shared operators from hiding detached execution.
- `src/streams/read.rs`: `Capacity`, `StreamError`, and strict-loss handling provide typed bounded-delivery vocabulary.
- `src/transport/connection.rs`: URL/config validation, `tokio-tungstenite` adaptation, fake/pending connectors, and paused-time lifecycle tests are useful implementation evidence.

### Established Patterns
- Rust streams are single-use, so repeat/retry behavior reconstructs a stream from an explicit inert factory or specification.
- Hot fan-out remains bounded and reports lag; latest-value state intentionally coalesces intermediate values.
- Constructors return inert handles or specifications and explicit drivers; no operator may hide unowned background work.
- Dropping a stream is unsubscription and cancellation, enabling atomic disposal of the old observable subtree before reconstruction.

### Integration Points
- `src/streams/operators.rs` is the likely home for public `tap`, redesigned `share`, reset policies, and retry composition.
- `src/streams/multicast.rs` supplies connector implementations and relay-owned observation subjects; Phase 2 may need to make selected types public.
- `src/transport/connection.rs` should be decomposed from a persistent reconnecting manager into a cold finite WebSocket session/factory plus composable backoff and sharing layers.
- `src/relay/protocol.rs` consumes the shared duplex socket in Phase 3 and owns operation-specific retry/resubscription policy rather than transport epochs.
- `src/streams/mod.rs`, `src/transport/mod.rs`, and `src/lib.rs` curate the new public extension boundary.

</code_context>

<specifics>
## Specific Ideas

- Follow RxJS observable-tree semantics rather than porting its API mechanically: upstream failure disposes subscriber chains, while `retry()` reconstructs them by resubscribing.
- Model demand-driven relay reuse as `cold_websocket -> backoff_gate -> share`, with operation-scoped retry downstream.
- Model the 60-second keep-alive like `share({ resetOnRefCountZero: () => timer(60_000) })`.
- Use `tap()`-style observation to pull state out of the live tree into side subjects without attaching monitoring subscribers to that tree.
- Keep state atomic and local to the operator node that needs it; downstream stages must not understand upstream retry, reconnect, or generation bookkeeping.

</specifics>

<deferred>
## Deferred Ideas

- A `keep_alive(duration)` convenience helper may be added later as shorthand over `share` reset configuration.
- Additional focused relay observables beyond Phase 2 connection/backoff/diagnostic needs should be introduced only when later protocol and pool phases prove their semantics.

</deferred>

---

*Phase: 02-Demand-Driven WebSocket Lifecycle*
*Context gathered: 2026-09-02*
