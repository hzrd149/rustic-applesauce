# Phase 2: Demand-Driven WebSocket Lifecycle - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-09-02
**Phase:** 02-Demand-Driven WebSocket Lifecycle
**Areas discussed:** Shared socket and idle keep-alive, reconnect composition, lifecycle observability, WebSocket edge behavior

---

## Shared Socket and Idle Keep-Alive

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Default idle retention | 10 seconds; 30 seconds; 60 seconds | 60 seconds |
| Zero-duration behavior | Reject zero; treat as unspecified; immediate reset | Immediate reset |
| Session identity | Public epoch; internal epoch; no epoch through atomic reconstruction | No public or downstream epoch |
| Upstream terminal reset | Permanently terminated; internal reconnect; reset after terminal delivery | Reset after terminal delivery |
| Sharing surface | Fixed WebSocket behavior; private extensible policies; public generic share configuration | Public generic share configuration |
| Keep-alive ownership | Independent lifetime-owning operator; delayed zero-demand share reset | Delayed zero-demand share reset |

**User's choice:** Use an RxJS-like public `share()` equivalent. Physical sockets are finite; retry/resubscription rebuilds the tree. Keep-alive is delayed reset on ref-count zero.

**Notes:** The user challenged the prototype's epochs and internal reconnect supervisor because they made downstream streams aware of upstream lifecycle. They emphasized stateless, atomic composition through parent subscription and teardown. Official RxJS `ShareConfig` options were investigated at the user's request and retained as a behavioral reference.

---

## Reconnect Composition

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Retry placement | Before share; after share per operation; entirely manual | After share, scoped per operation |
| Retry timing | Independent jitter; deterministic consumer configuration; shared relay retry supervisor | Deterministic consumer configuration |
| Construction restraint | Retry owns delay; stateful socket-construction gate | Stateful construction gate |
| Failures advancing backoff | Setup/transport/abnormal only; every remote close; every ending | Setup/transport/abnormal only |
| Backoff reset | Successful handshake; stable interval; first application data | Stable interval |

**User's choice:** Retry remains an operation concern. A separate stateful operator remembers socket failures and prevents premature construction without initiating a connection itself.

**Notes:** Simultaneous operation retries naturally coalesce through `share`. Waiting at the backoff gate remains demand-driven and cancellable.

---

## Lifecycle Observability

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Observability mechanism | Observe through socket subscription; query share internals; tap-fed side subjects | Tap-fed side subjects |
| Connection-state delivery | Future-only; snapshot plus transitions; latest value | Latest value |
| Public organization | Aggregate state; universal lifecycle events; focused typed observables | Focused typed observables |

**User's choice:** Add a generic `tap()` equivalent that publishes state from inside the observable tree into relay-owned subjects. Third-party observation of those subjects must not trigger connections or other side effects.

**Notes:** The initial preference for future-only status was superseded after the user developed the tap-fed model overnight. Connection state replays the latest value, while other observables may deliberately use different semantics.

---

## WebSocket Edge Behavior

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Ping/pong | Automatic and diagnostic; automatic and hidden; forwarded downstream | Automatic with optional diagnostics |
| Remote close | Classify by close code; always complete; always error | Classify by close code |
| Local teardown | Bounded close handshake; send and finish; drop transport | Bounded close handshake |
| Public transport boundary | Composable socket only; fully extensible connector stack; relay API only | Composable socket with private connector internals |

**User's choice:** The socket layer owns WebSocket protocol correctness while exposing a useful cold duplex composition primitive.

**Notes:** Normal remote close completes; non-normal close produces a typed error with code and reason. Teardown sends `CLOSE`, waits a bounded configurable duration, then forces release.

---

## Agent's Discretion

- Exact Rust type names and internal synchronization choices.
- Exact configurable timeout/backoff default values other than the locked 60-second keep-alive.
- Whether control-frame diagnostics are included immediately or preserved as an extension point.

## Deferred Ideas

- Optional `keep_alive(duration)` shorthand over `share` reset configuration.
- Additional focused relay state subjects when later phases establish their semantics.
