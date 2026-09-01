---
phase: 01-stream-contracts-and-client-surface
reviewed: 2026-09-01T00:00:00Z
depth: standard
files_reviewed: 16
files_reviewed_list:
  - Cargo.toml
  - README.md
  - src/demos/mod.rs
  - src/demos/relay_common.rs
  - src/demos/relay_websocket.rs
  - src/lib.rs
  - src/main.rs
  - src/relay/mod.rs
  - src/relay/protocol.rs
  - src/streams/driver.rs
  - src/streams/mod.rs
  - src/streams/multicast.rs
  - src/streams/operation.rs
  - src/streams/read.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
findings:
  critical: 2
  warning: 0
  info: 0
  total: 2
status: issues_found
---

# Phase 01: Code Review Report

**Reviewed:** 2026-09-01T00:00:00Z
**Depth:** standard
**Files Reviewed:** 16
**Status:** issues_found

## Summary

The stream primitives, WebSocket lifecycle, and typed NIP-01 client surface were reviewed at standard depth. The full formatting, test, doctest, and Clippy gates pass, but two epoch-boundary correctness defects remain: the public multiplex adapter drops the atomic open-state snapshot, and operation startup can label a send with an epoch different from the transport that actually carried it. Both can hang or duplicate live protocol operations despite the passing happy-path tests.

## Narrative Findings (AI reviewer)

## Critical Issues

### CR-01: Multiplex discards the already-open epoch snapshot

**Classification:** BLOCKER

**File:** `src/relay/protocol.rs:453`

**Issue:** `TypedRelaySocket for Multiplex<S>` overrides `relay_events()` but does not override `relay_events_with_open_epoch()`. It therefore inherits the trait default at lines 338-342, which returns `(self.relay_events(), None)` even when the wrapped `ManagedSocket` is already open. A request or publish created through the documented composition after another operation has opened the connection will subscribe successfully but will not send anything until a future `Opened` parent event. If the shared transport stays open, the operation waits forever. This breaks the same already-open behavior that the direct `Nip01Codec<ManagedSocket>` tests cover, but those tests never exercise `Multiplex`.

**Fix:** Forward the atomic method through the wrapper and map only its stream component, preserving the returned epoch:

```rust
fn relay_events_with_open_epoch(
  &self,
) -> (BoxStream<RelayEvent<Self::ParentEvent>>, Option<u64>) {
  let (events, epoch) = self.inner().relay_events_with_open_epoch();
  let events = Box::pin(events.map(|event| match event {
    RelayEvent::Message(message) => RelayEvent::Message(message),
    RelayEvent::Parent(parent) => RelayEvent::Parent(MultiplexParent::Inner(parent)),
    RelayEvent::DecodeError(error) => RelayEvent::DecodeError(error),
  }));
  (events, epoch)
}
```

Add request and publish tests that first keep the underlying managed socket open, then start the second operation through `Multiplex` and assert that it sends without reconnecting.

### CR-02: Startup records the sampled epoch rather than the epoch that carried the send

**Classification:** BLOCKER

**File:** `src/relay/protocol.rs:544`

**Issue:** For an already-open connection, request startup samples `current_epoch`, calls the epoch-agnostic `send_req`, and on success assigns the old sampled value to `opened_epoch`. `Nip01Codec::send_req` ultimately calls `ManagedSocket::send`, whose implementation at `src/transport/connection.rs:584-590` acquires a fresh lease and waits for whichever epoch is open when it runs. If the sampled epoch disconnects before this async send completes, the frame can be sent successfully on the replacement epoch while the operation records the old epoch. When the queued `Opened` event for the replacement epoch is consumed, the `epoch != opened_epoch` branch sends the same REQ a second time. The emitted first `ReqEvent::Opened` is also factually wrong about which connection carried the request. The same race exists when reacting to an `Opened` parent event because `send_req` does not bind the write to that event's epoch.

**Fix:** Make epoch-aware transports expose an epoch-bound request send (or return the actual epoch used by a successful send), and only set/yield `opened_epoch` from that acknowledged value. For the managed WebSocket path, route the encoded frame through `ConnectionLease::send(expected_epoch, frame)` so a transition returns `StaleEpoch`; then wait for/process the next `Opened` event and send exactly once there. Add a deterministic connector test that pauses between state sampling and command admission, reconnects, and asserts exactly one REQ on the new transport with the matching emitted epoch.

---

_Reviewed: 2026-09-01T00:00:00Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
