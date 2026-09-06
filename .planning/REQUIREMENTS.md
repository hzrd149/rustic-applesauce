# Requirements: Rustic Applesauce

**Defined:** 2026-08-30
**Core Value:** Rust developers can compose reliable Nostr relay operations as lazy streams whose demand, connection lifetime, reconnection, cancellation, and backpressure behavior are explicit and predictable.

## v0.1 Requirements

Requirements for the first publishable release. Each requirement maps to exactly one roadmap phase.

### Stream Foundations

- [x] **STRM-01**: A consumer can construct and clone relay operation values without opening a connection or starting background I/O
- [x] **STRM-02**: A consumer starts relay demand by polling an operation stream and releases that demand by dropping the stream
- [x] **STRM-03**: A consumer receives typed lifecycle, protocol, timeout, cancellation, lag, and saturation outcomes instead of ambiguous termination or erased errors
- [x] **STRM-04**: A slow stream consumer cannot block the shared connection indefinitely, and bounded fan-out loss is reported explicitly
- [x] **STRM-05**: A consumer can shut down drivers deterministically from connect, backoff, idle, and active-operation states

### Managed Connection

- [x] **CONN-01**: A consumer can connect to a validated `ws://` or `wss://` Nostr relay endpoint through a managed WebSocket connection
- [x] **CONN-02**: The first live demand opens the WebSocket, while dropping the final demand starts a configurable idle keep-alive period before closing it
- [x] **CONN-03**: New demand arriving during keep-alive reuses the existing WebSocket without reconnecting
- [x] **CONN-04**: Operation-scoped retry may reconstruct a failed demanded session through a passive cancellable bounded backoff gate, while idle state never initiates connection work
- [x] **CONN-05**: A terminal session atomically disposes its operation tree before resubscription, so stale commands and emissions cannot cross into the replacement tree
- [x] **CONN-06**: A consumer can observe current and changing connection status without that observation itself creating relay demand
- [x] **CONN-07**: The transport handles WebSocket ping, pong, and clean-close behavior correctly

### NIP-01 Operations

- [x] **NIP1-01**: A consumer can encode outgoing and decode incoming typed NIP-01 client/relay messages required for subscriptions, requests, and publishing
- [x] **NIP1-02**: A consumer can open a live subscription that routes matching `EVENT`, `EOSE`, `CLOSED`, and diagnostic messages to the correct operation
- [x] **NIP1-03**: Each fresh live-subscription activation sends exactly one `REQ`; transport loss emits a concrete typed terminal error and ends that activation, consumers opt into a fresh transport and operation tree through public retry or repeat composition, and relay-declared `CLOSED` completes normally without automatic retry
- [x] **NIP1-04**: A consumer can make a finite request that emits events and completes under a documented EOSE-and-timeout policy even when a relay remains silent
- [x] **NIP1-05**: A consumer can publish a prebuilt event and receive a typed `OK`, rejection, timeout, transport, or cancellation outcome correlated by event ID
- [x] **NIP1-06**: Dropping or completing a REQ-based operation sends a best-effort `CLOSE`, releases demand promptly, and prevents later emission from stale operation state
- [x] **NIP1-07**: Publish operations are never replayed ambiguously after reconnect unless an explicit future policy opts into that behavior

### Relay Pool

- [ ] **POOL-01**: A consumer can parse and normalize relay URLs into a documented stable identity before any background work starts
- [ ] **POOL-02**: Concurrent requests for equivalent normalized relay URLs return one shared logical relay backed by one managed connection
- [ ] **POOL-03**: A consumer can use pool-level defaults for connection, retry, timeout, capacity, and keep-alive behavior without losing per-operation control
- [ ] **POOL-04**: A consumer can remove relays and shut down the whole pool without leaking connections, drivers, timers, or operation demand

### Relay Groups

- [ ] **GRUP-01**: A consumer can create a fixed relay group and run subscription, finite request, and publish operations across all members
- [ ] **GRUP-02**: Group request and subscription streams merge events from available relays and emit each event ID at most once within a documented bounded deduplication scope
- [ ] **GRUP-03**: Group operations preserve relay provenance and per-relay terminal outcomes so partial availability and partial publish success remain visible
- [ ] **GRUP-04**: A finite group request completes deterministically under a documented policy without waiting forever for silent relays
- [ ] **GRUP-05**: A consumer can drive group membership from a changing relay-set stream; additions start once, removals cancel once, and unchanged relays are not restarted
- [ ] **GRUP-06**: Reordered, repeated, or normalization-equivalent relay URLs do not duplicate group operations or physical connections
- [ ] **GRUP-07**: Empty-group behavior is documented and deterministic for subscriptions, requests, and publishing

### Release Quality

- [x] **REL-01**: The compiled and public v0.1 crate contains only client stream, WebSocket transport, NIP-01 relay, pool, and group functionality
- [x] **REL-02**: Ordinary invalid configuration and setup failures return typed errors rather than panicking
- [ ] **REL-03**: Deterministic tests with fake connectors and paused time cover demand, keep-alive, reconnect, cancellation, epoch, backpressure, operation routing, deduplication, and group churn
- [ ] **REL-04**: CI verifies formatting, Clippy with warnings denied, unit and integration tests, doc tests, the declared MSRV, and current stable Rust
- [ ] **REL-05**: Public rustdoc and compiling examples explain single-relay and multi-relay usage plus demand, EOSE, retry, loss, cancellation, and shutdown semantics
- [ ] **REL-06**: Crate metadata, semantic version `0.1.0`, README, changelog, license, feature policy, and package contents are ready for crates.io publication
- [ ] **REL-07**: The packaged crate builds and tests successfully and passes `cargo publish --dry-run`

## v0.2 Requirements

Deferred to the next semantic-version milestone and intentionally absent from the v0.1 roadmap.

### Reactive Event Store

- **STORE-01**: A consumer can add verified Nostr events to a central bounded in-memory index
- **STORE-02**: A consumer can query indexed events with NIP-01 filters
- **STORE-03**: A consumer can subscribe to snapshot-plus-live filtered event streams without a race between the snapshot and future changes
- **STORE-04**: A consumer can observe reactive single-event, replaceable-event, and timeline projections
- **STORE-05**: The store handles replaceable-event winners, deletions, expiration, deduplication, and eviction through explicit policies

## Out of Scope

| Feature | Reason |
|---------|--------|
| TypeScript/RxJS API compatibility | Applesauce is a behavioral reference; v0.1 prioritizes idiomatic Rust ownership and stream semantics |
| Event store, indexes, and model projections | Deferred to v0.2 so the foundational relay streams can stabilize first |
| Relay server and admission policy | Existing server code was exploratory and will be redesigned in a later milestone |
| Unix-domain sockets, JSONL, and `nak` backends | v0.1 supports Nostr WebSocket clients only |
| NIP-42 authentication automation and key management | Signer identity, challenge, and retry policy require a dedicated future scope |
| NIP-11 discovery and relay limitation enforcement | Capability discovery is not required to prove the NIP-01 pool |
| NIP-45 COUNT and NIP-77 negentropy | Higher protocol features depend on stable base operations and, for sync, a future event store |
| Outbox routing and relay-list interpretation | These depend on higher-level Nostr data models and stable dynamic groups |
| Durable or global deduplication | Per-operation bounded deduplication is sufficient; durable identity belongs in the future store |
| Automatic signing or event key custody | v0.1 accepts prebuilt events and does not handle secrets |
| Production metrics/exporter platform | Typed status and diagnostics are sufficient for v0.1; deployment integrations remain optional later |

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|
| STRM-01 | Phase 1 | Complete |
| STRM-02 | Phase 1 | Complete |
| STRM-03 | Phase 1 | Complete |
| STRM-04 | Phase 1 | Complete |
| STRM-05 | Phase 1 | Complete |
| CONN-01 | Phase 2 | Complete |
| CONN-02 | Phase 2 | Complete |
| CONN-03 | Phase 2 | Complete |
| CONN-04 | Phase 2 | Complete |
| CONN-05 | Phase 2 | Complete |
| CONN-06 | Phase 2 | Complete |
| CONN-07 | Phase 2 | Complete |
| NIP1-01 | Phase 3 | Complete |
| NIP1-02 | Phase 3 | Complete |
| NIP1-03 | Phase 3 | Complete |
| NIP1-04 | Phase 3 | Complete |
| NIP1-05 | Phase 3 | Complete |
| NIP1-06 | Phase 3 | Complete |
| NIP1-07 | Phase 3 | Complete |
| POOL-01 | Phase 4 | Gaps Found |
| POOL-02 | Phase 4 | Gaps Found |
| POOL-03 | Phase 4 | Gaps Found |
| POOL-04 | Phase 4 | Gaps Found |
| GRUP-01 | Phase 4 | Gaps Found |
| GRUP-02 | Phase 4 | Gaps Found |
| GRUP-03 | Phase 4 | Gaps Found |
| GRUP-04 | Phase 4 | Gaps Found |
| GRUP-05 | Phase 4 | Gaps Found |
| GRUP-06 | Phase 4 | Gaps Found |
| GRUP-07 | Phase 4 | Gaps Found |
| REL-01 | Phase 1 | Complete |
| REL-02 | Phase 1 | Complete |
| REL-03 | Phase 5 | Pending |
| REL-04 | Phase 5 | Pending |
| REL-05 | Phase 5 | Pending |
| REL-06 | Phase 5 | Pending |
| REL-07 | Phase 5 | Pending |

**Coverage:**

- v0.1 requirements: 37 total
- Mapped to phases: 37
- Unmapped: 0 ✓

---
*Requirements defined: 2026-08-30*
*Last updated: 2026-08-31 after roadmap creation*
