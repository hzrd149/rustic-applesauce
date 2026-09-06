# Phase 4: Pool and Multi-Relay Composition - Context

**Gathered:** 2026-09-06
**Status:** Ready for planning

<domain>
## Phase Boundary

Phase 4 delivers normalized relay identity, one-relay/one-driver reuse through a pool, and cold fixed or dynamic relay-group operation factories for subscription, finite request, and publish. Group behavior is composed from reusable stream operators so demand, membership churn, deduplication, partial outcomes, completion, cancellation, removal, and shutdown remain observable and operation-local. Only WebSocket relays ship in v0.1; stores, replaceable-event resolution, alternate transports, and higher NIPs remain outside this phase.

</domain>

<decisions>
## Implementation Decisions

### Relay Identity
- **D-01:** Expose a public immutable validated relay-identity newtype that displays and serializes as its canonical WebSocket URL. `ws://` and `wss://` are always distinct identities. — **Reversibility:** costly — this identity becomes the key used by the public pool and group APIs.
- **D-02:** Canonicalization is conservative and structural: lowercase scheme and host, remove default ports, normalize an empty path to `/`, treat root with or without a trailing slash as equivalent, and preserve meaningful non-root paths and query strings.
- **D-03:** Reject embedded credentials and fragments with typed setup errors. Preserve queries as identity-bearing data.
- **D-04:** Permit parser-level host/IP and dot-segment normalization, but preserve percent-encoding choices, query ordering, duplicate query keys, and path case. Do not guess at server-specific semantic equivalence.

### Pool Ownership and Configuration
- **D-05:** The pool is primarily a canonicalized convenience cache: one normalized identity maps to exactly one logical relay and exactly one driver, including under concurrent lookup.
- **D-06:** Make the pool generic over a homogeneous relay factory that creates matched relay/driver pairs. The pool owns the unique child drivers and exposes one explicit aggregate pool driver for the application to spawn and await. Phase 4 ships the WebSocket factory; future pool types may use other driver strategies without mixing unrelated driver types inside one pool. — **Reversibility:** costly — this sets the construction and execution boundary for custom relay implementations.
- **D-07:** Pool defaults are immutable after construction. They cover connection and close timeouts, keep-alive and construction backoff, bounded delivery capacities, operation timeouts, and retry defaults. New relays inherit them; applicable per-relay and per-operation builders override them.
- **D-08:** Removing a relay is explicit application intent to terminate it, not a cache-only eviction. Atomically remove its identity, reject new work through stale handles, terminate active operations with typed outcomes, close its socket, stop its driver, and let a later lookup construct a fresh pair.
- **D-09:** Whole-pool shutdown is an immediate, permanent, synchronous, and idempotent signal. It rejects all new lookups/work, terminates active operations with typed outcomes, closes every socket concurrently, and resolves the aggregate driver only after all child drivers finish cleanup.

### Group Composition and Merged Outcomes
- **D-10:** A relay group is a thin builder of cold operation-local dependency trees, not a stateful operation coordinator. Group convenience methods precompose public reusable stream operators that tag, map, merge, filter, accumulate, complete, and cancel child streams.
- **D-11:** Merge relay-tagged child streams in observed arrival order while preserving each child stream's internal order. Do not impose cross-relay timestamp ordering or stable member priority.
- **D-12:** Subscription and request output uses one relay-tagged mixed stream. Event, EOSE, CLOSED, timeout, transport failure, cancellation, and other protocol/terminal values retain per-relay provenance; group publish likewise emits each tagged acknowledgement, rejection, timeout, transport failure, or cancellation as it occurs and then completes normally after all children terminate. Do not manufacture an aggregate publish-summary item.
- **D-13:** Append NIP-01-aware deduplication after the tagged child streams are merged. The operator owns a configurable per-activation LRU keyed by event ID; state disappears on completion or drop, and an evicted ID may later be emitted again.
- **D-14:** The deduplication operator recognizes Nostr `Event` values in a mixed stream, emits only the first-seen copy with its first-seen relay identity, silently suppresses later copies, and passes all unknown, status, lifecycle, protocol, and terminal values through unchanged. Consumers needing duplicate telemetry can compose a tap before deduplication. — **Reversibility:** costly — selective mixed-stream behavior determines the public group item and operator contracts.

### Fixed and Dynamic Group Lifecycle
- **D-15:** Fixed-group construction and every group operation specification are inert. First polling activates exactly one child operation per unique normalized relay; dropping the group operation atomically drops the entire child tree.
- **D-16:** Dynamic membership is a cold, ref-counted, shared latest-value dependency equivalent to `shareReplay(1)`. Multiple group operations share one upstream membership subscription, and each new operation immediately observes the latest normalized set. When demand disappears, the established share/reset lifecycle applies; no membership work runs in a hidden task.
- **D-17:** Normalize each membership emission as a set. Additions start exactly one child, removals drop exactly one child, and reordered, repeated, or normalization-equivalent URLs leave unchanged children running.
- **D-18:** Normal completion of the membership stream freezes the final set and leaves its current child operations running. Membership failure emits a typed membership error, drops all current children exactly once, and terminates the group operation.
- **D-19:** Fixed empty subscription, request, and publish operations complete immediately with no items. A dynamic group stays pending while its membership source is open and empty so later additions may start.
- **D-20:** Finite requests over a dynamic group continue tracking membership until the group request completes or is dropped; additions start finite child requests, removals cancel them, and unchanged children remain intact.

### Request Completion and Timeout
- **D-21:** Provide a public generic `complete_when`-style operator. It derives a completion signal from a shared view of the same source and drops the complete upstream operation tree when the condition triggers. Relay groups provide convenience completion conditions and consumers may replace the default. — **Reversibility:** costly — this becomes a reusable public factory/operator contract.
- **D-22:** Match the Applesauce default group-request condition: after the first relay EOSE, begin a configurable grace period with a five-second default, then complete normally and drop the upstream tree. Also provide helpers such as all-current-relays-settled and composable any/all conditions.
- **D-23:** Completion conditions and whole-operation timeout are separate concerns. Because a group request is an ordinary factory-modeled stream, consumers can append the existing generic timeout operator; pool/group configuration may supply defaults while an operation overrides them.
- **D-24:** A whole-operation timeout emits one typed group-level terminal timeout outcome, drops membership and every active relay child, completes, and permanently fuses that activation. Do not emit an additional cancellation item for every child.

### Planner Discretion
- Choose the Rust representation used to recognize optional Nostr events in mixed stream items (for example enum matching or an event-extractor trait/callback), provided it preserves arrival order and passes non-events unchanged.
- Choose exact type and method names, generic/associated type bounds, synchronization primitives, and aggregate-driver internals while preserving homogeneous factory construction and explicit execution ownership.
- Choose documented nonzero default capacities for pool delivery and deduplication LRU state; all operational capacities remain configurable and invalid zero values return typed construction errors.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Product and Phase Scope
- `.planning/PROJECT.md` — Defines the client-only v0.1 boundary, demand-driven lifecycle, bounded resources, custom composition goal, and deferred layers.
- `.planning/REQUIREMENTS.md` — Defines POOL-01 through POOL-04 and GRUP-01 through GRUP-07.
- `.planning/ROADMAP.md` — Defines Phase 4's goal, dependency on Phase 3, and five success criteria.
- `.planning/phases/01-stream-contracts-and-client-surface/01-CONTEXT.md` — Locks inert factory operations, first-poll demand, typed bounded loss, explicit drivers, and atomic child cancellation.
- `.planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md` — Locks cold socket sessions, configurable share reset/keep-alive, operation-scoped reconstruction, and non-demanding observation.
- `.planning/phases/03-typed-single-relay-operations/03-CONTEXT.md` — Locks reusable factory-modeled NIP-01 operations and atomic operation-tree disposal consumed by groups.

### Existing Rust Architecture
- `.planning/codebase/ARCHITECTURE.md` — Maps stream, transport, relay, ownership, typed outcome, and bounded-delivery patterns.
- `.planning/codebase/STACK.md` — Records the Tokio, futures, URL/WebSocket, testing, and dependency foundation.
- `.planning/codebase/INTEGRATIONS.md` — Records Nostr WebSocket integration and the absence of alternate v0.1 transport/auth services.
- `src/streams/operation.rs` — Existing `OperationSpec` factory and generic timeout/retry/repeat/tap/share composition surface.
- `src/streams/share.rs` — Existing configurable bounded sharing and ref-count reset machinery for pool/group dependencies.
- `src/streams/operators.rs` — Existing reusable stream operators and the natural integration point for merge/completion/filtering composition.
- `src/relay/protocol.rs` — Existing typed single-relay factories, mixed outcomes, configuration, correlation, and shutdown behavior to compose.
- `src/transport/connection.rs` — Existing managed WebSocket relay/driver construction, configuration, observability, and deterministic shutdown behavior.

### Behavioral Reference Requested During Discussion
- `../applesauce/packages/relay/src/group.ts` — Current Applesauce dynamic cohort handling, group request default, completion helpers, per-relay outcomes, and request pipeline.
- `../applesauce/packages/relay/src/operators/complete-when.ts` — Current source-sharing completion operator used as the behavioral reference for generic `complete_when`.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `src/streams/operation.rs`: `OperationSpec` already supplies cloneable inert factories and generic timeout/retry/repeat/tap/share methods.
- `src/streams/share.rs` and `src/streams/multicast.rs`: bounded ref-counted sharing, multicast, latest-value, and replay primitives can support shared dynamic membership without hidden work.
- `src/streams/operators.rs`: `switch_map`, `tap`, `distinct_until_changed`, `combine_latest`, and other operators demonstrate the project's factory/pipeline direction.
- `src/relay/protocol.rs`: `Relay`, `RelayConfig`, tagged protocol outcomes, and typed operation factories are the direct children of pool/group composition.
- `src/transport/connection.rs`: `managed_socket`, `SocketDriver`, `ConnectionConfig`, state observation, and synchronous shutdown provide the relay/driver pair managed by a WebSocket pool factory.

### Established Patterns
- Constructors/specifications are inert; first poll activates work and dropping an outer stream disposes its complete child tree.
- Drivers are explicitly owned and awaited rather than silently detached.
- Hot fan-out is bounded, loss is typed, and lower-layer outcomes retain their concrete identity.
- Retry and repeat reconstruct atomic factory trees; public connection epochs are intentionally absent.

### Integration Points
- Add pool and group modules beneath `src/relay/` and curate their public surface through `src/relay/mod.rs` and `src/lib.rs`.
- Extend `src/streams/operators.rs` and/or `src/streams/operation.rs` with reusable selective deduplication, merge, and `complete_when` factory composition.
- Adapt `managed_socket` plus `Nip01Codec`/`Relay` construction behind the WebSocket relay factory while retaining a generic homogeneous factory boundary.
- Reuse normalized identity consistently for pool keys, group membership diffs, relay provenance, and stale-handle removal checks.

</code_context>

<specifics>
## Specific Ideas

- Preserve the original Applesauce ownership concept—pool creates relay, relay controls its connection—while representing the pollable Rust drivers through one explicit aggregate pool driver.
- Think of group behavior as RxJS-style dependency trees of pipes: group APIs are useful precompositions over ordinary reusable operators rather than privileged state machines.
- Model dynamic membership as ref-counted `shareReplay(1)` so several subscriptions and requests reuse one relay-set dependency and immediately receive its latest value.
- Model request completion after Applesauce's `completeWhen`: observe a shared view of group outcomes and tear down the same upstream tree when the selected condition fires.

</specifics>

<deferred>
## Deferred Ideas

- Implementing non-WebSocket pools or serial/custom transports is deferred; Phase 4 defines only the generic factory seam and ships the WebSocket pool.
- Filtering older superseded replaceable events is deferred to the later event-store/model milestone. Phase 4 deduplicates exact event IDs only.

</deferred>

---

*Phase: 4-Pool and Multi-Relay Composition*
*Context gathered: 2026-09-06*
