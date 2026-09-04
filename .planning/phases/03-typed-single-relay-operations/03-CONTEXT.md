# Phase 3: Typed Single-Relay Operations - Context

**Gathered:** 2026-09-04
**Status:** Ready for planning

<domain>
## Phase Boundary

Phase 3 delivers typed NIP-01 subscription, finite-request, and publish operations against one relay. Relay operations are reusable inert factories whose subscriptions create fresh atomic Rust streams; convenience APIs compose default behavior from the same public primitives available to consumers. Relay pooling, multi-relay groups, and automatic authentication remain outside this phase.

</domain>

<decisions>
## Implementation Decisions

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

### Planner Discretion
- Choose final Rust names for the reusable factory trait, subscription/activation method, concrete request/subscription/publish factory types, and operator extension traits while keeping the factory-versus-execution distinction explicit.
- Choose the exact relay-level default request and publish timeout durations; both must remain overridable per operation.
- Define the typed error and diagnostic enum shapes while preserving the terminal/nonterminal and relay-level/operation-level boundaries above.
- Define retry eligibility configuration and attempt-count vocabulary, provided generic consumers remain free to compose retry around any compatible factory.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Product and Phase Scope
- `.planning/PROJECT.md` — Defines the client-only v0.1 scope, bounded resources, explicit lifecycle semantics, and idiomatic-Rust priority.
- `.planning/REQUIREMENTS.md` — Defines NIP1-01 through NIP1-07. NIP1-03 must be reconciled with D-06/D-09; NIP1-07 remains the safe convenience default while D-17 preserves consumer composition freedom.
- `.planning/ROADMAP.md` — Defines Phase 3's goal and success criteria. Success criterion 2's automatic epoch resubscription wording is superseded by the locked atomic-operation model.
- `.planning/phases/01-stream-contracts-and-client-surface/01-CONTEXT.md` — Locks inert specifications, single-use executions, first-poll demand, typed terminal failures, and explicit reconstruction.
- `.planning/phases/02-demand-driven-websocket-lifecycle/02-CONTEXT.md` — Locks cold finite transport sessions, retry by tree reconstruction, epoch-free downstream contracts, typed transport termination, and best-effort teardown.

### Existing Architecture
- `.planning/codebase/ARCHITECTURE.md` — Historical architecture map for typed NIP-01 routing and parent-signal preservation; verify details against the current source because Phase 1/2 refactoring followed this map.
- `.planning/codebase/STACK.md` — Records the Tokio, futures, serde, and tokio-tungstenite foundation.
- `.planning/codebase/INTEGRATIONS.md` — Records NIP-01 WebSocket integration and the absence of authentication in v0.1.
- `src/streams/operation.rs` — Already implements the selected inert cloneable `OperationSpec` to atomic non-cloneable `Operation` split.
- `src/streams/read.rs` — Defines `Source`, `BoxStream`, bounded loss, and current Observable analogy that must be aligned with the factory decision.
- `src/streams/operators.rs` — Contains the existing factory-based RxJS-style `retry` prototype and other compositional operators.
- `src/relay/protocol.rs` — Contains current NIP-01 codecs, public message types, direct stream-returning convenience operations, per-operation filtering, notices, decode errors, and cleanup logic to refactor.
- `src/transport/connection.rs` — Supplies demand leases, terminal transport signals, shared event delivery, and session teardown consumed by atomic relay attempts.

### Language and Library Contracts
- [futures-core `Stream`](https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html) — Confirms that generic streams have no clone/reset contract and terminated streams must not be repolled.
- [futures-util `StreamExt`](https://docs.rs/futures-util/latest/futures_util/stream/trait.StreamExt.html) — Documents ordinary pull-based adapters and the limited `cycle` adapter requiring a cloneable concrete stream.

No external Nostr specification was referenced during discussion; Phase 3 protocol scope is captured by the project requirements and existing codec.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `src/streams/operation.rs`: `OperationSpec` already stores a cloneable inert activator; `Operation` activates on first poll, retains a lease, is non-cloneable, and fuses after termination.
- `src/streams/operators.rs`: `retry` already accepts a factory, retains successfully emitted values, rebuilds after errors, and emits only the exhausted error.
- `src/streams/read.rs`: `Source` already opens fresh bounded views from cloneable handles; it can inform or become part of the public factory vocabulary.
- `src/relay/protocol.rs`: Typed client/relay codecs, `RelayMessage`, request-ID/event-ID filtering, best-effort `CLOSE`, and publish correlation are reusable protocol assets.

### Established Patterns
- Constructors/specifications remain inert; first poll activates one execution and demand lease.
- Atomic executions terminate with their owning transport tree, and retry/repeat reconstruct a new tree without public connection epochs.
- Shared fan-out remains bounded, while concrete lower-layer failures and decode diagnostics are preserved rather than string-erased.
- Dropping a composed outer stream disposes its complete child operation tree.

### Integration Points
- `src/relay/protocol.rs` must change `req`, `request`, and `publish` from direct boxed streams into reusable factory-returning convenience APIs composed over the public decoded relay source.
- `src/streams/operation.rs` and `src/streams/operators.rs` are the foundation for a general factory operator system; exact public traits and adapters need coherent design before protocol conveniences are finalized.
- `src/streams/read.rs` documentation currently equates a boxed single-use stream with an RxJS Observable; the selected model instead assigns the Observable analogy to reusable factories/sources.
- `src/relay/mod.rs`, `src/streams/mod.rs`, and `src/lib.rs` curate the public Phase 3 factory, typed-message, diagnostic, and convenience surface.
- Phase 4 pool and group operations will consume the same factory contracts, so the public abstraction must remain relay-count agnostic.

</code_context>

<specifics>
## Specific Ideas

- Follow the Applesauce relay package's compositional behavior: convenience methods are precomposed Observable-like factories rather than privileged monolithic operations.
- Treat the factory like an RxJS Observable and each produced Rust stream like one Observable subscription/async-generator cursor.
- Model request timeout like an RxJS `timeout()` around the complete wait for `EOSE`.
- Model retry as a factory wrapper that disposes a failed atomic attempt before subscribing to a fresh attempt.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope.

</deferred>

---

*Phase: 03-Typed Single-Relay Operations*
*Context gathered: 2026-09-04*
