# Phase 1: Stream Contracts and Client Surface - Context

**Gathered:** 2026-08-31
**Status:** Ready for planning

<domain>
## Phase Boundary

Phase 1 establishes Rustic Applesauce's small, client-only stream foundation: inert single-action operation streams, generic demand leases, typed bounded-delivery failures, and explicitly owned drivers with deterministic shutdown. It also narrows the compiled public crate to the v0.1 client layers and removes deferred store, model, server, Unix, JSONL, and `nak` experiments from that surface. WebSocket lifecycle, NIP-01 operation semantics, and relay composition remain later phases.

</domain>

<decisions>
## Implementation Decisions

### Public Stream Vocabulary
- **D-01:** Rename the Cargo package to `rustic-applesauce` and the Rust crate import path to `rustic_applesauce`. — **Reversibility:** costly — changing a published crate identity later would require ecosystem-wide dependency and import migration.
- **D-02:** Expose a minimal, proven public foundation under `rustic_applesauce::streams`, with only the most common types selectively re-exported at the crate root. Keep multicast implementations and RxJS-inspired pipe operators internal until downstream phases prove they belong in the stable API.
- **D-03:** Use general foundation names reusable by future Rustic Applesauce layers rather than relay-specific names.
- **D-04:** Public traits are intentional extension points and are split by capability. Retain the concise `Source` name; keep required methods minimal and stable, evolving through extension traits or default methods where possible. — **Reversibility:** costly — externally implemented public traits become compatibility contracts once v0.1 is published.
- **D-05:** Revise the prototype's generic `Sender` exposure: Phase 1's consumer-facing operation API is read-only and atomic. Generic sending or duplex behavior is a backend/transport concern for Phase 2 to expose only if backend implementers need it.

### Operation and Demand Semantics
- **D-06:** An operation is a single-use Rust `Stream`, not a cloneable execution. Relay handles and request specifications may be cloned; repeating work constructs a new operation.
- **D-07:** Multiple listeners are an explicit bounded `Source`/driver composition, analogous to deliberate multicasting, rather than implicit sharing or duplicated work through `Clone`.
- **D-08:** Provide a generic demand-aware wrapper that acquires an opaque resource lease on first poll and releases it exactly once on stream completion or drop. The primitive is resource-generic; Phase 2 supplies WebSocket demand as one concrete lease.
- **D-09:** Lease-acquisition failure is emitted as a typed terminal activation outcome, after which the stream completes.
- **D-10:** A successfully activated operation is permanently fused after completion: later polls return `None` and never reacquire demand.

### Outcomes and Completion
- **D-11:** Generic bounded delivery uses `Result<T, StreamError>`. Do not create one universal enum containing lifecycle, protocol, timeout, cancellation, and domain outcomes; each higher layer defines its own typed outcome enums.
- **D-12:** Bounded fan-out reports lag and continues from retained data by default. Provide a distinct strict adapter that terminates on lag. Latest-value observation is a separate source semantic that may coalesce intermediate states.
- **D-13:** A terminal failure is emitted exactly once and completes the operation at that operation's scope. A composing parent may convert a child terminal failure into a nonterminal typed outcome and continue other children, preserving partial-failure visibility.
- **D-14:** Primitive cancellation is drop-only: dropping an operation releases resources but emits no cancellation item because its consumer no longer exists.

### Bounded Delivery and Shutdown
- **D-15:** Invalid public bounded-capacity configuration returns a typed construction error; ordinary invalid consumer input must not panic.
- **D-16:** Dropping an individual operation cancels only that action and releases its lease.
- **D-17:** Shared-driver shutdown is immediate and permanent: reject new work, cancel active work, release leases and owned resources, discard queued work with observable failure where a consumer still exists, and resolve promptly.
- **D-18:** `shutdown()` is a synchronous, idempotent signal. The application confirms cleanup by awaiting the separately owned `Driver` future.

### Codex's Discretion
- Choose exact concrete type names beyond the locked `Source` and `Driver` vocabulary.
- Choose private channel types and internal `send` versus `try_send` behavior, provided queues remain bounded and public saturation/loss behavior stays typed.
- Decide which common stream types merit selective crate-root re-exports while keeping the public surface minimal.

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Product and Phase Scope
- `.planning/PROJECT.md` — Defines the v0.1 client-only scope, core value, demand-driven lifecycle constraint, and deferred experimental layers.
- `.planning/REQUIREMENTS.md` — Defines STRM-01 through STRM-05 and REL-01/REL-02, including typed loss, bounded fan-out, and deterministic shutdown requirements.
- `.planning/ROADMAP.md` — Defines Phase 1's fixed goal, success criteria, and boundary from later WebSocket, protocol, and pool phases.

### Existing Architecture
- `.planning/codebase/ARCHITECTURE.md` — Maps the existing stream contracts, explicit driver/handle pattern, bounded channels, and crate-root registration issue.
- `.planning/codebase/STACK.md` — Records the Tokio/futures stack and existing dependencies relevant to stream primitives.
- `.planning/codebase/CONVENTIONS.md` — Defines public documentation, typed error, naming, module, formatting, and test conventions.

No external specifications were referenced during discussion.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `src/streams/read.rs`: Existing `BoxStream<T>`, `Source`, and `StreamError::Lagged` establish useful generic read-side vocabulary.
- `src/streams/driver.rs`: Existing explicit `Driver`/`DriverError` ownership pattern is the basis for deterministic driver completion.
- `src/streams/multicast.rs`: Existing bounded multicast, latest-value, and replay experiments demonstrate continuing lag reports and distinct latest-value semantics; keep implementations private unless later use proves a stable public need.
- `src/streams/operators.rs`: Existing sharing and RxJS-inspired operators are implementation references, not an approved v0.1 public surface.
- `src/transport/connection.rs`: Existing demand leases, shutdown paths, bounded channels, and paused-time tests provide behavioral evidence for the generic contracts.

### Established Patterns
- Constructors return inert handles plus separately polled driver futures; work does not begin merely because a value was constructed.
- Bounded hot fan-out reports lag in-band rather than stalling shared work or silently losing data.
- Lower layers preserve concrete typed signals for higher layers instead of collapsing all failures into strings or ambiguous completion.
- Tests live near implementations and use Tokio paused time for lifecycle behavior.

### Integration Points
- `src/lib.rs` must register the `streams` module, rename the public crate identity, and expose only the approved v0.1 facade.
- `Cargo.toml` must adopt the `rustic-applesauce` package identity and shed dependencies used only by deferred layers when those layers are removed.
- Phase 2 will consume the generic demand wrapper, `Source`, driver, shutdown, and delivery-error contracts for managed WebSocket lifecycle.
- Later relay group composition will map child-terminal failures into nonterminal parent outcomes without changing the primitive error model.

</code_context>

<specifics>
## Specific Ideas

- Model operation streams after Rust and JavaScript async-generator single-cursor semantics rather than RxJS cold-observable resubscription semantics.
- Preserve RxJS's useful explicit-multicast idea through a distinct bounded `Source`/driver composition instead of making operations cloneable.
- Treat latest state, lossy-but-reported fan-out, and strict correctness-sensitive consumption as distinct delivery semantics.

</specifics>

<deferred>
## Deferred Ideas

- Decide in Phase 2 whether a public duplex or sending capability is needed for custom relay connection backends; it is intentionally absent from Phase 1's consumer-facing API.
- Public multicast/replay types and pipe operators remain deferred until a downstream phase demonstrates a stable consumer-facing need.

</deferred>

---

*Phase: 1-Stream Contracts and Client Surface*
*Context gathered: 2026-08-31*
