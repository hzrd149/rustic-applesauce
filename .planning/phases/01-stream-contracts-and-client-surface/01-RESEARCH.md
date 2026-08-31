# Phase 1: Stream Contracts and Client Surface - Research

**Researched:** 2026-08-31
**Domain:** Rust asynchronous stream contracts, demand leases, bounded fan-out, and deterministic driver ownership
**Confidence:** HIGH

<user_constraints>
## User Constraints (from CONTEXT.md)

### Locked Decisions
- **D-01:** Rename the Cargo package to `rustic-applesauce` and the Rust crate import path to `rustic_applesauce`. — **Reversibility:** costly — changing a published crate identity later would require ecosystem-wide dependency and import migration.
- **D-02:** Expose a minimal, proven public foundation under `rustic_applesauce::streams`, with only the most common types selectively re-exported at the crate root. Keep multicast implementations and RxJS-inspired pipe operators internal until downstream phases prove they belong in the stable API.
- **D-03:** Use general foundation names reusable by future Rustic Applesauce layers rather than relay-specific names.
- **D-04:** Public traits are intentional extension points and are split by capability. Retain the concise `Source` name; keep required methods minimal and stable, evolving through extension traits or default methods where possible. — **Reversibility:** costly — externally implemented public traits become compatibility contracts once v0.1 is published.
- **D-05:** Revise the prototype's generic `Sender` exposure: Phase 1's consumer-facing operation API is read-only and atomic. Generic sending or duplex behavior is a backend/transport concern for Phase 2 to expose only if backend implementers need it.
- **D-06:** An operation is a single-use Rust `Stream`, not a cloneable execution. Relay handles and request specifications may be cloned; repeating work constructs a new operation.
- **D-07:** Multiple listeners are an explicit bounded `Source`/driver composition, analogous to deliberate multicasting, rather than implicit sharing or duplicated work through `Clone`.
- **D-08:** Provide a generic demand-aware wrapper that acquires an opaque resource lease on first poll and releases it exactly once on stream completion or drop. The primitive is resource-generic; Phase 2 supplies WebSocket demand as one concrete lease.
- **D-09:** Lease-acquisition failure is emitted as a typed terminal activation outcome, after which the stream completes.
- **D-10:** A successfully activated operation is permanently fused after completion: later polls return `None` and never reacquire demand.
- **D-11:** Generic bounded delivery uses `Result<T, StreamError>`. Do not create one universal enum containing lifecycle, protocol, timeout, cancellation, and domain outcomes; each higher layer defines its own typed outcome enums.
- **D-12:** Bounded fan-out reports lag and continues from retained data by default. Provide a distinct strict adapter that terminates on lag. Latest-value observation is a separate source semantic that may coalesce intermediate states.
- **D-13:** A terminal failure is emitted exactly once and completes the operation at that operation's scope. A composing parent may convert a child terminal failure into a nonterminal typed outcome and continue other children, preserving partial-failure visibility.
- **D-14:** Primitive cancellation is drop-only: dropping an operation releases resources but emits no cancellation item because its consumer no longer exists.
- **D-15:** Invalid public bounded-capacity configuration returns a typed construction error; ordinary invalid consumer input must not panic.
- **D-16:** Dropping an individual operation cancels only that action and releases its lease.
- **D-17:** Shared-driver shutdown is immediate and permanent: reject new work, cancel active work, release leases and owned resources, discard queued work with observable failure where a consumer still exists, and resolve promptly.
- **D-18:** `shutdown()` is a synchronous, idempotent signal. The application confirms cleanup by awaiting the separately owned `Driver` future.

### the agent's Discretion
- Choose exact concrete type names beyond the locked `Source` and `Driver` vocabulary.
- Choose private channel types and internal `send` versus `try_send` behavior, provided queues remain bounded and public saturation/loss behavior stays typed.
- Decide which common stream types merit selective crate-root re-exports while keeping the public surface minimal.

### Deferred Ideas (OUT OF SCOPE)
- Decide in Phase 2 whether a public duplex or sending capability is needed for custom relay connection backends; it is intentionally absent from Phase 1's consumer-facing API.
- Public multicast/replay types and pipe operators remain deferred until a downstream phase demonstrates a stable consumer-facing need.
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| STRM-01 | A consumer can construct and clone relay operation values without opening a connection or starting background I/O | Separate cloneable specifications/handles from single-use operation streams; construction stores state only. |
| STRM-02 | A consumer starts relay demand by polling an operation stream and releases that demand by dropping the stream | Use an explicit unactivated/active/terminated wrapper state and RAII lease ownership. |
| STRM-03 | A consumer receives typed lifecycle, protocol, timeout, cancellation, lag, and saturation outcomes instead of ambiguous termination or erased errors | Keep `StreamError` delivery-only; higher layers own their outcome enums; construction and activation failures are typed. |
| STRM-04 | A slow stream consumer cannot block the shared connection indefinitely, and bounded fan-out loss is reported explicitly | Build bounded fan-out on Tokio broadcast semantics; continuing and strict adapters have distinct contracts. |
| STRM-05 | A consumer can shut down drivers deterministically from connect, backoff, idle, and active-operation states | Use synchronous out-of-band shutdown plus an awaited driver completion path; verify every state. |
| REL-01 | The compiled and public v0.1 crate contains only client stream, WebSocket transport, NIP-01 relay, pool, and group functionality | Remove store/model/server/Unix/JSONL/`nak` modules, demos, bench targets, re-exports, and exclusive dependencies as one compile-surface change. |
| REL-02 | Ordinary invalid configuration and setup failures return typed errors rather than panicking | Validate capacities before channel construction using fallible constructors or `NonZeroUsize`. |
</phase_requirements>

## Summary

Phase 1 should be planned as a contract extraction followed by a surface-pruning migration. The existing repository already demonstrates explicit drivers, bounded broadcast delivery, demand counters, and typed errors, but the generic stream module currently exports multicast implementations, RxJS-inspired operators, `Sender`, `Duplex`, and transport-oriented transforms that the locked decisions explicitly defer. The existing connection lease is also acquired eagerly at `subscribe()` rather than on the operation's first poll. [VERIFIED: src/streams/mod.rs:47-62; src/transport/connection.rs:400-411; src/transport/connection.rs:451-509]

The core new primitive needs a small explicit state machine. Before first poll it owns an acquisition mechanism but no lease; the first poll attempts activation once; successful activation owns exactly one opaque lease alongside the inner stream; completion or `Drop` releases that lease once; activation failure emits one typed terminal item; and the terminated state returns `None` forever. This is required by D-08 through D-10 and aligns with the official `Stream`/`FusedStream` model. [CITED: https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html] [CITED: https://docs.rs/futures-core/latest/futures_core/stream/trait.FusedStream.html]

The planner should split work along behavior boundaries: public facade/pruning, typed configuration and delivery errors, demand-aware operation state machine, bounded `Source` plus strict adapter, and driver shutdown contract/tests. Avoid combining this with WebSocket lifecycle or NIP-01 semantics; those are later phases and should only consume the generic contracts produced here. [VERIFIED: .planning/phases/01-stream-contracts-and-client-surface/01-CONTEXT.md:5-7]

**Primary recommendation:** Implement the generic stream foundation as a small manually polled state machine with RAII lease ownership, preserve bounded fan-out behind `Source`, and prove the public/compiled surface with compile checks before Phase 2 begins.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Single-use operation and demand lease | API / Backend | — | It is protocol-neutral library control flow, not browser or transport I/O. |
| Bounded multi-listener source | API / Backend | — | The shared driver publishes; consumers receive independent bounded views. |
| Strict-on-lag adaptation | API / Backend | — | It transforms a delivery outcome at the stream boundary. |
| Deterministic driver shutdown | API / Backend | WebSocket transport (Phase 2) | Phase 1 defines ownership/control; later drivers implement resource cleanup. |
| Crate facade and dependency pruning | API / Backend | Cargo/package boundary | `lib.rs` and `Cargo.toml` determine what compiles and what consumers can name. |

## Project Constraints (from AGENTS.md)

- Use Rust 2024 and Tokio-based asynchronous execution; retain WebSockets as the only v0.1 transport. [VERIFIED: AGENTS.md:20-21]
- Connections are demand-driven and internal queues/fan-out are bounded with observable lag/backpressure. [VERIFIED: AGENTS.md:22-23]
- Prefer idiomatic Rust over TypeScript compatibility and keep deferred experimental layers removable during v0.1. [VERIFIED: AGENTS.md:24-26]
- Use two-space `rustfmt`, run `cargo fmt --all`, and keep code warning-free under `cargo clippy --all-targets`. [VERIFIED: AGENTS.md:104-110]
- Prefer canonical subsystem paths, register root modules before using them, and keep test-only imports inside test modules. [VERIFIED: AGENTS.md:114-117]
- Return typed `Result` values, implement `Display` and `Error` for public errors, expose recoverable stream failures as items, and avoid production `unwrap`. [VERIFIED: AGENTS.md:122-128]
- Keep reusable library code free of routine console output and document every public type, field, trait, and function with Rust doc comments. [VERIFIED: AGENTS.md:132-145]
- Tests should be behavior-named and live beside implementations unless a suite becomes large. [VERIFIED: AGENTS.md:88-99]

## Standard Stack

No new package is needed. Retain and narrow the features of the existing stream stack. Versions below were resolved from the committed lockfile and confirmed against crates.io on 2026-08-31. [VERIFIED: Cargo.lock; crates.io registry]

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| Rust `std` | toolchain 1.95.0 | `Pin`, `Poll`, `Context`, RAII `Drop`, atomics, `NonZeroUsize` | Core ownership and manual polling primitives; no dependency needed. [VERIFIED: local `rustc --version`] |
| `futures-util` | 0.3.34 | `Stream`, `FusedStream`, `StreamExt`, boxed futures/streams | Already the crate's stream abstraction and current registry release. [VERIFIED: crates.io registry] |
| `tokio` | 1.53.1 | bounded `broadcast`/`mpsc`, `watch`, `Notify`, async tests | Existing runtime and current registry release. Use only required features rather than `full` if pruning permits. [VERIFIED: crates.io registry] |
| `tokio-stream` | 0.1.19 | `BroadcastStream`/`WatchStream` wrappers | Existing adapter from Tokio channels to `Stream`; current registry release. [VERIFIED: crates.io registry] |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| Rust built-in test harness | 1.95.0 toolchain | synchronous state/drop/config tests | Use for polling with a noop waker and compile-surface tests. [VERIFIED: local toolchain] |
| Tokio `test-util` | 1.53.1 | paused-time deterministic shutdown tests | Use only where timers/state transitions are involved. [VERIFIED: Cargo.toml:20-21] |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| Manual operation `Stream` state machine | `async-stream` generator | A generator obscures exact first-poll activation, terminal emission, fused behavior, and lease drop transitions; use manual polling for this contract. [ASSUMED] |
| `NonZeroUsize` in public config | fallible `Config::new(usize)` | `NonZeroUsize` makes invalid state unrepresentable; a fallible constructor is friendlier at parsing boundaries. Either is compliant, but do not pass unchecked zero to Tokio channels. [CITED: https://doc.rust-lang.org/stable/std/num/struct.NonZero.html] |
| Tokio broadcast | custom ring buffer | A custom buffer can expose exact requested capacity but adds cursor, wakeup, closure, and concurrency correctness work. Tokio already provides bounded loss reporting. [CITED: https://docs.rs/tokio/latest/tokio/sync/broadcast/] |

**Installation:** None. Phase 1 should remove dependencies used exclusively by deferred modules and should not add crates. [ASSUMED]

## Package Legitimacy Audit

No external packages are introduced. Existing core packages were nevertheless checked through the legitimacy seam. [VERIFIED: package-legitimacy seam]

| Package | Registry | Age | Downloads | Source Repo | Verdict | Disposition |
|---------|----------|-----|-----------|-------------|---------|-------------|
| `tokio` | crates.io | since 2016 | 16.5M/week | github.com/tokio-rs/tokio | OK | Existing/approved |
| `tokio-stream` | crates.io | since 2020 | 7.7M/week | github.com/tokio-rs/tokio | OK | Existing/approved |
| `futures-util` | crates.io | since 2018 | 16.2M/week | github.com/rust-lang/futures-rs | OK | Existing/approved |

**Packages removed due to [SLOP] verdict:** none
**Packages flagged as suspicious [SUS]:** none

## Architecture Patterns

### System Architecture Diagram

```text
cloneable request specification / client handle
                    |
                    | constructs (no I/O, no demand)
                    v
        single-use Operation stream
                    |
             first poll only
                    v
       acquire opaque demand lease
          / success       \ failure
         v                 v
  poll inner stream   emit activation error once
         |                 |
   item / terminal         v
         |             fused None
         v
 release lease exactly once on completion or Drop
         |
         v
     fused None forever

shared Driver --bounded publish--> internal fan-out --Source::events()--> consumer
      ^                                  |                              |
      | shutdown() out-of-band           | lag                         | strict adapter
      +---------------------------- typed StreamError             terminate on lag
```

### Recommended Project Structure

```text
src/
├── lib.rs                 # minimal crate facade and selective root re-exports
├── event.rs               # client Nostr values retained for later v0.1 layers
├── streams/
│   ├── mod.rs             # approved public vocabulary only
│   ├── read.rs            # BoxStream, Source, StreamError, strict adapter
│   ├── operation.rs       # first-poll demand activation and fused operation
│   ├── driver.rs          # Driver and shutdown/control contracts
│   └── multicast.rs       # private bounded implementation used by Source/driver
├── transport/             # client WebSocket modules retained for Phase 2 work
└── relay/                 # client protocol modules retained for Phase 3 work
```

### Pattern 1: Explicit Operation State Machine

**What:** Store activation, active, terminal-to-emit, and terminated states explicitly. Move the acquired lease into the active state; moving away from that state drops it. Mark the wrapper `#[must_use]` and implement `FusedStream` if public consumers benefit from termination inspection. [CITED: https://docs.rs/futures-core/latest/futures_core/stream/trait.FusedStream.html]

**When to use:** Every single-action operation whose first poll creates demand.

**Example:**

```rust
// Source: futures-core Stream and FusedStream contracts.
match state {
  State::Unactivated => activate_once(),
  State::Active { inner, lease } => poll_inner(inner),
  State::Terminal(error) => emit_once_then_terminate(error),
  State::Terminated => Poll::Ready(None),
}
```

The names in this pseudocode are proposed implementation names, not pre-existing API values. [ASSUMED]

### Pattern 2: Capability-Split Public Traits

**What:** Keep `Source` read-only and minimal. Do not make operations cloneable and do not expose generic sending through the consumer foundation. Use private concrete fan-out types behind a public source/driver pair. [VERIFIED: .planning/phases/01-stream-contracts-and-client-surface/01-CONTEXT.md:13-24]

**When to use:** Any shared observation feed or extension point.

The current source-of-truth public trait is exactly: `"pub trait Source: Clone + Send + Sync + 'static"`, with `"type Event: Clone + Send + 'static;"` and `"fn events(&self) -> BoxStream<Self::Event>;"`. Preserve or deliberately narrow this minimal shape. [VERIFIED: src/streams/read.rs:23-34]

### Pattern 3: Out-of-Band Shutdown, Awaited Completion

**What:** A synchronous idempotent signal flips permanent shared state and wakes the driver; the separately owned driver future performs cleanup and resolves only after queues/resources are handled. Do not enqueue the only shutdown notification into the bounded work queue. [VERIFIED: src/transport/connection.rs:444-448; src/transport/connection.rs:616-708]

**When to use:** Every future shared driver, including connect/backoff/idle/active states in Phase 2.

### Anti-Patterns to Avoid

- **Acquire demand in the constructor or `subscribe()`:** violates first-poll laziness and makes never-polled operations consume resources.
- **Derive `Clone` for an operation:** duplicates ambiguous cursor/lease state; clone specifications or handles instead.
- **Use one universal outcome enum:** mixes delivery, lifecycle, protocol, timeout, and domain scopes and prevents parent composition.
- **Map queue `Full` to `NotOpen`:** the prototype currently does this and erases saturation; expose a distinct typed category. [VERIFIED: src/transport/connection.rs:427-441]
- **Treat lag as completion in the base source:** default delivery must report lag and continue; strict termination belongs in a named adapter.
- **Put shutdown solely in bounded `mpsc`:** a saturated queue can delay or lose the shutdown signal.
- **Expose current multicast/operator experiments:** D-02 and the deferred list keep them internal.

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| Async stream protocol | bespoke callback/subscription protocol | `futures_util::Stream`/`FusedStream` | Standard polling, wakeup, pinning, and ecosystem composition. |
| Bounded multi-consumer cursor management | custom concurrent ring buffer | Tokio `broadcast` behind a private adapter | Already reports overwritten counts and resumes at retained data. [CITED: https://docs.rs/tokio/latest/tokio/sync/broadcast/] |
| Non-zero validation | unchecked integer plus `assert!` | `NonZeroUsize` or typed fallible constructor | Prevents ordinary invalid public input from panicking. [CITED: https://doc.rust-lang.org/stable/std/num/struct.NonZero.html] |
| Cancellation item after consumer drop | background notification to a vanished consumer | RAII `Drop` of operation/lease | The consumer cannot observe an item after dropping its stream; cleanup is the contract. |
| Driver cleanup confirmation | detached task and timing guess | await the owned `Driver` | Completion becomes deterministic and testable. |

**Key insight:** The difficult part is not producing items; it is making activation, exactly-once release, terminal emission, lag, and shutdown externally distinguishable and deterministic.

## Runtime State Inventory

This phase includes a crate rename and surface migration, so all five runtime-state categories were audited.

| Category | Items Found | Action Required |
|----------|-------------|-----------------|
| Stored data | None — repository search found no database key or persisted record keyed by `nostr-streams`/`nostr_streams`. | No data migration. [VERIFIED: repository `rg`] |
| Live service config | None — no CI, deployment, or external-service configuration exists in the repository. | No live-service migration identified. [VERIFIED: repository file inventory and .planning/codebase/STACK.md] |
| OS-registered state | None — no systemd, launchd, task-scheduler, or process-manager definitions exist. | No OS registration migration identified. [VERIFIED: repository `rg --files`] |
| Secrets/env vars | None — no environment-variable reads or `.env` configuration were detected. | No secret-name migration. [VERIFIED: .planning/codebase/STACK.md] |
| Build artifacts / installed packages | Cargo build artifacts encode the old target/package identity; external downstream installs cannot be enumerated from this checkout. | Run Cargo after rename to regenerate metadata/artifacts; update source imports, doctests, demos, bench names, README references, and lockfile package entry. [VERIFIED: Cargo.toml:1-6; cargo metadata] |

## Common Pitfalls

### Pitfall 1: Eager Lease Acquisition
**What goes wrong:** An operation that is constructed but never polled increments demand.
**Why it happens:** The prototype creates `ConnectionLease` inside `subscribe()`.
**How to avoid:** Store the acquisition capability until the first `poll_next`; test construct, clone specifications, and drop without polling.
**Warning signs:** Demand counter changes before a noop-waker poll. [VERIFIED: src/transport/connection.rs:400-411; src/transport/connection.rs:451-460]

### Pitfall 2: Double Activation After Terminal Polls
**What goes wrong:** A completed operation reacquires demand when polled again.
**Why it happens:** The implementation reconstructs activation from an empty option or delegates to a non-fused inner stream.
**How to avoid:** Set a permanent terminated discriminant before returning `None`; add repeated post-completion polls and an `is_terminated()` assertion.
**Warning signs:** activation count exceeds one or lease drop count exceeds one. [CITED: https://docs.rs/futures-core/latest/futures_core/stream/trait.FusedStream.html]

### Pitfall 3: Off-by-One Lease Release
**What goes wrong:** A lease leaks on activation failure, terminal error, or drop, or is released twice.
**Why it happens:** Cleanup is duplicated across branches rather than owned by state transitions.
**How to avoid:** Make the active state own the lease and use drop counters in tests for every exit path.
**Warning signs:** demand remains non-zero after operation destruction.

### Pitfall 4: Incorrect Broadcast Capacity Tests
**What goes wrong:** A test expects `channel(3)` to lag after exactly three retained messages.
**Why it happens:** Tokio rounds requested capacity to a power of two for its ring buffer.
**How to avoid:** Use power-of-two capacities for exact-count tests or assert only the documented loss/resume behavior.
**Warning signs:** version-sensitive missed-count assertions. [CITED: https://docs.rs/tokio/latest/tokio/sync/broadcast/]

### Pitfall 5: Saturation Erased as Lifecycle Failure
**What goes wrong:** Consumers cannot distinguish a full queue from a closed driver or unopened resource.
**Why it happens:** The prototype maps `TrySendError::Full` to `LeaseSendError::NotOpen`.
**How to avoid:** Preserve distinct typed saturation/closed categories at the appropriate layer.
**Warning signs:** matching `Full(_)` and returning an unrelated error. [VERIFIED: src/transport/connection.rs:427-441]

### Pitfall 6: Partial Surface Pruning
**What goes wrong:** Deferred code remains compiled through a module declaration, binary, benchmark, re-export, or dependency.
**Why it happens:** Only source files or root re-exports are removed.
**How to avoid:** Audit `lib.rs`, `main.rs`, `Cargo.toml` targets/dependencies, demos, benches, README doctests, and `cargo metadata`; use `cargo check --all-targets` as the gate.
**Warning signs:** `cargo tree` still includes `slotmap`, `lru`, `smallvec`, `tokio-util`, or process/filesystem-only code after the corresponding deferred modules are excluded. [VERIFIED: Cargo.toml:7-24]

### Pitfall 7: Shutdown Does Not Wake Every State
**What goes wrong:** The driver hangs in connect, backoff, idle, active I/O, or queue drain.
**Why it happens:** One select loop omits the cancellation notification, or cleanup awaits an unbounded operation.
**How to avoid:** Give each state an explicit shutdown branch and test driver resolution from every required state.
**Warning signs:** tests require aborting a driver task or real-time sleeps.

## Code Examples

### Continuing Lag Contract

```rust
// Source: Tokio broadcast documentation.
match receiver.recv().await {
  Ok(value) => consume(value),
  Err(RecvError::Lagged(missed)) => {
    report_loss(missed);
    // Continue: the cursor now points at the oldest retained value.
  }
  Err(RecvError::Closed) => break,
}
```

### Checked Public Capacity

```rust
// Source: Rust std::num::NonZero documentation.
let capacity = NonZeroUsize::new(raw_capacity)
  .ok_or(ConfigError::ZeroCapacity)?;
```

`ConfigError::ZeroCapacity` is a proposed higher-level value and must be finalized by the planner/executor; it is not an existing in-repo enum value. [ASSUMED]

### Deterministic Shutdown Shape

```rust
let (handle, driver) = build_driver(config)?;
let task = tokio::spawn(driver);

handle.shutdown(); // synchronous, idempotent, permanent
task.await??;      // confirms cleanup completed
```

The function/type names other than locked `Driver`/`shutdown()` vocabulary are illustrative. [ASSUMED]

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| RxJS-style clone/share operators exposed broadly | Single-cursor Rust operations plus explicit source/driver multicast | Locked for Phase 1 | Smaller stable API; execution is not duplicated implicitly. [VERIFIED: CONTEXT.md D-02, D-06, D-07] |
| Eager connection-specific lease at subscription | Generic opaque lease acquired at first poll | Locked for Phase 1 | Correct laziness and reusable demand semantics. [VERIFIED: CONTEXT.md D-08] |
| Public `Sender`/`Duplex` foundation | Read-only atomic consumer operations | Locked for Phase 1 | Transport send capability is deferred to Phase 2. [VERIFIED: CONTEXT.md D-05] |
| Panicking zero-capacity constructors | Typed fallible construction or non-zero types | Locked for Phase 1 | Ordinary invalid configuration no longer aborts the application. [VERIFIED: CONTEXT.md D-15] |

**Deprecated/outdated for the Phase 1 public facade:** `Multicast`, `Latest`, `Replay`, pipe operators, `Sender`, `Duplex`, `Multiplex`, and related transforms may remain private implementation details but must not be presented as approved stable consumer API. [VERIFIED: src/streams/mod.rs:54-62; CONTEXT.md D-02, D-05 and Deferred Ideas]

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | A manual state machine is preferable to `async-stream` for the demand wrapper. | Standard Stack | Implementation may be more verbose, but behavioral requirements remain unchanged. |
| A2 | Phase 1 should add no dependency and prune dependencies exclusive to deferred code. | Standard Stack | A retained client module might still require a dependency thought exclusive to removed code. |
| A3 | Proposed concrete state/config error names in examples. | Architecture / Code Examples | Public naming is within Codex's discretion and must be finalized before publishing. |

## Open Questions (RESOLVED)

1. **RESOLVED — How much future client code remains compiled during Phase 1?**
   - What we know: REL-01 removes server/store/model/Unix/JSONL/`nak` functionality, while WebSocket client, NIP-01 client, pool, and group are within the eventual v0.1 crate; WebSocket lifecycle and NIP-01 behavior belong to later phases.
   - Selected answer: Keep the WebSocket client connection and NIP-01 client protocol modules compiled because REL-01 names them as v0.1 surface, but expose only Phase 1-proven contracts. Remove server/store/model/Unix/JSONL/`nak` code, and require every retained module to compile against the new contracts without implementing later lifecycle/protocol features. This follows D-02 and the Phase Boundary. [VERIFIED]

2. **RESOLVED — Should public capacity fields use `NonZeroUsize` or fallible constructors?**
   - What we know: Both satisfy typed validation; `NonZeroUsize` makes zero unrepresentable, while parsing/application boundaries naturally start from `usize`.
   - Selected answer: Preserve ergonomic `usize` inputs at public setup boundaries and validate them with typed fallible constructors; store validated non-zero capacities internally where useful. Existing public `Multicast::new`, `Replay::new`, `managed_socket`, and `managed_socket_with_connector` are migrated to `Result` rather than allowed to assert. This implements D-15 and REL-02 without dictating future pool/group field shapes. [VERIFIED]

3. **RESOLVED — Which exact types are re-exported at crate root?**
   - What we know: D-02 permits selective common re-exports but requires `rustic_applesauce::streams` as the stable home.
   - Selected answer: Re-export only `Source`, `Driver`, and `StreamError` at crate root. Keep `Operation`, its cloneable specification, activation/configuration helpers, `BoxStream`, strict adapters, and scoped outcome enums under `rustic_applesauce::streams`. This is the smallest concrete facade consistent with D-02 and D-04. [VERIFIED]

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|-------------|-----------|---------|----------|
| Rust compiler | crate build | ✓ | 1.95.0 | Any compiler supporting edition 2024 and the eventual declared MSRV |
| Cargo | dependency/build/test orchestration | ✓ | 1.95.0 | — |
| crates.io/network | version verification only | ✓ during research | registry current | committed lockfile for normal local build |
| External services | none in Phase 1 | not required | — | — |

**Missing dependencies with no fallback:** none.

**Missing dependencies with fallback:** none.

## Security Domain

### Applicable ASVS Categories

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no | Phase contains no identity/authentication behavior. |
| V3 Session Management | no | Phase contains no application sessions. |
| V4 Access Control | no | Phase exposes library primitives, not authorization decisions. |
| V5 Input Validation | yes | Validate capacities and construction inputs before allocating channels; return typed errors. |
| V6 Cryptography | no | Phase contains no cryptographic operation. |

### Known Threat Patterns for Rust async stream foundations

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Unbounded queue/resource exhaustion | Denial of Service | Bounded channels, typed saturation, observable lag, and explicit capacity validation. |
| Driver cannot be stopped while queue is saturated | Denial of Service | Out-of-band permanent shutdown state plus wakeup and awaited cleanup. |
| Lease leak keeps future connections alive | Denial of Service | RAII lease ownership, exactly-once state transitions, and drop-count tests. |
| Silent data loss causes consumer state divergence | Tampering | In-band lag count by default; explicitly named strict adapter for correctness-sensitive consumers. |

This phase does not parse untrusted Nostr frames or open a network connection; those controls belong to later transport/protocol phases. [VERIFIED: CONTEXT.md Phase Boundary]

## Sources

### Primary (HIGH confidence)

- In-repo source files opened this session: `Cargo.toml`, `Cargo.lock`, `src/lib.rs`, `src/streams/*.rs`, and `src/transport/connection.rs` — current contracts, exports, demand, shutdown, tests, and resolved versions.
- Phase sources opened this session: `01-CONTEXT.md`, `REQUIREMENTS.md`, `STATE.md`, `ROADMAP.md`, and `AGENTS.md` — locked scope and project constraints.
- [Tokio broadcast module](https://docs.rs/tokio/latest/tokio/sync/broadcast/) — bounded retention, lag reporting, continuation, and closure.
- [Tokio mpsc module](https://docs.rs/tokio/latest/tokio/sync/mpsc/) and [TrySendError](https://docs.rs/tokio/latest/tokio/sync/mpsc/error/enum.TrySendError.html) — bounded backpressure, full/closed distinction, and clean shutdown.
- [futures-core FusedStream](https://docs.rs/futures-core/latest/futures_core/stream/trait.FusedStream.html) — permanent termination inspection.
- [Rust NonZero](https://doc.rust-lang.org/stable/std/num/struct.NonZero.html) — checked non-zero capacity representation.

### Secondary (MEDIUM confidence)

- [futures-core Stream](https://docs.rs/futures-core/latest/futures_core/stream/trait.Stream.html) — polling and termination contract.
- crates.io registry queries and package-legitimacy seam — current versions, origin, age, download, and repository signals.

### Tertiary (LOW confidence)

- Assumptions explicitly listed in the Assumptions Log; no web-only community recommendation was used as authority.

## Metadata

**Confidence breakdown:**
- Standard stack: HIGH — existing locked dependencies verified locally and against the current registry and official docs.
- Architecture: HIGH — derived from locked decisions and source-of-truth implementation opened this session.
- Pitfalls: HIGH — most are direct mismatches in current code or consequences documented by official Tokio/futures contracts; proposed naming remains LOW and is logged.

**Research date:** 2026-08-31
**Valid until:** 2026-09-30 (stable Rust/Tokio contract research; recheck registry versions if dependencies change)
