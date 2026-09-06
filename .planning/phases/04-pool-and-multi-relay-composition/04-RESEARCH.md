# Phase 4: Pool and Multi-Relay Composition - Research

**Researched:** 2026-09-06
**Domain:** Rust/Tokio relay identity, explicit-driver pooling, and cold multi-stream composition
**Confidence:** MEDIUM — high confidence in the existing implementation surface and locked product contract; official ecosystem documentation was consulted directly after Context7 was unavailable in this agent runtime.

<user_constraints>
## User Constraints (from CONTEXT.md)

<!-- DATA_F4A91C2D_START -->
### Locked Decisions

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

### the agent's Discretion
- Choose the Rust representation used to recognize optional Nostr events in mixed stream items (for example enum matching or an event-extractor trait/callback), provided it preserves arrival order and passes non-events unchanged.
- Choose exact type and method names, generic/associated type bounds, synchronization primitives, and aggregate-driver internals while preserving homogeneous factory construction and explicit execution ownership.
- Choose documented nonzero default capacities for pool delivery and deduplication LRU state; all operational capacities remain configurable and invalid zero values return typed construction errors.

### Deferred Ideas (OUT OF SCOPE)

- Implementing non-WebSocket pools or serial/custom transports is deferred; Phase 4 defines only the generic factory seam and ships the WebSocket pool.
- Filtering older superseded replaceable events is deferred to the later event-store/model milestone. Phase 4 deduplicates exact event IDs only.
<!-- DATA_F4A91C2D_END -->
</user_constraints>

<phase_requirements>
## Phase Requirements

| ID | Description | Research Support |
|----|-------------|------------------|
| POOL-01 | Parse and normalize a stable relay identity before background work. | Add the fallible identity boundary before the pool factory; table-test every locked equivalence/rejection rule. |
| POOL-02 | Concurrent equivalent lookups share one logical relay/managed connection. | Linearize get-or-create by identity and register exactly one matched relay/driver pair. |
| POOL-03 | Pool defaults retain per-operation control. | Compose immutable pool defaults into `ConnectionConfig` and `RelayConfig`; expose builders that derive per-relay/per-operation overrides. |
| POOL-04 | Removal and shutdown do not leak resources. | Generation-check handles; synchronous stop signal; aggregate driver awaits child cleanup. |
| GRUP-01 | Fixed group runs subscribe/request/publish across members. | Build one cold tagged child per unique identity and merge through a reusable operator. |
| GRUP-02 | Deduplicate event IDs within bounded documented scope. | Use an activation-local bounded LRU after the tagged merge. |
| GRUP-03 | Preserve relay provenance and terminal outcomes. | Tag every child item before map/merge/filter; only dedup recognized event values. |
| GRUP-04 | Finite request completes deterministically. | Add generic `complete_when`; group default is first EOSE plus grace, while timeout stays a separate wrapper. |
| GRUP-05 | Dynamic membership starts/cancels exactly once. | Ref-count/replay the membership source, normalize each set, then diff active children by identity. |
| GRUP-06 | Equivalent/reordered URL inputs do not duplicate work. | Use `RelayIdentity` as the sole pool key and group-diff key. |
| GRUP-07 | Empty groups are deterministic. | Fixed empty factories return `None` immediately; dynamic empty groups stay pending until membership terminal/addition. |
</phase_requirements>

## Project Constraints (from AGENTS.md)

- Use Rust edition 2024 and Tokio; ship only Nostr WebSocket transport in v0.1. [VERIFIED: AGENTS.md; Cargo.toml:1-18]
- Keep connections demand-driven, internal fan-out/queues bounded, and lag/backpressure observable. [VERIFIED: AGENTS.md]
- Prefer idiomatic Rust over TypeScript compatibility; Applesauce is behavioral reference only. [VERIFIED: AGENTS.md]
- Keep reusable-library modules free of routine console output; report state and failures as typed results or stream values. [VERIFIED: AGENTS.md]
- Keep tests colocated by default, name behavior statements, use `#[tokio::test]` for async behavior, document every public item, and document concurrency/lifecycle invariants at their enforcement point. [VERIFIED: AGENTS.md]
- Use `snake_case` modules and canonical `crate::streams`, `crate::transport`, and `crate::relay` paths; format with two-space rustfmt; run `cargo fmt --all` and warning-free `cargo clippy --all-targets` without broad undocumented allows. [VERIFIED: AGENTS.md; rustfmt.toml:1-2]
- This artifact is produced under the invoked GSD planning workflow; implementation edits belong to `/gsd-execute-phase`. [VERIFIED: AGENTS.md]

## Summary

Phase 4 should add a small relay-layer identity/pool boundary and a stream-layer composition kernel, rather than introducing a second connection supervisor or a group actor. `OperationSpec` already has the needed factory/execution distinction: its source declares `pub struct OperationSpec<T, E, L>`, and construction of a fresh execution is `pub fn activate(&self) -> Operation<T, E, L>`. [VERIFIED: src/streams/operation.rs:13-20,33-35,45-65] Each current typed relay operation already emits structured success/error values and releases protocol state by dropping its execution; group code should own and drop those child executions structurally. [VERIFIED: src/relay/protocol.rs:378-477,978-1079,1173-1263]

Use a validated `RelayIdentity` as the only identity/key type from URL parsing through the pool map, membership-set normalization, stale-handle checks, and provenance tags. Add `url` for structural validation and parsed authority components, but do not use its whole-URL serialization as the identity contract. The resolved formatter rebuilds the canonical URL from the parsed lower-case scheme/host and non-default port, plus raw input path/query components; it normalizes only literal `.`/`..` path segments and an empty root while preserving every surviving segment's percent-encoding spelling and case and preserving the query byte-for-byte. Exact regression tests for D-01 through D-04 are the executable contract. [CITED: https://docs.rs/url/latest/url/struct.Url.html] [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

Make a pool factory construct homogeneous `(relay, driver)` pairs and make the pool aggregate driver the sole owner/awaiter of child drivers. Group APIs then create only cold, operation-local dependency trees: tag each child before merging, deduplicate only `Event` payloads after the merge, and leave all typed status/error/cancellation values intact. `futures_util::stream::select_all` yields items as underlying children become ready and accepts dynamically inserted streams, so it fits arrival-order merging without timestamp ordering. [CITED: https://docs.rs/futures-util/latest/futures_util/stream/fn.select_all.html]

**Primary recommendation:** Plan three dependency-ordered slices: identity plus generic pool/aggregate-driver ownership; reusable stream operators (`complete_when`, tagged dynamic merge, selective LRU dedup, ref-counted replay-one); then fixed/dynamic relay group convenience factories with deterministic churn and timeout tests.

## Architectural Responsibility Map

| Capability | Primary Tier | Secondary Tier | Rationale |
|------------|-------------|----------------|-----------|
| Relay URL validation/canonical identity | API / backend library | — | Identity is a public value and has no I/O side effect. [CITED: https://docs.rs/url/latest/url/struct.Url.html] |
| One-relay/one-driver ownership | API / backend relay pool | Transport | Pool owns relay/driver pair identity; managed WebSocket remains the physical connection implementation. [VERIFIED: src/transport/connection.rs:864-972] |
| Connection lifetime/backoff/close | Transport | Stream sharing | Existing managed socket owns demand, timeout, backoff, and permanent shutdown. [VERIFIED: src/transport/connection.rs:381-458,654-707] |
| Tagged child merge/dedup/completion | Stream foundation | Relay group | These are reusable transformations over cold `OperationSpec` executions, not relay-specific coordination. [VERIFIED: src/streams/operation.rs:67-125; src/streams/operators.rs:26-202]
| Membership replay and diff | Stream foundation | Relay group | Replay/ref-count lifecycle belongs below the group; group owns only normalized-member-to-child mapping. [VERIFIED: src/streams/share.rs:140-211,305-468; src/streams/multicast.rs:150-224]
| NIP-01 operation/provenance outcome | Relay protocol/group | Transport | Relay supplies typed events/errors; group wraps the relay identity around every child item. [VERIFIED: src/relay/protocol.rs:378-477,887-1263]

## Standard Stack

### Core

| Library | Version | Purpose | Why Standard |
|---------|---------|---------|--------------|
| `url` | 2.5.8 (observed 2026-09-06) | Parse and structurally validate WebSocket relay URLs; inspect canonical components. | Official Rust URL implementation; registry reports version 2.5.8 and the official API covers parse/host/default-port/path/query/fragment/credentials access. [VERIFIED: crates.io registry + docs.rs] |
| `lru` | 0.18.4 (observed 2026-09-06) | Bounded per-activation exact-event-ID suppression. | `LruCache::new(NonZeroUsize)` is explicitly bounded; do not use its unbounded constructor. [VERIFIED: crates.io registry + docs.rs] |
| `futures-util` | 0.3.34 (locked) | Existing `Stream`, `StreamExt`, boxed streams, plus `SelectAll` merge. | Already a direct dependency and its official `select_all` supports readiness-order merging/dynamic insertion. [VERIFIED: Cargo.lock:150-159] [CITED: https://docs.rs/futures-util/latest/futures_util/stream/fn.select_all.html] |
| Tokio | 1.53.1 (locked) | Timers, cancellation-aware selection, bounded channels, paused-clock tests. | Existing runtime and test foundation. [VERIFIED: Cargo.lock:550-559] [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html] |

### Supporting

| Library | Version | Purpose | When to Use |
|---------|---------|-------------|-------------|
| `async-stream` | 0.3.6 (locked) | Local state-machine streams for the group activation kernel. | Keep child ownership in an outer async stream so drop tears down membership, timers, and all active children. [VERIFIED: Cargo.lock:5-12; src/relay/protocol.rs:10-17] |
| Existing `Shared`/`Replay` | in crate | Bounded sharing, reset lifecycle, replay buffer. | Extend/combine these primitives for ref-counted replay-one membership; do not use standalone `share_replay`, which requires a separately run driver. [VERIFIED: src/streams/share.rs:140-211,305-468; src/streams/operators.rs:481-521; src/streams/multicast.rs:150-224] |

### Alternatives Considered

| Instead of | Could Use | Tradeoff |
|------------|-----------|----------|
| `url` structural parser | String splitting or regex | Rejected: credentials, IPv6, IDNA, default-port, dot-segment, and fragment edge cases become a security/correctness burden. [CITED: https://docs.rs/url/latest/url/struct.Url.html] |
| `lru::LruCache` | Hand-maintained `HashSet` + `VecDeque` cache | Rejected: it recreates bounded eviction/recency behavior that the vetted crate supplies. [CITED: https://docs.rs/lru/latest/lru/struct.LruCache.html] |
| Operation-local stream tree | Long-lived group actor/task | Rejected by D-10/D-15/D-16: would hide work and weaken structural drop cancellation. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |

**Installation:**

```bash
cargo add url@2.5.8 lru@0.18.4
```

**Version verification:** `cargo info url` reported 2.5.8 and `cargo info lru` reported 0.18.4 on 2026-09-06; both packages were also checked against their official docs and the package-legitimacy gate. [VERIFIED: crates.io registry + docs.rs]

## Package Legitimacy Audit

| Package | Registry | Age | Downloads | Source Repo | Verdict | Disposition |
|---------|----------|-----|-----------|-------------|---------|-------------|
| `url` | crates.io | published 2014-11-14 | 13,986,071 weekly | github.com/servo/rust-url | OK | Approved — official docs checked. [VERIFIED: package-legitimacy + docs.rs] |
| `lru` | crates.io | published 2016-12-31 | 6,632,594 weekly | github.com/jeromefroe/lru-rs | OK | Approved — official docs checked. [VERIFIED: package-legitimacy + docs.rs] |

**Packages removed due to [SLOP] verdict:** none.

**Packages flagged as suspicious [SUS]:** none.

## Architecture Patterns

### System Architecture Diagram

```text
URL input
  | parse + validate + canonicalize (no I/O)
  v
RelayIdentity ----------------------------------------------+
  |                                                         |
  v                                                         v
Pool get-or-create (one locked entry / identity)      group membership emission
  | creates exactly one matched relay + child driver         | normalize to Identity set
  v                                                          v
Pooled relay handle + aggregate pool driver              identity diff
  |                                                        /      \
  | stale generation / removal / shutdown             add child   drop child
  v                                                      |             |
single-relay cold factory ------------------------------+-------------+
  | first poll creates one child operation per member
  v
tag { RelayIdentity, typed result } -> readiness-order merge -> selective Event-ID LRU
  |                                            |                       |
  |                                            |                       +-- only Event duplicates suppressed
  |                                            +-- status/errors/cancellation unchanged
  v
group consumer: provenance-rich values; normal completion after children settle
```

### Recommended Project Structure

```text
src/
├── streams/
│   ├── share.rs          # extend with ref-counted replay-one generation behavior
│   └── operators.rs      # complete_when, tagged merge, selective LRU dedup
├── relay/
│   ├── identity.rs       # validated canonical RelayIdentity and typed setup errors
│   ├── pool.rs           # generic factory, entry generation, aggregate driver
│   ├── group.rs          # fixed/dynamic cold group factories and tagged group values
│   ├── mod.rs            # curated public exports
│   └── protocol.rs       # unchanged single-relay child operation source
└── lib.rs                # only intentional primary re-exports
```

The file names are planner discretion; the dependency direction is not: stream primitives stay below relay composition, while the pool wraps the completed single-relay protocol surface. [VERIFIED: src/lib.rs:1-19; src/streams/mod.rs:1-74; src/relay/mod.rs:58-66]

### Pattern 1: Identity Is the Single Key

**What:** Construct the public immutable identity before factory construction. It must own the canonical URL string and derive/hash/equality from that single string; all maps, membership diffs, handle generation checks, and provenance use that same value. URL parse failures, wrong schemes, credentials, fragments, missing host, and invalid capacity inputs return typed construction errors before a driver or operation exists. [CITED: https://docs.rs/url/latest/url/struct.Url.html] [VERIFIED: src/transport/connection.rs:109-132,414-458,879-972]

**Planning rule:** Write the canonicalization matrix first. Parse once with `url::Url` to validate an absolute `ws`/`wss` URL and obtain its normalized scheme/host/IP plus explicit port; reject credentials/fragments through parsed accessors. Separately slice the original authority/path/query boundary, normalize literal dot segments without decoding or rewriting surviving path segments, preserve the original query substring exactly, remove only the scheme's default port, and emit `/` for an empty root. The table must prove case normalization, default-port removal, root equivalence, `ws`/`wss` distinction, non-root/query preservation, host/IP/literal-dot normalization, credentials/fragment rejection, duplicate query retention, and percent-encoding-case preservation. Do not delegate final identity formatting to `Url::as_str()`. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

### Pattern 2: Linearized Pair Construction and Explicit Aggregate Ownership

**What:** Hold one authoritative pool state map keyed by `RelayIdentity`, with an entry generation/tombstone. The successful get-or-create transition registers the only matched relay/driver pair; every handle validates its identity/generation before admitting new work. Removal marks the entry stale before it signals the relay shutdown, and the aggregate driver awaits the unique child driver's cleanup. This retains the existing explicit driver model, whose source declares `pub struct SocketDriver` and returns `Result<(ManagedSocket, SocketDriver), ManagedSocketSetupError>` from the constructor. [VERIFIED: src/transport/connection.rs:864-972]

**Resolved admission mechanism:** Shared `PoolState` contains both the identity lookup map and a generation-keyed driver registry. Each registered entry contains the relay generation and `Option<Driver>` until the aggregate driver takes ownership. Lookup constructs the inert pair and installs the same entry in both indexes during one mutex-linearized absent-to-entry transition, then calls `Notify::notify_one` after releasing the lock. Removing an identity deletes only its lookup-map binding and marks/signals that entry; its registry record remains until `PoolDriver` takes and joins the child, so remove-before-first-driver-poll cannot lose ownership. `PoolDriver` registers `notified()` before each synchronous re-check, takes every registry `Option<Driver>` into its local `FuturesUnordered<TaggedDriver>`, removes registry records only after the tagged child finishes, and selects only between owned child completion, notification, and permanent shutdown. Removal/shutdown and admission linearize through the same state lock; shutdown rejects later inserts, drains all drivers admitted before the shutdown transition, signals their relay handles outside the lock, and resolves only when both the registry and local driver set are empty. This adds no detached task or message backlog: registry records correspond exactly to admitted child drivers not yet joined. [CITED: https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html] [CITED: https://docs.rs/futures-util/latest/futures_util/stream/struct.FuturesUnordered.html]

**When to use:** Every pool lookup, removal, and whole-pool shutdown. Never await, poll a driver, or signal network shutdown while the pool state lock is held. [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html]

### Pattern 3: Dynamic Group as a Diffing Outer Stream

**What:** One group activation owns the membership view, a map of current identity-to-child operation, completion-condition state, and the merged child collection. On each membership value, normalize to an identity set, drop only removed children, create only additions, and retain unchanged children. On membership completion, stop polling membership but retain children; on membership error, emit the one typed membership outcome then drop all children exactly once. This is the Rust equivalent of the behavioral reference's dynamic cohort map, but it must use structural stream ownership rather than RxJS subscriptions. [VERIFIED: ../applesauce/packages/relay/src/group.ts:212-317] [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

**When to use:** Dynamic subscribe, request, and publish. For a fixed group, reuse the same child builder but omit membership polling and complete empty operations immediately. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

### Pattern 4: Share One Source with Its Completion Observer

**What:** `complete_when` must make one shared activation available both to downstream values and to a completion-condition branch; when the condition triggers, it drops the shared upstream tree. The behavioral reference uses a shared source, takes the first completion signal, and ends the same source; it must not start a second group request merely to observe EOSE. [VERIFIED: ../applesauce/packages/relay/src/operators/complete-when.ts:1-20]

**When to use:** Group finite request default (first EOSE then grace), all-current-relays-settled, and composable any/all conditions. Compose whole-operation timeout outside this operator so timeout emits one group-level terminal outcome and does not manufacture child cancellations. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

### Pattern 5: Tag, Then Merge, Then Selectively Deduplicate

**What:** Convert every child `Result<T, E>` item to a group-tagged mixed item before merge. Merge by readiness and preserve each stream's internal sequence. Then pass only recognized NIP-01 event payloads through the per-activation LRU; pass EOSE, CLOSED, acknowledgements, transport/cancellation/timeout errors, and future unknown items unchanged. NIP-01 defines event IDs as lowercase hexadecimal SHA-256 identifiers, making exact ID equality the required Phase 4 key. [CITED: https://github.com/nostr-protocol/nips/blob/master/01.md] [CITED: https://docs.rs/futures-util/latest/futures_util/stream/fn.select_all.html] [CITED: https://docs.rs/lru/latest/lru/struct.LruCache.html]

### Anti-Patterns to Avoid

- **A group coordinator task detached from the returned operation:** violates D-10/D-15/D-16 and makes demand/drop cancellation unobservable. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]
- **Using raw URL strings anywhere after the input boundary:** creates different pool keys and churn behavior for normalization-equivalent input. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]
- **Merging untagged event-only streams:** erases partial terminal/publish outcomes required by GRUP-03. [VERIFIED: .planning/REQUIREMENTS.md:47-53; .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]
- **Deduplicating before relay tagging or by timestamp/replaceable key:** loses first-seen provenance and exceeds Phase 4 exact-ID scope. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]
- **Treating membership completion as group completion:** D-18 freezes the final membership set while active children continue. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

## Don't Hand-Roll

| Problem | Don't Build | Use Instead | Why |
|---------|-------------|-------------|-----|
| URL parser/canonical component access | ad hoc split/regex parser | `url::Url` plus Phase-4 canonicalization table | Parser handles absolute URL structure, host/IP, default ports, credentials, fragment, and percent-encoded components. [CITED: https://docs.rs/url/latest/url/struct.Url.html] |
| Bounded LRU | custom map/list eviction | `lru::LruCache` with `NonZeroUsize` capacity | The library supplies bounded retention and recency/eviction behavior. [CITED: https://docs.rs/lru/latest/lru/struct.LruCache.html] |
| Existing one-child factory lifecycle | another observable/future abstraction | `OperationSpec` + `Operation` | Existing factory has first-poll activation and drop-held leases. [VERIFIED: src/streams/operation.rs:16-20,45-65,128-190] |
| Pool-wide driver stop signal | bounded command shutdown queue | existing `Shutdown` pattern | Shutdown is synchronous/idempotent and driver resolution confirms cleanup. [VERIFIED: src/streams/driver.rs:41-115] |
| Arrival-order multi-stream selection | timestamp sorting/priority queue | `futures_util::stream::SelectAll` | It emits when individual children become ready and accepts new streams. [CITED: https://docs.rs/futures-util/latest/futures_util/stream/fn.select_all.html] |

**Key insight:** The only new custom logic should be product semantics—canonical identity formatting, pool entry/generation state, membership diffing, and selective event extraction—not generic parsing, LRU, driver ownership, or cold-operation lifecycle.

## Common Pitfalls

### Pitfall 1: A parser serialization silently exceeds the identity contract

**What goes wrong:** A convenient `Url::as_str()` formatter changes percent-encoding, query form, or a non-root path in ways D-04 forbids, causing unexpected pool coalescing or split identities.

**How to avoid:** Table-test the exact canonical display string and equality/hash for every D-01–D-04 case before wiring the pool. Only apply transformations the locked contract enumerates. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

### Pitfall 2: Duplicate construction under concurrent lookup

**What goes wrong:** Two callers both observe absence, each creates a relay/driver, and one is later discarded; the discarded driver leaks or one identity drives two connections.

**How to avoid:** Make absence-to-entry installation one linearized state transition and test a barrier-raced pair of lookups for one factory invocation/one child driver. Keep factory construction inert and never await under the lock. [VERIFIED: src/streams/share.rs:244-302,480-500] [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html]

### Pitfall 3: A stale removed handle admits work

**What goes wrong:** Removal deletes only the cache key; clones of its former relay handle continue starting protocol work against a driver that is shutting down or has been replaced.

**How to avoid:** Store/check an entry generation or explicit stopped token at every public pooled-handle operation boundary. Mark stale before cancellation, then test removal while a child is active and fresh lookup after removal. [VERIFIED: src/streams/driver.rs:41-109; src/transport/connection.rs:702-706]

### Pitfall 4: Dynamic membership restarts unchanged children

**What goes wrong:** Array order/repetition changes cause a wholesale `switch_map`, resending REQs and releasing healthy demand.

**How to avoid:** Normalize every emission to `Map<RelayIdentity, Member>` and apply a set diff. Additions alone construct; removals alone drop; identity-equivalent reorder/repeat does nothing. [VERIFIED: ../applesauce/packages/relay/src/group.ts:261-305] [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

### Pitfall 5: Two subscriptions in `complete_when`

**What goes wrong:** Completion observation activates a duplicate group operation or races event values; cancellation drops only one tree.

**How to avoid:** Create one bounded/ref-counted shared execution inside each outer activation, feed both branches from it, and drop that owner when the first completion signal arrives. [VERIFIED: ../applesauce/packages/relay/src/operators/complete-when.ts:8-19] [VERIFIED: src/streams/share.rs:153-211,350-468]

### Pitfall 6: Lost progress in a `select!` loop

**What goes wrong:** The loop recreates a cancellation-unsafe lock/notification future after a competing branch wins, losing a wakeup or fairness position.

**How to avoid:** Keep state in synchronous `Mutex`-guarded maps without awaiting while locked; use `select!` only over owned child streams/timers/driver signals and re-check state after notification. Tokio explicitly identifies `Notify::notified` and async mutex lock as cancellation-sensitive in looped selection. [CITED: https://docs.rs/tokio/latest/tokio/macro.select.html]

## Code Examples

Verified existing patterns to preserve:

### First-poll factory activation

> `pub fn activate(&self) -> Operation<T, E, L>`
>
> `state: OperationState::Unactivated(Some(Arc::clone(&self.activator)))`

[VERIFIED: src/streams/operation.rs:60-65]

```rust
let operation = spec.activate();
// First polling, rather than construction/cloning, invokes the factory.
```

Use this exact boundary for every fixed or dynamic group convenience method. [VERIFIED: src/streams/operation.rs:16-20,45-65]

### Typed child completion remains a value/error, not a hidden log

> `pub enum RequestEvent { Event(Event), Eose, Closed { message: String }, }`
>
> `pub enum RelayOperationError<P> { InvalidInput(Nip01EncodeError), Admission(SendError), CapabilityMissing(RelayCapability), Lagged { missed: u64 }, Transport(P), Timeout { duration: Duration }, ReplyViewExhausted, }`

[VERIFIED: src/relay/protocol.rs:389-398,460-477]

```rust
// Group adaptation must tag every Result<RequestEvent, RelayOperationError<_>>
// before merge; selective dedup may inspect only RequestEvent::Event.
```

The exact group-item type/name is planner discretion, but it must preserve the quoted child values and relay provenance. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md]

## State of the Art

| Old Approach | Current Approach | When Changed | Impact |
|--------------|------------------|--------------|--------|
| Direct single-use relay streams | Cloneable `OperationSpec` producing fresh single-use executions | Phase 3 | Group APIs can remain inert factory builders and structurally own each child activation. [VERIFIED: src/streams/operation.rs:16-20,60-65,128-190] |
| Generic `share_replay` requiring a caller-run driver | Ref-counted replay-one membership dependency | Locked for Phase 4 | Requires a dedicated extension of existing shared-generation lifecycle; no hidden membership task. [VERIFIED: src/streams/operators.rs:503-521; .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |
| TypeScript dynamic group subscription bookkeeping | Rust-owned outer stream with dropped child operations | Phase 4 scope | Preserves explicit driver/lifecycle semantics rather than translating RxJS API. [VERIFIED: AGENTS.md; .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |

**Deprecated/outdated:** Do not use `streams::operators::share_replay` by itself for D-16: it returns `(Replay, Driver)` and requires the caller to run that driver, so it cannot supply the locked automatic ref-counted membership lifecycle. [VERIFIED: src/streams/operators.rs:503-521]

## Assumptions Log

| # | Claim | Section | Risk if Wrong |
|---|-------|---------|---------------|
| A1 | Extend the existing `Shared` generation with disabled-by-default replay-latest state and the established ref-count reset semantics. | Architecture Patterns | Low — Task 04-02-01 fixes this integration point and tests attach/reset races directly. |
| A2 | `RelayFactory::create` is a synchronous inert constructor and must not re-enter the same pool; the public contract documents this precondition. | Pool pattern | Low — violating the factory contract would deadlock any mutex-linearized one-pair construction strategy. |
| A3 | Add direct `url` and `lru` dependencies rather than reusing a transitive URL parser or hand-rolling bounded eviction. | Standard Stack | Low — planner can replace only with equally verified libraries while preserving locked behavior. |
| A4 | The shown generic group adaptation comment compiles after the planner selects concrete group item/error names. | Code Examples | Low — names are explicitly discretionary. |

## Resolved Planning Decisions

1. **D-04 canonical formatter:** `url::Url` owns syntax validation and normalized scheme/host/IP extraction. `RelayIdentity` owns a selective formatter that reconstructs those authority components, removes only the scheme-default port, normalizes empty root and literal dot segments, and copies surviving raw path segments plus the raw query without percent-decoding, re-encoding, sorting, or case folding. The Wave 0 table is verification of this selected mechanism, not a decision point.
2. **Aggregate driver admission:** shared `PoolState` owns an identity lookup index, a generation-keyed registry with one pending `Option<Driver>` per admitted child, and one `Notify`; the explicit `PoolDriver` uses register-then-recheck draining into a local `FuturesUnordered<TaggedDriver>`. Identity removal leaves the registry record alive until the child is joined. The same mutex linearizes admission/removal/shutdown, and no lock is held across await, driver polling, or relay shutdown signaling. This mechanism admits entries created after driver polling begins, survives remove-before-first-poll, and makes permanent shutdown wait for every pre-shutdown admitted child.

No implementation question remains open for planning. Generic names and concrete trait bounds remain executor-level choices only where CONTEXT.md explicitly grants planner discretion; they do not alter the selected formatter or aggregate ownership mechanism.

## Environment Availability

| Dependency | Required By | Available | Version | Fallback |
|------------|-------------|-----------|---------|----------|
| Rust/Cargo | compile/test and dependency resolution | ✓ | rustc/cargo 1.95.0 | — [VERIFIED: environment probe] |
| Tokio paused-clock support | deterministic timeout/churn tests | ✓ | locked 1.53.1 with `test-util` dev feature | — [VERIFIED: Cargo.toml:9-21; Cargo.lock:550-559] |
| crates.io registry access | add/verify `url`, `lru` | ✓ | `cargo info` succeeded | vendor/lock after installation if offline execution is needed [VERIFIED: environment probe] |

**Missing dependencies with no fallback:** none.

**Missing dependencies with fallback:** none.

## Validation Architecture

### Test Framework

| Property | Value |
|----------|-------|
| Framework | Rust built-in test harness plus Tokio 1.53.1 `#[tokio::test]`/`test-util`. [VERIFIED: Cargo.toml:9-21; Cargo.lock:550-559] |
| Config file | none — Cargo manifest and colocated `#[cfg(test)]` modules. [VERIFIED: Cargo.toml:1-25; src/streams/operation.rs:193-281] |
| Quick run command | `cargo test --lib relay:: -- --nocapture` |
| Full suite command | `cargo test --lib && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` — succeeded in this session (108 tests). [VERIFIED: environment probe] |

### Phase Requirements → Test Map

| Req ID | Behavior | Test Type | Automated Command | File Exists? |
|--------|----------|-----------|-------------------|-------------|
| POOL-01 | canonical equality/display/rejection matrix is inert | unit | `cargo test --lib relay::identity::tests -- --nocapture` | ❌ Wave 0 |
| POOL-02 | concurrent equivalent lookup creates one pair | async unit | `cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | ❌ Wave 0 |
| POOL-03 | defaults inherit/override without starting I/O | unit | `cargo test --lib relay::pool::tests::defaults_are_immutable_and_overridable -- --exact --nocapture` | ❌ Wave 0 |
| POOL-04 | removal/shutdown terminate children and await cleanup | paused-time async | `cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-01 | fixed subscribe/request/publish creates one tagged child per identity | async unit | `cargo test --lib relay::group::tests::fixed_group_fans_out_once_per_identity -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-02 | post-merge exact-ID bounded LRU suppression | unit | `cargo test --lib streams::operators::tests::dedup_preserves_first_tag_and_reemits_after_eviction -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-03 | non-event outcomes and provenance survive merge | async unit | `cargo test --lib relay::group::tests::merge_retains_relay_tag_and_terminal_outcome -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-04 | first-EOSE grace and whole timeout are distinct | paused-time async | `cargo test --lib streams::operators::tests::complete_when_drops_one_shared_tree -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-05 | dynamic additions/removals affect only changed children | async unit | `cargo test --lib relay::group::tests::dynamic_group_diffs_members_without_restarts -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-06 | reorder/repeat/equivalent URL does not duplicate work | async unit | `cargo test --lib relay::group::tests::equivalent_membership_is_a_noop -- --exact --nocapture` | ❌ Wave 0 |
| GRUP-07 | fixed/dynamic empty behavior is deterministic | async unit | `cargo test --lib relay::group::tests::empty_group_behavior_is_documented_in_tests -- --exact --nocapture` | ❌ Wave 0 |

### Sampling Rate

- **Per task commit:** focused module test plus `cargo fmt --all -- --check`.
- **Per wave merge:** `cargo test --lib`.
- **Phase gate:** `cargo test --lib && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings`.

### Wave 0 Gaps

- [ ] `src/relay/identity.rs` tests for every locked canonicalization/rejection case.
- [ ] `src/relay/pool.rs` fake factory/driver fixture with construction, stale-handle, removal, and aggregate-cleanup counters.
- [ ] `src/relay/group.rs` controllable membership and child-operation fixtures.
- [ ] `src/streams/operators.rs` tests for `complete_when`, selective LRU dedup, and readiness-order tagged merge.
- [ ] `src/streams/share.rs` replay-one/ref-count lifecycle tests, including current-value attach, no hidden work at zero demand, and reset/restart behavior.

## Security Domain

### Applicable ASVS Categories

| ASVS Category | Applies | Standard Control |
|---------------|---------|-----------------|
| V2 Authentication | no | This client library does not add identity/authentication in Phase 4. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |
| V3 Session Management | no | WebSocket lifecycle remains the existing transport concern, not web-user session management. [VERIFIED: AGENTS.md; src/transport/connection.rs:381-458] |
| V4 Access Control | no | No multi-user authorization surface is introduced. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |
| V5 Input Validation | yes | Parse before allocation; accept only `ws`/`wss`, require host, reject credentials/fragments, validate every nonzero capacity, and preserve URL semantics by tested canonicalization. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md; src/streams/read.rs:36-52] |
| V6 Cryptography | no new control | Reuse the established `wss` rustls/WebPKI transport; Phase 4 must not add custom cryptography. [VERIFIED: Cargo.toml:14-15] |

### Known Threat Patterns for Pool/Group Composition

| Pattern | STRIDE | Standard Mitigation |
|---------|--------|---------------------|
| Malicious relay URL triggers unwanted network target | Spoofing / Information disclosure | Structural validation is mandatory, but application embedding decides any host/IP allowlist because arbitrary public relays are a core product feature; do not resolve DNS during identity parsing. [CITED: https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html] |
| Unbounded relay churn, dedup state, or fan-out | Denial of service | Per-activation bounded LRU, bounded sharing/delivery capacity, no detached membership task, deterministic child drops, and explicit shutdown. [VERIFIED: AGENTS.md; .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |
| Identity confusion through credentials/fragments/query rewriting | Tampering / Spoofing | Typed input rejection plus exact canonicalization tests; query is retained identity data. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |
| Hidden partial relay failure | Repudiation / availability | Tag all outcomes before merge; never collapse to an aggregate publish status. [VERIFIED: .planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md] |

## Sources

### Primary (HIGH confidence)

- Existing source: `src/streams/operation.rs`, `src/streams/share.rs`, `src/streams/operators.rs`, `src/streams/multicast.rs`, `src/streams/driver.rs`, `src/relay/protocol.rs`, and `src/transport/connection.rs` — current lifecycle, composition, typed outcomes, sharing, and explicit driver ownership. [VERIFIED: cited line ranges above]
- Phase contract: `.planning/phases/04-pool-and-multi-relay-composition/04-CONTEXT.md` and `.planning/REQUIREMENTS.md` — locked behavior and requirement mapping. [VERIFIED: files read this session]

### Secondary (MEDIUM confidence)

- [Rust `url` docs](https://docs.rs/url/latest/url/struct.Url.html) — parse, structural component access, default port, path/query/fragment/credential behavior.
- [futures-util `select_all` docs](https://docs.rs/futures-util/latest/futures_util/stream/fn.select_all.html) — readiness-order merge and dynamic insertion.
- [Tokio `select!` docs](https://docs.rs/tokio/latest/tokio/macro.select.html) — cancellation safety constraints.
- [lru docs](https://docs.rs/lru/latest/lru/struct.LruCache.html) — bounded cache construction and recency operations.
- [NIP-01](https://github.com/nostr-protocol/nips/blob/master/01.md) — exact event ID basis.
- [Applesauce group reference](../applesauce/packages/relay/src/group.ts) and [complete-when reference](../applesauce/packages/relay/src/operators/complete-when.ts) — behavioral inspiration only.

### Tertiary (LOW confidence)

- None. The two former planning uncertainties are resolved above; remaining low-risk assumptions are recorded in the Assumptions Log and do not defer an implementation decision.

## Metadata

**Confidence breakdown:**

- Standard stack: MEDIUM — official docs and registry/legitimacy checks cover the two additions; the selected raw-component canonical formatter is test-gated.
- Architecture: HIGH — directly constrained by Phase 4 decisions and verified existing factory/share/driver code.
- Pitfalls: MEDIUM — concurrency/cancellation guidance is from official Tokio docs and the concrete aggregate-driver admission loop is now fixed for planning.

**Research date:** 2026-09-06

**Valid until:** 2026-10-06 for the existing codebase and stable crate choices; re-check package versions before installation.
