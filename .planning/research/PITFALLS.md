# Domain Pitfalls

**Domain:** Idiomatic Rust, stream-first Nostr WebSocket relay pool
**Researched:** 2026-08-29
**Overall confidence:** HIGH for project-specific risks and protocol/runtime behavior; MEDIUM for recommended ecosystem tooling

## Critical Pitfalls

Mistakes that cause rewrites, silent data loss, leaked work, or an unusable public API.

### Pitfall 1: Treating stream construction, first poll, and drop as the same lifecycle event

**What goes wrong:** A connection opens when an operation object is created rather than when it is consumed; cloning a handle accidentally adds demand; or dropping the last consumer fails to release demand. Conversely, a temporary `Pending` poll can be mistaken for absence of demand. Connections then run without consumers, close while operations still exist, or never enter idle keep-alive.

**Why it happens:** Rust `Stream` is a polling interface, not an RxJS subscription callback. Demand ownership is easy to hide in async generators, boxed streams, clones, and fan-out wrappers.

**Consequences:** Hidden background I/O, resource leaks, reconnect storms, premature socket closure, and APIs whose behavior changes when refactored between equivalent combinators.

**Prevention:** Write the demand contract before implementing the pool. Make a non-clone demand lease owned by each active operation stream, acquired at a precisely documented point (preferably first poll if “lazy” is literal) and released by `Drop`. Keep handle, lease, and driver roles distinct. Define whether an unpolled-but-created stream owns demand; test that exact choice. Idle timeout starts only on the transition from one lease to zero and is cancelled when demand returns.

**Detection:** Creating and immediately dropping 10,000 unpolled streams causes connection attempts; idle shutdown fires with a live stream; strong handle clones keep sockets alive; a forgotten spawned task is necessary to make progress.

**Roadmap phase:** First foundation phase, before exposing any relay or pool API. Freeze this lifecycle contract with black-box tests.

### Pitfall 2: Cancellation is best-effort or only implicit in channel closure

**What goes wrong:** Shutdown or `CLOSE` is sent through a saturated bounded command queue with `try_send` and is dropped; a connector/handshake/write awaits forever; dropping a request stream does not cancel its task; or aborting a task skips necessary state cleanup.

**Why it happens:** Data-plane queues are reused as control planes, and “dropping the future” is assumed to undo partial state. Tokio documents cancellation safety per awaited operation; it is not automatic for compound operations. Queue-fair primitives such as `Notify::notified` and semaphore acquisition can lose queue position when cancelled.

**Consequences:** Zombie subscriptions, drivers that cannot terminate, leaked demand, relay-side resource leaks, stale map entries, and test/process hangs.

**Prevention:** Use a dedicated, non-backpressured cancellation signal (`CancellationToken`, `watch`, or an atomic plus wakeup) for driver shutdown and per-operation cancellation. Keep data queues bounded separately. Put timeouts around connect/handshake/close. Make cleanup idempotent and local to the driver state machine; retain and await driver task handles. Audit every `select!` branch and every `.await` for restart safety. Dropping an active NIP-01 subscription should eventually enqueue/send `CLOSE`, but local cleanup must not depend on that network write succeeding.

**Detection:** Shutdown fails only when queues are full; tests require sleeps; task counts grow after repeatedly dropping streams; relay logs show subscriptions after clients believe they cancelled; driver joins time out.

**Roadmap phase:** Foundation lifecycle phase and transport phase; require saturation, hanging-connector, and drop-at-every-await tests before pool composition.

### Pitfall 3: Reconnection replays stale work or loses active subscriptions

**What goes wrong:** Frames queued for a dead socket are written to the new socket; active subscriptions are not reopened; the same subscription is reopened twice; publish operations are silently retried and duplicated; finite requests restart after EOSE; or old-connection events mutate new-connection state.

**Why it happens:** Connection identity is represented only by “connected: bool,” while transport, protocol operation, and retry lifetimes are conflated. NIP-01 subscription IDs are scoped per WebSocket connection, not globally.

**Consequences:** Missing events, duplicate emissions, unexpected duplicate publishes, mismatched `EOSE`/`CLOSED`, and nondeterministic operation completion.

**Prevention:** Assign a monotonic connection epoch and tag every state transition and outbound send with it. Reject stale-epoch sends. On a new epoch, deterministically resubscribe each still-live subscription exactly once using its stable logical operation ID and fresh connection-local registration. Specify retry policy independently for subscriptions, finite requests, and publishes; default publish retry should not claim exactly-once semantics. Ignore late frames from dead epochs. Reset backoff only after a documented stability condition, not merely a TCP handshake.

**Detection:** Duplicate `REQ` frames per epoch; an `EVENT` from epoch N appears after epoch N+1 opened; a queued publish crosses epochs; rapid flap tests increase operation-map size; zero or extreme backoff values busy-loop or overflow.

**Roadmap phase:** Managed transport/protocol phase, before relay pooling. Use paused-time reconnect matrices covering disconnect before send, after `REQ`, before/after `EOSE`, during `OK`, and during cancellation.

### Pitfall 4: Fan-out silently changes loss, ordering, and termination semantics

**What goes wrong:** One slow subscriber blocks all peers, or a bounded broadcast overwrites values but the wrapper hides `Lagged`; a newly subscribed receiver misses the snapshot-to-live boundary; terminal/error signals are discarded while data is deduplicated; merged streams never terminate because a sender clone remains alive.

**Why it happens:** “Multicast” is treated as a neutral operator. Tokio broadcast is deliberately lossy for slow receivers and reports the count; its configured capacity is rounded internally. Snapshot-plus-live composition has a race unless subscription ordering is explicit.

**Consequences:** Silent event loss, global stalls, memory growth, hanging requests, or consumers unable to distinguish a clean end from partial data.

**Prevention:** Give every fan-out primitive a written contract for replay window, ordering, lag behavior, terminal propagation, and late subscribers. Surface lag as a typed stream item/error with the dropped count; never convert it to end-of-stream. Subscribe to live before taking a snapshot when a gap-free boundary is promised, then deduplicate by event ID with a bounded reconciliation window. Ensure all sender ownership is explicit and terminal delivery cannot be overwritten by ordinary data.

**Detection:** A slow consumer merely sees fewer events; capacity tests assume the requested number is the exact internal ring size; one dropped consumer slows all relays; a request hangs after every source completed; snapshot/live race tests are flaky.

**Roadmap phase:** Stream-primitives phase. Prove per-subscriber lag isolation, late-subscriber semantics, termination, and snapshot/live ordering before relay-group fan-out.

### Pitfall 5: Pool deduplication is keyed by raw URL or held under async locks

**What goes wrong:** Equivalent relay URLs create multiple sockets; credentials/fragments or path variants are normalized unsafely; concurrent first access races and creates duplicate drivers; a mutex guard is held across connection setup; dead weak entries accumulate.

**Why it happens:** URL identity and display strings are not separated, and “get or insert” becomes async. NIP-01 recommends a single WebSocket connection per relay for all subscriptions.

**Consequences:** Duplicate traffic and events, extra relay/IP connection pressure, deadlocks or head-of-line blocking, and confusing shutdown ownership.

**Prevention:** Define and test one normalization policy before public APIs: accepted schemes, host case/IDNA, default ports, path/trailing slash, query, fragment, and credentials. Use a synchronous map insertion of a shared entry/driver handle; perform I/O outside locks. Make pool ownership and weak-entry cleanup explicit. Do not claim two URLs are equivalent unless protocol behavior guarantees it.

**Detection:** `wss://Relay/` and its canonical form open two connections; lock contention rises with slow DNS; two simultaneous `relay(url)` calls return distinct identities; pool size grows after all handles drop.

**Roadmap phase:** Pool identity phase, immediately before operation fan-out.

### Pitfall 6: Multi-relay deduplication erases provenance or grows without bound

**What goes wrong:** Deduplicating only by event ID discards which relays delivered the event; a permanent `HashSet` grows for an endless subscription; invalid or conflicting bodies sharing an asserted ID are collapsed; relay errors disappear behind successful peers; dynamic membership re-emits an unbounded history.

**Why it happens:** Rx-style `distinct` is copied without a memory and error policy. Nostr clients need both one logical event and relay-specific delivery/outcome information.

**Consequences:** Memory exhaustion, lost observability, incorrect publish/request result aggregation, and inability to diagnose malicious or broken relays.

**Prevention:** Separate event identity from provenance/relay outcome. Bound deduplication by operation lifetime and, for long-lived subscriptions, by an explicit LRU/time/window policy with documented possible re-emission after eviction. Validate event identity/signature at the chosen trust boundary or explicitly document that the pool transports unverified events. Define whether one relay failure is an item, partial terminal result, or whole-operation failure.

**Detection:** Memory grows linearly with subscription duration; users cannot tell which relay lagged/failed; group requests finish on the first `EOSE`; duplicate tests cover only adjacent duplicates.

**Roadmap phase:** Relay-group phase. Include long-running bounded-memory tests and provenance/error aggregation tests.

### Pitfall 7: EOSE, CLOSED, OK, and disconnect are collapsed into generic stream end/error

**What goes wrong:** A finite request completes on the first relay's `EOSE`; live subscriptions terminate at EOSE; `CLOSED` is treated as a transient socket error and resubscribed forever; publish success means frame enqueue rather than relay `OK`; duplicate acceptance is misclassified as failure; `NOTICE` is attributed to a specific operation without protocol basis.

**Why it happens:** Transport and NIP-01 protocol events share one error type, and convenient `Result<Event, Error>` streams cannot represent lifecycle signals.

**Consequences:** Incorrect completion, infinite retry loops, false publish success, and loss of machine-readable relay reasons.

**Prevention:** Preserve typed lower-layer signals. Define finite request completion as all selected relays terminal according to an explicit policy; live subscription crosses EOSE and remains live. Treat relay `CLOSED` as an operation decision with its machine-readable prefix. Define publish as per-relay outcomes and a separately named aggregate policy. Preserve raw bounded reason text plus parsed prefix. NIP-01 says a new `REQ` with the same ID replaces the old subscription and IDs are connection-scoped; tests must encode both rules.

**Detection:** Public streams only emit events/errors; there is no way to observe per-relay EOSE; enqueue success is named “published”; all server refusals trigger reconnect.

**Roadmap phase:** Typed protocol phase, before public relay methods and pool aggregation.

### Pitfall 8: Backpressure policy exists only as queue capacities

**What goes wrong:** Bounded queues avoid unlimited allocation but offer no defined response when full. `try_send` maps full to “not open,” awaited sends stall unrelated control work, broadcast overwrites silently, or per-relay bursts exhaust global memory through many individually bounded queues.

**Why it happens:** Capacity is mistaken for policy. Backpressure needs overload behavior, fairness, cancellation, and observability at every boundary.

**Consequences:** Misleading errors, starvation, shutdown deadlocks, burst loss, and a pool whose total memory is unbounded in relay count or operation count.

**Prevention:** Inventory every queue and document producer, consumer, capacity, full behavior, fairness, lag signal, and shutdown path. Reserve control-plane progress. Prefer typed `Full`/`Lagged` errors and expose metrics/hooks rather than blocking indefinitely. Cap relays and concurrent operations where total resource use otherwise scales multiplicatively. Test that one hot relay or slow consumer cannot starve cancellation or unrelated relays.

**Detection:** “Full” is returned as “disconnected”; queue capacity changes alter correctness; shutdown waits behind data; stress tests show memory proportional to relays × subscriptions × capacity without a documented ceiling.

**Roadmap phase:** Stream/transport foundations, revisited with pool-level stress before release.

## Moderate Pitfalls

### Pitfall 9: Public API stabilizes implementation details instead of behavioral contracts

**What goes wrong:** v0.1 exports concrete channel types, boxed internals, broad module trees, exhaustive public enums, or experimental store/server modules. Later lifecycle fixes require breaking changes. Returning opaque `impl Stream` can also accidentally capture lifetimes or auto-traits that users depend on.

**Prevention:** Start with a small curated crate root and sealed/private internals. Export domain types, explicit handles, configuration, typed events/errors, and named stream aliases/wrappers only where the contract is deliberate. Mark extensible enums `#[non_exhaustive]` when appropriate. Document `Send`, `Sync`, clone, drop, cancellation, ordering, and retry behavior. Compile external consumer examples and run semver checks against the last release from v0.1 onward. Remove deferred modules before API review rather than hiding them after documentation is written.

**Detection:** `cargo doc` exposes server/store/JSONL/Unix/`nak` artifacts; docs rely on private type names; examples require importing deep modules; small internal changes alter rustdoc public API.

**Roadmap phase:** Scope-pruning first; explicit API review after behavior is stable, before release engineering.

### Pitfall 10: Error taxonomy loses recoverability and relay attribution

**What goes wrong:** All failures become strings or a single `Closed`; network, codec, lag, cancellation, timeout, relay rejection, and invariant failures are indistinguishable. Conversely, exposing dependency error types locks the API to tokio-tungstenite internals.

**Prevention:** Define stable domain error categories with source chaining and relay/operation context. Preserve machine-readable NIP-01 prefixes. Keep dependency errors behind variants that do not promise their concrete type unless intentional. State which errors are retryable and by which layer.

**Detection:** callers parse `Display`; retry code matches substrings; tests assert only `.is_err()` for behaviorally distinct cases.

**Roadmap phase:** Protocol phase, finalized during public API review.

### Pitfall 11: Tests are numerous but do not test schedules and teardown

**What goes wrong:** Happy-path fake tests pass while races remain: simultaneous last-drop/new-demand, reconnect/cancel, EOSE/disconnect, group membership change/event delivery, queue saturation/shutdown. Real-time sleeps create flakes and task leaks are unnoticed. The current suite is substantial but presently does not compile because crate-root/module wiring is inconsistent.

**Prevention:** Restore a green minimal crate immediately after scope removal. Use Tokio paused time for backoff/idle timers, hand-written connectors for exact schedules, real loopback WebSockets for codec/close integration, and timeouts plus awaited task handles in every async test. Add property tests for URL normalization, filter matching, and backoff arithmetic. Use Loom only for small custom atomic/lease primitives—the full Tokio state machine is too large and intrusive for productive exhaustive modeling. Add stress tests with deterministic seeds and record them on failure.

**Detection:** tests contain arbitrary sleeps; test runtime is long or flaky; `cargo test` exits while spawned tasks remain; no tests fill every bounded queue; test-only unbounded channels mask production backpressure.

**Roadmap phase:** Testing scaffold in phase 1; state-machine matrices alongside each implementation phase; stress and external integration before release.

### Pitfall 12: Dynamic relay groups have undefined membership races

**What goes wrong:** Removing a relay does not cancel its child operation, adding a relay misses current subscription state, duplicate membership opens duplicate work, or an event racing removal is nondeterministically accepted without a contract.

**Prevention:** Serialize membership mutations through one group driver. Use stable normalized relay identity and generation tokens. Specify linearization points for add/remove and whether already-received events may drain after removal. Child cancellation and outcome emission must be observable and idempotent.

**Detection:** removed relays continue network traffic; add/remove loops leak tasks; duplicate URLs multiply events; behavior depends on `select!` branch order.

**Roadmap phase:** Dynamic-group phase after static multi-relay behavior is proven.

### Pitfall 13: Reconnect policy causes synchronized load or permanent retry

**What goes wrong:** Deterministic exponential backoff makes every relay reconnect together; counters overflow; delay zero spins; authentication/policy `CLOSED` responses are retried forever; successful handshake resets attempts despite immediate repeated disconnects.

**Prevention:** Validate non-zero/capped parameters, use saturating arithmetic, add jitter with injectable deterministic RNG for tests, and distinguish transport retry from operation refusal. Reset after a documented stable-open interval or useful protocol progress. Cancellation must interrupt backoff immediately.

**Detection:** CPU spikes during outages; logs align reconnects on exact boundaries; attempt count never settles; `Duration` edge tests panic/overflow.

**Roadmap phase:** Managed transport phase.

## Minor Pitfalls

### Pitfall 14: Configuration panics and misleading defaults

**What goes wrong:** Zero capacities, invalid durations, or malformed URLs panic via `assert!`; defaults appear production-guaranteed but are arbitrary prototype values.

**Prevention:** Use `NonZeroUsize` or fallible validated builders; document default resource budgets and their total pool impact. Reserve panic for internal invariants.

**Roadmap phase:** Foundation API phase.

### Pitfall 15: Documentation claims stronger semantics than implementation

**What goes wrong:** Terms such as “lossless,” “exactly once,” “published,” “lazy,” and “deduplicated” hide qualifications about lag, `OK`, first poll, retry, or bounded windows.

**Prevention:** Maintain a behavior matrix in crate docs and test every claim as public black-box behavior. Use precise names such as `enqueued`, `accepted_by`, `lagged`, and `deduplicated_within_window` where applicable.

**Roadmap phase:** Documentation throughout; final docs audit in release phase.

### Pitfall 16: crates.io packaging is tested only from the working tree

**What goes wrong:** The crate compiles locally because ignored/unpackaged files exist, experimental binaries/examples pull removed modules, metadata remains placeholder text, the license declaration lacks the actual file, or docs fail under docs.rs features.

**Prevention:** Add `rust-version` and an explicit MSRV policy; correct description, repository, readme, license file, keywords/categories, and package include/exclude policy. Run `cargo package --list`, `cargo package`, and `cargo publish --dry-run`; unpack/build the generated crate, run doc tests and examples, and inspect docs with all supported feature combinations. Keep `cargo-semver-checks` as a release gate after an initial baseline exists. Curate changelog and tag the exact published commit.

**Detection:** packaged tarball contains `.planning`, demos, large fixtures, or omitted sources; `cargo package` warns; README examples reference private/removed modules; MSRV is unknown; crate name/description still says “Learning project” or “primatives.”

**Roadmap phase:** Release-hardening phase, with packaging CI added early enough to catch path mistakes.

## Phase-Specific Warnings

| Phase Topic | Likely Pitfall | Required mitigation / exit gate |
|-------------|----------------|---------------------------------|
| 1. Scope pruning and green baseline | Fixing deferred experiments instead of removing them; broken module graph persists | Remove store/model/server/Unix/JSONL/`nak` surfaces, restore `cargo test`, `clippy`, and docs before new behavior |
| 2. Stream contracts | Hidden eager demand, ambiguous drop, silent broadcast lag | Written lifecycle/fan-out contracts plus black-box first-poll/drop/lag/termination tests |
| 3. Managed WebSocket transport | Stale epoch sends, uncancellable connect/backoff, shutdown behind full queue | Epoch-tagged commands, dedicated cancellation, timeout/backoff matrix, saturation tests |
| 4. Typed NIP-01 operations | EOSE/CLOSED/OK collapsed; publish retry overclaims | Preserve typed signals and per-operation retry/completion semantics; real loopback protocol tests |
| 5. Relay identity and static pool | Raw URL keys, duplicate connection race, async lock contention | Normative normalization table/property tests; synchronous get-or-create; I/O outside locks |
| 6. Static multi-relay composition | Unbounded dedup, lost provenance, first-EOSE completion | Bounded dedup policy, per-relay outcomes, all-relay completion matrix, sustained-load memory test |
| 7. Dynamic relay groups | Add/remove races and leaked child streams | Single serialized group driver, generation tokens, churn/leak tests |
| 8. API stabilization | Concrete internals and deferred modules become public commitments | Curated exports, external consumer compile tests, rustdoc review, non-exhaustive strategy |
| 9. Release hardening | Local-only success; broken package/MSRV/docs | CI matrix, `cargo package --list`, packaged-artifact build, dry run, semver check, changelog/license/tag |

## Minimum Adversarial Test Matrix

The roadmap should not call v0.1 release-ready without tests for:

- Last demand drops during DNS/connect, handshake, open read, open write, reconnect delay, idle keep-alive, and graceful close.
- New demand arrives exactly as idle timeout fires and exactly as a reconnect delay completes.
- Command queue is full during cancellation and shutdown; cancellation still terminates the driver.
- Slow broadcast receiver lags without blocking fast receivers; exact dropped count is observable and subsequent values continue in order.
- Disconnect occurs before `REQ`, after `REQ`, before `EOSE`, after `EOSE`, and while `CLOSE` is pending.
- Late frame from epoch N arrives after epoch N+1; it cannot complete or mutate the new operation.
- Publish disconnects before enqueue, after socket write but before `OK`, and after `OK`; outcome never claims exactly-once delivery.
- Two normalized-equivalent relay URLs race during pool insertion and produce one driver.
- Duplicate event arrives from multiple relays before/after EOSE and after dedup-window eviction; provenance and documented re-emission behavior hold.
- One relay sends `CLOSED`, one lags, one disconnects, and one reaches EOSE; group completion/error aggregation follows policy.
- Dynamic group repeatedly adds/removes the same relay while events arrive; task/lease/map counts return to baseline.
- Package is built and tested from Cargo's generated archive, not only the repository.

## Sources

- [Tokio `select!` cancellation safety and fairness](https://docs.rs/tokio/latest/tokio/macro.select.html) — official crate documentation; MEDIUM via research confidence seam, cross-checked with Tokio channel docs.
- [Tokio bounded broadcast and `Lagged` semantics](https://docs.rs/tokio/latest/tokio/sync/broadcast/) — official crate documentation; MEDIUM via research confidence seam.
- [Tokio paused time](https://docs.rs/tokio/latest/tokio/time/fn.pause.html) — official crate documentation; MEDIUM via research confidence seam.
- [futures-util `select!` and fused future requirements](https://docs.rs/futures-util/latest/futures_util/macro.select.html) — official crate documentation; MEDIUM via research confidence seam.
- [futures-util stream combinators](https://docs.rs/futures-util/latest/futures_util/stream/trait.StreamExt.html) — official crate documentation; MEDIUM via research confidence seam.
- [tokio-tungstenite 0.30 API](https://docs.rs/tokio-tungstenite/0.30.0/tokio_tungstenite/) — official crate documentation; MEDIUM via research confidence seam.
- [NIP-01 basic protocol](https://github.com/nostr-protocol/nips/blob/master/01.md) — canonical protocol repository; MEDIUM after cross-checking message semantics within the current spec.
- [Cargo SemVer compatibility](https://doc.rust-lang.org/cargo/reference/semver.html) — official Cargo documentation; MEDIUM after cross-checking with MSRV guidance.
- [Cargo `rust-version` guidance](https://doc.rust-lang.org/stable/cargo/reference/rust-version.html) — official Cargo documentation; MEDIUM after cross-checking with SemVer guidance.
- [Cargo manifest packaging metadata](https://doc.rust-lang.org/cargo/reference/manifest.html) — official Cargo documentation; MEDIUM after cross-checking with publishing guidance.
- [Publishing on crates.io](https://doc.rust-lang.org/cargo/reference/publishing.html) — official Cargo documentation; MEDIUM after cross-checking with manifest guidance.
- [cargo-semver-checks](https://docs.rs/cargo-semver-checks/latest/cargo_semver_checks/) — tool documentation; LOW as a tooling recommendation until adopted and evaluated in this repository.
- [Loom concurrency model checker](https://docs.rs/loom/latest/loom/) — tool documentation; LOW as an optional targeted testing recommendation, not a release requirement.
- Project evidence: `.planning/PROJECT.md`, `.planning/codebase/CONCERNS.md`, `.planning/codebase/TESTING.md`, and current source inspection — HIGH for repository-specific warnings.

---

*Pitfall research: 2026-08-29*
