# Codebase Concerns

**Analysis Date:** 2026-08-29

## Tech Debt

**Large, mixed-responsibility modules:**
- Issue: Transport state management, relay protocol codecs, server adaptation, and JSONL persistence each combine implementation and extensive inline tests in single files of 742-1,236 lines.
- Files: `src/transport/connection.rs`, `src/relay/protocol.rs`, `src/relay/server.rs`, `src/relay/backends/jsonl.rs`
- Impact: Changes to state machines and protocol behavior require navigating broad modules with many intertwined private helpers; merge conflicts and accidental semantic regressions become more likely.
- Fix approach: Split production concerns into focused submodules (configuration/state/driver/codec/session) and move inline test modules into corresponding dedicated test modules while preserving public re-exports from the existing paths.

**Legacy adapter panics instead of returning setup errors:**
- Issue: `nak_req` panics when the `nak` executable cannot be spawned and assumes piped stdout with `expect`, despite process availability being an ordinary runtime failure.
- Files: `src/relay/legacy_nak.rs`
- Impact: A missing or misconfigured external executable terminates the host application rather than allowing callers to report or recover from the failure.
- Fix approach: Make construction fallible (`Result<NakStream, NakError>`), retain process/read errors as stream values, and reserve panics for internal invariants only.

**Constructor validation uses panics:**
- Issue: Public configuration entry points enforce non-zero capacities and polling intervals with `assert!`; the async store also panics if its worker thread cannot be spawned.
- Files: `src/relay/backends/jsonl.rs`, `src/transport/server.rs`, `src/store/adapter.rs`, `src/memory/routed_event_memory.rs`
- Impact: Invalid user-supplied configuration or OS thread exhaustion can crash a long-running application.
- Fix approach: Introduce validated configuration constructors and typed initialization errors; keep infallible convenience constructors only where arguments are encoded with non-zero types such as `NonZeroUsize`.

**No automated repository quality pipeline:**
- Issue: The documented `cargo test --workspace` and `cargo clippy --all-targets` checks are manual; no CI workflow, dependency policy, MSRV declaration, or pinned Rust toolchain is present.
- Files: `README.md`, `Cargo.toml`, `Cargo.lock`
- Impact: Formatting, lint, platform, and dependency regressions can land without a consistent gate, and the effective compiler baseline is unclear for an edition-2024 crate.
- Fix approach: Add a CI workflow running format check, clippy with warnings denied, tests, doc tests, and an audit/deny step; add `rust-version` to `Cargo.toml` and a `rust-toolchain.toml` when reproducibility is required.

## Known Bugs

**Concurrent JSONL publication can interleave records:**
- Symptoms: Every publish command spawns an independent append task against the same path; the code has no per-file serialization or file lock around appends.
- Files: `src/relay/backends/jsonl.rs`
- Trigger: Submit multiple `JsonlCommand::Event` values concurrently, especially with large serialized events or when another process also writes the file.
- Workaround: Route publishers through a single writer and ensure external writers also serialize access to the JSONL file.

**Shutdown may not reach a saturated command queue:**
- Symptoms: `shutdown()` sets a stopped flag and uses `try_send`; when a queue is full the shutdown command is dropped. Drivers generally re-check the flag after processing work, but they cannot observe it while blocked inside a long-running command or I/O operation.
- Files: `src/relay/backends/jsonl.rs`, `src/transport/server.rs`
- Trigger: Call shutdown while the bounded command channel is full and the driver is blocked on slow filesystem or socket work.
- Workaround: Retain and await driver handles; avoid filling command queues. Replace best-effort shutdown signaling with a dedicated cancellation primitive (`CancellationToken`, `watch`, or `Notify`).

## Security Considerations

**Relay serving defaults accept untrusted data without authenticity checks:**
- Risk: `AllowAll` admits every structurally decoded request and event. `Event` deserialization does not verify event ID hashes, Schnorr signatures, timestamp policy, tag shape, or content size.
- Files: `src/relay/server.rs`, `src/event.rs`, `src/demos/serve_jsonl.rs`, `src/demos/serve_nak.rs`
- Current mitigation: `RelayAdmission` is an explicit hook that applications can replace, and README labels validation/authentication as future layers.
- Recommendations: Never expose the demos as production relays. Add a production admission policy that performs cryptographic validation, size/range checks, request complexity limits, and authorization before invoking a backend.

**No authentication, authorization, or rate limiting:**
- Risk: A remote client can open subscriptions and publications without identity, quotas, or per-peer limits; this enables storage abuse and memory/task exhaustion.
- Files: `src/relay/server.rs`, `src/demos/serve_jsonl.rs`, `src/demos/serve_nak.rs`, `README.md`
- Current mitigation: The admission interface can reject requests/events, but shipped demos pass `AllowAll` and do not track peer-level policy.
- Recommendations: Implement NIP-42 or an application-specific identity layer, per-IP/per-identity rate and concurrency limits, and bounded publication/subscription lifetimes.

**Plain WebSocket listener and broad default bind:**
- Risk: The serving transport provides plain `ws://` only, while the CLI default documented in `README.md` binds `[::]:7777`; traffic is unencrypted and reachable beyond localhost unless firewalled or proxied.
- Files: `src/transport/server.rs`, `src/main.rs`, `README.md`
- Current mitigation: TLS termination is explicitly left to a later layer, and callers can pass a loopback bind address.
- Recommendations: Default demos to loopback, make external bind an explicit opt-in, and document or implement TLS termination with trusted proxy/header handling.

**Malformed payloads are retained and echoed into diagnostics:**
- Risk: Decode errors and malformed JSONL events retain raw attacker-controlled strings, potentially consuming memory or leaking sensitive payload content through logs/diagnostic consumers.
- Files: `src/relay/protocol.rs`, `src/relay/backends/jsonl.rs`, `src/relay/server.rs`
- Current mitigation: The legacy `nak` adapter truncates logged malformed lines to 100 bytes, but the typed codec and JSONL diagnostic values retain full raw values.
- Recommendations: Apply uniform byte limits and safe redaction before storing or logging raw frames/records; expose hashes and bounded previews for diagnostics.

## Performance Bottlenecks

**JSONL readers repeatedly allocate all newly available bytes:**
- Problem: Each tail poll opens the file, seeks, calls `read_to_end`, appends into a carry buffer, and drains complete data into another `Vec`.
- Files: `src/relay/backends/jsonl.rs`
- Cause: The backend has no incremental buffered reader or maximum read chunk/record size.
- Improvement path: Keep an open buffered file per reader, process bounded chunks incrementally, cap record length, and avoid copying the full completed region before splitting lines.

**Every JSONL subscription scans and polls independently:**
- Problem: Each request/subscription spawns its own file reader; live subscriptions independently stat and read the same file every 250 ms by default.
- Files: `src/relay/backends/jsonl.rs`
- Cause: Tail observation is per operation rather than shared per backend/path.
- Improvement path: Maintain one indexed/shared tailer that publishes parsed events to request-specific filters, or document the backend as development-only and cap concurrent readers.

**Unbounded handshake and session work:**
- Problem: Pending WebSocket upgrades accumulate in an unbounded `FuturesUnordered`; each connection can create unbounded `StreamMap` entries for unique subscription IDs and publications.
- Files: `src/transport/server.rs`, `src/relay/server.rs`
- Cause: There are no handshake deadlines, global connection limits, or per-session operation caps.
- Improvement path: Add handshake timeout and semaphore limits at accept time, then reject or replace work above configured per-connection subscription/publication limits.

**Synthetic EOSE buffers an unbounded live tail:**
- Problem: `snapshot_then_follow` stores every unique live event received until all snapshot streams complete.
- Files: `src/relay/server.rs`
- Cause: Gap-free snapshot/live reconciliation has no maximum buffered-event count or snapshot deadline.
- Improvement path: Bound the reconciliation buffer and snapshot duration; terminate the subscription with a clear `CLOSED` reason when either ceiling is exceeded.

**In-memory query fallback can scan and sort the retained set:**
- Problem: Filters without a selective indexed candidate traverse the timestamp index or materialize candidate vectors, and routed queries repeat this across buckets before a global sort.
- Files: `src/memory/event_memory.rs`, `src/memory/routed_event_memory.rs`
- Cause: Only common kind/author/tag paths are indexed, while arbitrary OR filters and routing fallback require broad scans.
- Improvement path: Benchmark representative filter distributions, expose query-cost metrics, require sensible limits for remote requests, and extend indexes only for demonstrated workloads.

## Fragile Areas

**Connection lifecycle state machine:**
- Files: `src/transport/connection.rs`, `src/transport/socket.rs`
- Why fragile: Demand leases, idle timeout, reconnect backoff, epoch validation, broadcast lag, shutdown, and concurrent read/write behavior interact in a single asynchronous driver.
- Safe modification: Preserve epoch checks and explicit driver ownership; add deterministic paused-time tests for every new state transition and cancellation branch before changing retry or shutdown logic.
- Test coverage: Core reconnect/demand behavior is well covered, but there are no tests for backoff arithmetic edge configurations, command-channel saturation, connector hangs beyond timeout, or prolonged stress with many subscribers.

**Snapshot/live boundary adaptation:**
- Files: `src/relay/server.rs`, `src/relay/protocol.rs`
- Why fragile: Correctness depends on opening live and snapshot operations together, tracking multiple filter groups, deduplicating IDs, and interpreting backend-specific terminal parent events.
- Safe modification: Treat EOSE ordering and deduplication as protocol invariants; add tests for slow/failed snapshots, duplicate IDs across filters, cancellation, live-buffer overflow, and backend completion in every phase.
- Test coverage: Compatibility success is tested for the `nak` adapter, but failure timing and resource-limit behavior are not covered.

**JSONL file lifecycle and external writers:**
- Files: `src/relay/backends/jsonl.rs`
- Why fragile: Correctness depends on inode/length observations, byte offsets, newline completion, UTF-8 decoding, truncation/rotation, and unsynchronized external appends.
- Safe modification: Test through real file rotation/truncation and partial writes; serialize local writes and define the external-writer locking contract before relying on it for durable storage.
- Test coverage: Append, tail, and malformed-line cases exist, but concurrent local writes, rotation, truncation, huge lines, non-UTF-8 data, permissions changes, and disk-full behavior are uncovered.

**Dedicated synchronous-store worker:**
- Files: `src/store/adapter.rs`
- Why fragile: All operations are serialized on one OS thread; a slow or blocking backend operation stalls every caller, and worker failure is collapsed to `Closed`.
- Safe modification: Keep backend ownership single-threaded, add cancellation/timeout expectations at the API boundary, and surface worker panic/termination diagnostics separately from normal channel closure.
- Test coverage: Only one successful insert/read/publication path is tested; queue saturation, dropped callers, backend errors, worker panic, and orderly shutdown are not tested.

## Scaling Limits

**Per-connection relay operations:**
- Current capacity: Socket frame channels default to 64 outbound commands and 256 broadcast events, but subscription and publication maps have no configured ceiling.
- Limit: Memory and task/stream polling grow with every unique active request or pending publication from a client.
- Scaling path: Add configurable per-client/global concurrency quotas, admission backpressure, operation deadlines, and metrics in `src/relay/server.rs` and `src/transport/server.rs`.

**JSONL persistence:**
- Current capacity: Events are append-only on disk; every request scans from byte zero and every live operation owns a poller with a 250 ms default interval.
- Limit: Request latency and I/O scale with total file size, while poll work scales with subscriber count; there is no compaction, index, retention, or locking protocol.
- Scaling path: Use JSONL only for demos/small datasets, or replace it with an indexed backend supporting atomic writes, retention, and one shared change feed in `src/relay/backends/jsonl.rs`.

**Memory stores:**
- Current capacity: `EventMemory` is explicitly bounded by event and tag-index counts; `RoutedEventMemory` is bounded by bucket count plus each bucket's independently chosen capacity.
- Limit: Index structures duplicate identifiers/keys and broad filters still traverse retained events; capacity eviction can discard state needed by higher-level models.
- Scaling path: Size capacities from measured heap use, monitor eviction/lag rates, and move durable or high-cardinality workloads behind the store traits in `src/store/backend.rs` and `src/store/mod.rs`.

## Dependencies at Risk

**Unpinned compiler baseline and broad dependency requirements:**
- Risk: `Cargo.toml` uses major/minor-compatible dependency ranges and edition 2024 without declaring `rust-version`; builds rely on `Cargo.lock` for the current application checkout but library consumers resolve their own compatible graph.
- Impact: A newer compatible dependency or compiler requirement can change behavior or break downstream/MSRV builds.
- Migration plan: Declare and test an MSRV, automate `cargo update` review, and run `cargo deny`/`cargo audit` in CI while retaining `Cargo.lock` for reproducible local/demo builds.

**External `nak` executable:**
- Risk: `nak` is discovered from `PATH`, with no version/capability negotiation; output and exit behavior are external to Cargo's dependency graph.
- Impact: Missing or behaviorally incompatible releases break `src/relay/backends/nak.rs`, `src/relay/legacy_nak.rs`, and related demos at runtime.
- Migration plan: Probe and report the executable version at startup, define a supported range, keep process failures typed, and add opt-in integration tests against pinned releases.

## Missing Critical Features

**Production relay hardening:**
- Problem: TLS, cryptographic event validation, NIP-42 authentication, NIP-11 metadata, and rate limiting are explicitly absent.
- Blocks: The servers in `src/demos/serve_jsonl.rs` and `src/demos/serve_nak.rs` are unsuitable for direct untrusted Internet exposure; see `README.md` and `src/relay/server.rs`.

**Operational observability:**
- Problem: Diagnostics are stream values or `println!/eprintln!`; there is no structured logging, metrics, tracing context, health endpoint, or shutdown orchestration.
- Blocks: Operators cannot reliably measure lag, reconnects, queue pressure, rejected work, file failures, or per-peer abuse across `src/transport/connection.rs`, `src/transport/server.rs`, `src/relay/server.rs`, and `src/relay/backends/jsonl.rs`.

**Durable indexed backend:**
- Problem: The shipped persistence backend is append-only JSONL without transactions, locking, indexing, compaction, or retention.
- Blocks: Large or multi-writer relay workloads cannot achieve predictable query performance or robust durability using `src/relay/backends/jsonl.rs`.

## Test Coverage Gaps

**Server abuse and protocol limits:**
- What's not tested: Oversized frames/events, handshake floods/timeouts, unlimited subscription IDs, publication floods, admission latency, and slow-client backpressure.
- Files: `src/transport/server.rs`, `src/relay/server.rs`, `src/event.rs`
- Risk: Resource-exhaustion and denial-of-service behavior can regress unnoticed.
- Priority: High

**Persistence concurrency and failure recovery:**
- What's not tested: Concurrent appends, partial writes, file rotation/truncation, permission loss, disk-full errors, huge records, and shutdown during I/O.
- Files: `src/relay/backends/jsonl.rs`
- Risk: Events may be corrupted, duplicated, missed, or acknowledged inconsistently under realistic filesystem failures.
- Priority: High

**External process integration:**
- What's not tested: Real supported `nak` versions, missing executable behavior in the typed backend, malformed/large stderr, child hangs, and forced termination across platforms.
- Files: `src/relay/backends/nak.rs`, `src/relay/legacy_nak.rs`
- Risk: Runtime incompatibilities are discovered only in demos or production environments.
- Priority: Medium

**Async store failure modes:**
- What's not tested: Backend errors, worker panics, full command queues, cancellation after enqueue, and dropping the last adapter handle during work.
- Files: `src/store/adapter.rs`
- Risk: Callers may hang, lose error specificity, or observe surprising completion behavior.
- Priority: Medium

**Platform and end-to-end matrix:**
- What's not tested: CI across supported Rust versions and operating systems; Unix-domain socket tests are inherently Unix-specific and live WebSocket demos are manual.
- Files: `Cargo.toml`, `src/relay/protocol.rs`, `src/transport/socket.rs`, `README.md`
- Risk: Platform-specific compile/runtime failures and dependency drift are not caught before release.
- Priority: Medium

**Current verification baseline:**
- What's not tested: Coverage percentage is not measured or enforced; there is no coverage configuration or report artifact.
- Files: `Cargo.toml`, `README.md`
- Risk: The currently healthy suite can lose coverage silently as modules expand.
- Priority: Low
- Verification: On 2026-08-29, `cargo test --workspace` passed 53 unit tests and `cargo clippy --all-targets -- -D warnings` completed cleanly in the analyzed worktree.

---

*Concerns audit: 2026-08-29*
