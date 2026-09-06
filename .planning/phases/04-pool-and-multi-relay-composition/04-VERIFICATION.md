---
phase: 04-pool-and-multi-relay-composition
verified: 2026-09-06T19:59:38Z
status: gaps_found
score: 3/5 must-haves verified
covered_files:
  - .planning/REQUIREMENTS.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-01-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-01-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-02-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-02-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-03-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-03-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-REVIEW.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-SECURITY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-VALIDATION.md
  - Cargo.lock
  - Cargo.toml
  - src/lib.rs
  - src/relay/group.rs
  - src/relay/identity.rs
  - src/relay/mod.rs
  - src/relay/pool.rs
  - src/streams/mod.rs
  - src/streams/operation.rs
  - src/streams/operators.rs
  - src/streams/share.rs
  - tests/phase04_nyquist.rs
covered_digest: "v1:sha256:ca320468b7c95057055167125a73a3604531c5eb0e5350fcf9dcfde12fdaaa1a"
behavior_unverified: 0
overrides_applied: 0
decision_coverage:
  honored: 24
  total: 24
  not_honored: []
gaps:
  - truth: "Pool defaults apply a bounded operation-delivery capacity while retaining per-operation control"
    status: failed
    reason: "PoolConfig::operation_capacity is validated and exposed but is never consumed by relay construction, pooled operations, or a delivery/fan-out boundary. Changing it has no runtime effect."
    artifacts:
      - path: src/relay/pool.rs
        issue: "The only production references are storage, builder, validation, getter, and a handle-local configuration copy; no operation capacity reaches a queue or stream."
    missing:
      - "Thread a validated capacity into an actual bounded pooled-operation delivery boundary with observable lag, or remove the no-op public setting and revise the contract."
  - truth: "The public complete_when operator drops its shared upstream tree when the first condition signal arrives"
    status: failed
    reason: "factory_complete_when uses a biased select that always polls a continually-ready downstream before completion. A queued completion signal can therefore be starved forever, retaining source demand."
    artifacts:
      - path: src/streams/operators.rs
        issue: "Lines 61-79 give downstream permanent priority over completion with no fairness alternation."
    missing:
      - "Guarantee completion-view progress when both branches are ready and add a regression test with a continually-ready downstream."
  - truth: "Finite group requests support their documented composable completion policies and connect group requests to complete_when before the outer timeout"
    status: failed
    reason: "GroupRequestCondition::All checks every nested predicate only against the current event, contrary to its public 'matched at least once' documentation; it cannot complete after separate events satisfy separate predicates. In addition, no group request calls complete_when despite the Phase 04 key-link contract."
    artifacts:
      - path: src/relay/group.rs
        issue: "Lines 183-201 contain stateless All matching; fixed requests use a bespoke loop at lines 420-478 and dynamic requests only append timeout at lines 685-688."
    missing:
      - "Add activation-local latching state for nested All conditions, wire request completion through the reusable operator (or update the approved contract), and test predicates satisfied by distinct events."
---

# Phase 4: Pool and Multi-Relay Composition Verification Report

**Phase Goal:** Consumers can reuse normalized relay connections and run observable, deduplicated operations across fixed or changing relay groups.

**Verified:** 2026-09-06T19:59:38Z

**Status:** gaps_found

**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
| --- | --- | --- | --- |
| 1 | Equivalent relay URLs normalize to one stable identity and concurrent lookups produce one logical relay/managed connection before background work. | ✓ VERIFIED | `RelayIdentity::try_new` canonicalizes before pool locking/factory construction (`identity.rs:43-100`; `pool.rs:380-418`). The identity table and the barrier-raced `concurrent_equivalent_lookups_share_one_pair` both passed. |
| 2 | Pool defaults, per-operation control, removal, and shutdown are usable without lifecycle leaks. | ✗ FAILED | Removal, stale activation, idempotent shutdown, and aggregate driver cleanup pass, but the required capacity default is a runtime no-op (CR-02). A requirement with connection/retry/timeout/**capacity** control is not fully delivered. |
| 3 | Fixed groups run subscription, finite request, and publish over all unique members, preserve provenance/outcomes, and deduplicate only Event IDs in a bounded scope. | ✓ VERIFIED | `RelayGroup` constructs `TaggedMerge` children only on activation, tags before `dedup_lru_by`, and keys the LRU by `Event.id` (`group.rs:302-399`; `operators.rs:157-188`). Focused fixed-group/dedup/partial-outcome tests passed. |
| 4 | Finite and empty-group requests complete deterministically, while partial availability/publish success remains visible. | ✗ FAILED | Default first-EOSE grace and whole timeout tests pass, but the documented `All` condition is incorrect across separate events and the planned group-request → `complete_when` link is absent (CR-01 and missing key link). |
| 5 | Changing relay membership starts additions once, cancels removals once, preserves unchanged members, and treats normalized/reordered/repeated URLs as one membership. | ✓ VERIFIED | Dynamic operations normalize emissions into `BTreeSet` and diff `current` against `next` (`group.rs:598-666`, `735-780`). Focused addition/removal and terminal-race tests passed. |

**Score:** 3/5 roadmap truths verified (0 present, behavior-unverified).

### Plan Must-Have Crosswalk

All plan truths were checked against code and test evidence; the rows below preserve plan-level scope rather than trusting the summaries.

| Plan | Must-have coverage | Verdict | Evidence |
| --- | --- | --- | --- |
| 04-01 T1-T2 | Immutable no-I/O identity; equivalent concurrent lookups share one entry, factory call, and driver. | ✓ VERIFIED | Identity unit table and barrier lookup test passed; identity is parsed before lock/factory and is the sole `HashMap` key. |
| 04-01 T3-T4 | Immutable defaults and isolated relay/operation overrides, including bounded delivery capacity. | ✗ FAILED | Immutability/getter assertions pass, but `operation_capacity` is never operational. This fails both effective-settings truths. |
| 04-01 T5-T6 | Idempotent removal/shutdown, stale activation rejection, one winner in lifecycle races, aggregate cleanup. | ✓ VERIFIED | Generation/termination checks are at activation; removal and shutdown tests prove stale-handle, idempotence, and driver drain behavior. |
| 04-02 T1 | `complete_when` has one activation, two bounded views, and drops the tree on first condition signal. | ✗ FAILED | One-activation sharing is wired, but the biased poll order can starve an already-ready condition behind a permanently-ready downstream. |
| 04-02 T2 | Replay-latest sharing is cold, ref-counted, atomic at join, lag-aware, and resets at zero demand. | ✓ VERIFIED | `SharedView::attach` registers receiver/snapshot together and the named replay-latest test passed. |
| 04-02 T3-T6 | Tagged readiness merge preserves child order; event-only dedup is bounded, first-seen, and activation-local. | ✓ VERIFIED | `TaggedMerge` wraps `StreamMap`; `dedup_lru_by` allocates an LRU inside each returned stream. Unit and Nyquist dedup tests passed. |
| 04-03 T1-T10 | Fixed/dynamic builders are cold; members are unique; tagged non-event outcomes remain observable in readiness order. | ✓ VERIFIED | Group activation is inside `OperationSpec`; `BTreeSet`, `TaggedMerge`, and Event-only extractors establish the flow. Focused fixed-group and partial-provenance tests passed. |
| 04-03 T11-T14 | First-EOSE grace, empty fixed/dynamic behavior, separate timeout, and fused terminal cleanup. | ✗ FAILED | Default grace/timeout and terminal-race paths pass, but documented composable `All` completion is stateless and the specified `complete_when` composition is unwired. |
| 04-03 T15-T25 | Dynamic set diffs, empty transitions, normalized/reordered membership, shared replay-latest demand, and concurrent operations. | ✓ VERIFIED | `BTreeSet` membership diffs add/remove exact children. Named dynamic empty, removal, timeout, and competing-terminal tests passed. |

## Required Artifacts

| Artifact | Expected | Status | Details |
| --- | --- | --- | --- |
| `src/relay/identity.rs` | Validated canonical WebSocket identity | ✓ VERIFIED | 246 substantive lines; public exports are re-exported by `relay/mod.rs`; parses before I/O. |
| `src/relay/pool.rs` | Homogeneous pool, handles, WebSocket factory, aggregate driver | ⚠️ PARTIAL | Substantive and wired, but public `operation_capacity` is not connected to delivery. |
| `src/relay/mod.rs` | Curated identity/pool/group exports | ✓ VERIFIED | Declares modules and re-exports all planned public symbols. |
| `Cargo.toml` / `Cargo.lock` | Direct `url` and `lru` dependencies | ✓ VERIFIED | `identity.rs` uses `url::{Host, Url}` and `operators.rs` uses `lru::LruCache`. |
| `src/streams/operation.rs` | `OperationSpec::complete_when` | ⚠️ PARTIAL | Public method delegates to `factory_complete_when`, but the latter does not guarantee completion progress. |
| `src/streams/operators.rs` | Completion, tagged merge, bounded selective dedup | ⚠️ PARTIAL | `TaggedMerge` and dedup are substantive/wired; `complete_when` has the starvation defect. |
| `src/streams/share.rs` | Ref-counted replay-latest `Shared` | ⚠️ PARTIAL | Replay implementation is wired; source factory executes while internal mutex is held (WR-03). |
| `src/streams/mod.rs` | Public stream exports | ✓ VERIFIED | Re-exports all planned operator/share symbols. |
| `src/relay/group.rs` | Fixed/dynamic groups, provenance, policies, churn | ⚠️ PARTIAL | Core group behavior works, but `All` conditions are stateless and request completion does not use `complete_when`. |
| `src/lib.rs` | Crate-level multi-relay surface documentation | ✓ VERIFIED | Registers `streams` and documents `RelayGroup`/`DynamicRelayGroup`. |

## Key Link Verification

The automated key-link query could not inspect component-name `from` fields (it requires file paths), so these links were traced directly in Rust code.

| From | To | Via | Status | Details |
| --- | --- | --- | --- | --- |
| `RelayPool::relay` | `RelayIdentity` | Parse before lock/factory; canonical map key | ✓ WIRED | `relay_with_config` calls `RelayIdentity::try_new` before `relay_identity_with_config`; `entries: HashMap<RelayIdentity, _>` is queried/inserted there. |
| `WebSocketRelayFactory` | `managed_socket` + `Relay<Nip01Codec<ManagedSocket>>` | One inert relay/driver pair | ✓ WIRED | Factory calls `managed_socket`, wraps it with `Nip01Codec`, and returns its driver as `Driver` (`pool.rs:725-744`). |
| Pooled operation activation | `PoolTermination` | Liveness check and cancellation select | ✓ WIRED | `PooledRelay::guard` checks termination before activation and selects child values against `termination.cancelled()` (`pool.rs:623-670`). |
| `RelayPool::shutdown` | `PoolDriver` | Permanent signal then aggregate drain | ✓ WIRED | Shutdown drains entries/signals children; `PoolDriver` resolves only after shutdown and all registered drivers are removed (`pool.rs:451-480`, `672-723`). |
| `OperationSpec::complete_when` | One activation-local `Shared` generation | Separate downstream/condition views | ✓ WIRED | `operation.rs:129-141` delegates to `factory_complete_when`, which creates two views of one `Shared` source. |
| Replay-latest config | `SharedView::attach` | Receiver and latest snapshot under one generation lock | ✓ WIRED | `share.rs:258-281` subscribes and captures `latest` while holding the generation state. |
| `TaggedMerge` | `StreamMap` | Keyed merge/removal in observed readiness order | ✓ WIRED | `operators.rs:79-145` owns `StreamMap<K, BoxStream<T>>`. |
| `dedup_lru_by` | `lru::LruCache` | Per-returned-stream event key cache | ✓ WIRED | `operators.rs:157-188` allocates `LruCache` inside the stream generator. |
| Relay-group activation | Pool relay and child factories | One lookup/child per unique identity after first poll | ✓ WIRED | Fixed/dynamic `OperationSpec` closures construct children from canonical `BTreeSet` membership. |
| Group child factory | `TaggedMerge` then `dedup_lru_by` | Tag before merge; dedup only `Event.id` | ✓ WIRED | Fixed subscription/request compose in that order (`group.rs:333-399`, `420-478`). |
| `DynamicRelayGroup` | Replay-latest membership | Shared view diffed into keyed merge | ✓ WIRED | Constructor configures replay-latest; dynamic operations consume `membership.events()` and diff it into `TaggedMerge`. |
| Group request | `complete_when` then timeout | Grace/caller condition and outer timeout | ✗ NOT WIRED | `rg complete_when src/relay/group.rs` has no match. Fixed request uses a bespoke loop; dynamic request only applies `.timeout`. |

## Data-Flow Trace (Level 4)

| Artifact | Data variable | Source | Produces real data | Status |
| --- | --- | --- | --- | --- |
| `identity.rs` / `pool.rs` | `RelayIdentity` | Caller URL parsed by `url::Url` | Validated canonical identity | ✓ FLOWING |
| `pool.rs` | Relay operation values | `Relay<Nip01Codec<ManagedSocket>>` child stream | Real managed WebSocket/protocol output when driver is run | ✓ FLOWING |
| `group.rs` fixed operations | `RelayTagged` values | Pooled child operations through `TaggedMerge` | Preserves actual child success/failure values | ✓ FLOWING |
| `group.rs` dynamic operations | Membership and tagged values | Caller-provided membership `OperationSpec` plus pooled child operations | No static fallback; normalized sets drive child lifecycle | ✓ FLOWING |

## Behavioral Spot-Checks

| Behavior | Command | Result | Status |
| --- | --- | --- | --- |
| Formatting and lint cleanliness | `cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` | Exit 0 | ✓ PASS |
| Workspace test suite | `cargo test --all-targets` | 129 library + 10 Phase 04 tests passed | ✓ PASS |
| Canonical identity | `cargo test --lib relay::identity::tests -- --nocapture` | 2 passed | ✓ PASS |
| Concurrent pool reuse | `cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | 1 passed | ✓ PASS |
| Pool shutdown cleanup | `cargo test --lib relay::pool::tests::shutdown_waits_for_all_child_drivers -- --exact --nocapture` | 1 passed | ✓ PASS |
| Shared replay-latest | `cargo test --lib streams::share::tests::replay_latest_is_ref_counted_atomic_and_resets -- --exact --nocapture` | 1 passed | ✓ PASS |
| Fixed group provenance/grace | `cargo test --test phase04_nyquist fixed_request_keeps_partial_failure_provenance_and_finishes_after_grace -- --exact --nocapture` | 1 passed | ✓ PASS |
| Dynamic removal and terminal races | Named Phase 04 removal and competing-terminal tests | 2 passed | ✓ PASS |
| `complete_when` permanently-ready downstream | No regression test exists; direct source trace finds permanent `biased` priority | Not exercised | ✗ FAIL |
| Separate-event `all_conditions` latching | No test exists; `All` is stateless by direct source trace | Not exercised and contradicted by implementation | ✗ FAIL |

## Probe Execution

No phase-declared or conventional `scripts/**/tests/probe-*.sh` probes exist. **SKIPPED (no probes).**

## Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
| --- | --- | --- | --- | --- |
| POOL-01 | 04-01 | Stable normalized identity before background work | ✓ SATISFIED | `RelayIdentity` parsing/serde unit table passed; pool parses before factory. |
| POOL-02 | 04-01 | Equivalent concurrent requests share one logical relay/connection | ✓ SATISFIED | Barrier-raced fake factory test proves one creation/driver. |
| POOL-03 | 04-01 | Pool defaults for connection, retry, timeout, capacity, keep-alive with per-operation control | ✗ BLOCKED | Capacity default is a no-op; test only asserts getters, not delivery behavior. |
| POOL-04 | 04-01 | Remove/shutdown without leaking connections, drivers, timers, demand | ✓ SATISFIED | Stale-handle/removal and aggregate-driver cleanup tests passed. |
| GRUP-01 | 04-03 | Fixed group subscription/request/publish across members | ✓ SATISFIED | Fixed cold fan-out and empty behavior tests passed; all operation builders are present. |
| GRUP-02 | 04-02, 04-03 | Bounded exact-event-ID dedup across available relays | ✓ SATISFIED | LRU is activation-local after tagged merge; first provenance and eviction test passed. |
| GRUP-03 | 04-03 | Provenance and per-relay terminal outcomes remain visible | ✓ SATISFIED | Tagged child outputs precede dedup; partial factory failure/EOSE remains visible in focused test. |
| GRUP-04 | 04-02, 04-03 | Deterministic finite request policy without indefinite waiting | ✗ BLOCKED | Default policy/timeout work, but public composable `All` policy is false across separate events and planned completion operator wiring is absent. |
| GRUP-05 | 04-02, 04-03 | Dynamic additions/removals/unchanged member lifecycle | ✓ SATISFIED | Membership set diffs and named removal/terminal-race tests passed. |
| GRUP-06 | 04-03 | Normalized/reordered/repeated URLs do not duplicate operations/connections | ✓ SATISFIED | `RelayIdentity` plus `BTreeSet` membership; equivalent-membership test and fixed activation test pass. |
| GRUP-07 | 04-03 | Deterministic fixed and dynamic empty behavior | ✓ SATISFIED | Fixed empty completion and open dynamic empty pending behavior covered by unit/Nyquist tests. |

No Phase 04 requirement mapped in `.planning/REQUIREMENTS.md` is orphaned from the plans.

### Decision Coverage

`check.decision-coverage-verify` found **24/24** tracked `04-CONTEXT.md` decisions honored. This is non-blocking and does not supersede the code failures above.

## Test Quality Audit

| Test file | Linked requirements | Active | Skipped | Circular | Assertion level | Verdict |
| --- | --- | ---: | ---: | --- | --- | --- |
| `src/relay/identity.rs` | POOL-01 | 2 | 0 | No | Value | Adequate for canonicalization table. |
| `src/relay/pool.rs` | POOL-02, POOL-03, POOL-04 | 4 | 0 | No | Behavioral/value | POOL-02/04 adequate; POOL-03 insufficient because capacity is only read back. |
| `src/streams/operators.rs` | GRUP-04 | 1 relevant | 0 | No | Behavioral, incomplete edge coverage | Insufficient: no continually-ready-downstream fairness test. |
| `src/streams/share.rs` | GRUP-05 | 1 relevant | 0 | No | Behavioral | Adequate for replay/reset behavior. |
| `tests/phase04_nyquist.rs` | POOL-03, GRUP-01 through GRUP-07 | 10 | 0 | No | Behavioral | Strong coverage of default/group lifecycle paths, but no operation-capacity or separate-event `all_conditions` proof. |

**Disabled requirement tests:** 0. **Circular expected-value generation:** 0. **Insufficient test coverage:** POOL-03 and GRUP-04; direct source inspection confirms both corresponding defects.

## Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
| --- | --- | --- | --- | --- |
| `src/relay/pool.rs` | 26-30, 119-165 | Validated public setting with no runtime consumer | 🛑 BLOCKER | Capacity safety/default contract is illusory (CR-02). |
| `src/streams/operators.rs` | 61-79 | Biased select permanently prioritizes downstream | 🛑 BLOCKER | Completion signal and source cleanup can starve (review WR-01, elevated because it violates a plan must-have). |
| `src/relay/group.rs` | 183-201, 420-478 | Stateless `All` predicate; group request bypasses `complete_when` | 🛑 BLOCKER | Documented request-completion policy and planned key link fail (CR-01). |
| `src/relay/group.rs` | 613-615, 639, 745, 766 | Oversized membership emitted as `ShareError::Lagged { missed: 0 }` | ⚠️ WARNING | Invalid input is misreported as receiver lag; consumers cannot distinguish the cause (WR-02). |
| `src/streams/share.rs` | 258-287 | Caller factory runs while `inner.state` mutex is held | ⚠️ WARNING | A re-entrant factory can self-deadlock; no non-reentrancy contract/test exists (WR-03). |

No `TBD`, `FIXME`, or `XXX` debt markers were found in phase implementation or test files. The review's two blockers and three warnings were all independently evaluated; summaries and review conclusions were not accepted as evidence.

## Human Verification

N/A — this is an infrastructure/foundation phase. The failed behaviors are deterministically observable from source and must be corrected and regression-tested; manual UX testing cannot resolve them.

## Gaps Summary

Phase 04 is not ready to advance. Two roadmap requirements are blocked: **POOL-03** because its advertised capacity setting has no effect, and **GRUP-04** because a documented composable request policy cannot accumulate prior condition matches. The reusable `complete_when` operator also violates its explicit source-cleanup contract under a continually-ready downstream, and group requests never wire through that operator as the plan requires.

The later Phase 5 release-validation goal does not explicitly cover implementation of pool capacity enforcement or group completion semantics, so no gap is deferred.

---

_Verified: 2026-09-06T19:59:38Z_

_Verifier: the agent (gsd-verifier)_
