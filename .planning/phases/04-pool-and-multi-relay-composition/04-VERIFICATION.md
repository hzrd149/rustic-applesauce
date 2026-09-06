---
phase: 04-pool-and-multi-relay-composition
verified: 2026-09-06T21:00:34Z
status: passed
score: 5/5 must-haves verified
covered_files:
  - .planning/REQUIREMENTS.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-01-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-01-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-02-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-02-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-03-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-03-SUMMARY.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-04-PLAN.md
  - .planning/phases/04-pool-and-multi-relay-composition/04-04-SUMMARY.md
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
covered_digest: "v1:sha256:0954b13c79efc2f121f115f6ca2b2ab8eb2e66be9ca34c9ff0cdd84cfecdbc10"
behavior_unverified: 0
overrides_applied: 0
decision_coverage:
  honored: 24
  total: 24
  not_honored: []
re_verification:
  previous_status: gaps_found
  previous_score: 3/5
  gaps_closed:
    - "Pool defaults apply a bounded operation-delivery capacity while retaining per-operation control"
    - "The public complete_when operator drops its shared upstream tree when the first condition signal arrives"
    - "Finite group requests support composable completion policies and connect group requests to complete_when before the outer timeout"
  gaps_remaining: []
  regressions: []
---

# Phase 4: Pool and Multi-Relay Composition Verification Report

**Phase Goal:** Consumers can reuse normalized relay connections and run observable, deduplicated operations across fixed or changing relay groups.

**Verified:** 2026-09-06T21:00:34Z

**Status:** passed

**Re-verification:** Yes — after gap closure

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
| --- | --- | --- | --- |
| 1 | Equivalent relay URLs normalize to one stable identity and concurrent lookups return one logical relay backed by one managed connection before background work. | ✓ VERIFIED | `RelayIdentity::try_new` canonicalizes before the pool lock/factory, and `HashMap<RelayIdentity, _>` is the only entry index (`identity.rs:47-99`, `pool.rs:399-450`). The barrier-raced `concurrent_equivalent_lookups_share_one_pair` test passed. |
| 2 | Consumers can apply defaults and per-operation controls, remove a relay, and shut down without lifecycle leaks. | ✓ VERIFIED | `PooledRelay::guard` is common to all five operation builders and constructs the capacity-bounded shared boundary (`pool.rs:584-714`); lag maps to `PooledRelayError::Lagged`. Named capacity and aggregate-driver shutdown tests passed. |
| 3 | Fixed groups run subscription, finite request, and publish over unique members; events are bounded-deduplicated while provenance and per-relay outcomes remain visible. | ✓ VERIFIED | Fixed builders create tagged child operations only when activated, merge them with `TaggedMerge`, then extract only `Event.id` for `dedup_lru_by` (`group.rs:516-667`). Cold activation, dedup/provenance, and partial-outcome/grace tests passed. |
| 4 | Finite and empty-group requests complete deterministically while partial relay availability and publish success remain visible. | ✓ VERIFIED | `ActiveGroupRequestCondition` latches nested `All` predicates per activation (`group.rs:198-277`). Fixed and dynamic request sources compose `complete_when` before the outer `timeout` (`group.rs:577-631`, `847-887`); separate-event latching, fixed/dynamic pipeline, and terminal-race tests passed. |
| 5 | Changing membership starts additions once, cancels removals once, preserves unchanged members, and normalizes reordered/repeated URLs. | ✓ VERIFIED | Dynamic operations normalize membership into `BTreeSet` and diff it into a keyed `TaggedMerge` (`group.rs:736-824`, `905-982`). Named open-empty and removal tests passed. |

**Score:** 5/5 roadmap truths verified (0 present, behavior-unverified).

### Plan Must-Have Crosswalk

| Plans | Must-have scope | Verdict | Evidence |
| --- | --- | --- | --- |
| 04-01 | Identity parsing/serde, one-entry concurrent pooling, immutable effective config, lifecycle races, stale handles, and aggregate driver cleanup. | ✓ VERIFIED | `identity.rs` validates before I/O; `pool.rs` linearizes entry admission and guards every activation. Identity, concurrent lookup, removal/recreation, shutdown, and full-suite tests passed. |
| 04-02 | One activation shared by downstream/completion views, replay-latest, readiness merge, and activation-local bounded selective dedup. | ✓ VERIFIED | `OperationSpec::complete_when` delegates to `factory_complete_when`; the operator builds two `SharedView`s over one `Shared` generation (`operation.rs:129-141`, `operators.rs:36-106`). Fairness, drop, replay-latest, merge, and LRU tests passed. |
| 04-03 | Cold fixed/dynamic builders, tag-before-dedup, deterministic empty behavior, membership diffs, normalized membership, and fused terminal cleanup. | ✓ VERIFIED | Group source construction remains inside `OperationSpec` activators, uses `BTreeSet` for membership, and retains `RelayTagged` outcomes. Phase Nyquist lifecycle/dedup/churn tests passed. |
| 04-04 | Runtime-effective capacity, fair completion arbitration, activation-local nested latches, and `complete_when` before timeout for fixed/dynamic requests. | ✓ VERIFIED | Closure commits `2e84fca` and `2292209` are present. The specific capacity, fairness, distinct-event latching, fixed/dynamic pipeline, dynamic-dedup, and terminal-cleanup tests all passed in this verification. |

## Required Artifacts

| Artifact | Expected | Status | Details |
| --- | --- | --- | --- |
| `src/relay/identity.rs` | Validated canonical WebSocket identity | ✓ VERIFIED | Substantive public type with parse, display, serde, error, and canonicalization-table coverage. Re-exported from `relay/mod.rs`. |
| `src/relay/pool.rs` | Homogeneous pool, controls, bounded operation guard, and aggregate driver | ✓ VERIFIED | `operation_capacity` is captured per handle, consumed by `ShareConfig::new`, and `ShareError::Lagged` is mapped to a typed pooled error. |
| `src/streams/operation.rs` and `src/streams/operators.rs` | Public completion composition and bounded stream operators | ✓ VERIFIED | Public composition reaches a single `Shared` source with two views; completion gets priority after initial downstream progress, preventing starvation. |
| `src/streams/share.rs` | Ref-counted replay-latest sharing | ✓ VERIFIED | Joining view subscribes and snapshots latest state while holding one generation lock (`share.rs:258-281`); focused replay-latest test passed in full suite. |
| `src/relay/group.rs` | Fixed/dynamic groups, tagged outcomes, latching policies, completion ordering | ✓ VERIFIED | All request paths use tag → bounded event-ID dedup → completion observer → outer timeout; active condition state is private to each activation. |
| `src/relay/mod.rs`, `src/streams/mod.rs`, `src/lib.rs` | Curated public surface and documentation | ✓ VERIFIED | Modules and all Phase 04 symbols are exported; four crate doctests passed. |
| `Cargo.toml` / `Cargo.lock` | Direct `url` and `lru` dependencies | ✓ VERIFIED | Direct dependencies are declared and are used by identity parsing and LRU deduplication. |
| `tests/phase04_nyquist.rs` | Public-API regression coverage | ✓ VERIFIED | 14 black-box Phase 04 integration tests passed. |

## Key Link Verification

`verify.key-links` cannot analyze plans whose `from` values are Rust symbols rather than file paths; all 15 links were manually traced in live code.

| From | To | Via | Status | Details |
| --- | --- | --- | --- | --- |
| `RelayPool::relay` | `RelayIdentity` | Parse before lock/factory; canonical map key | ✓ WIRED | `relay_with_config` calls `RelayIdentity::try_new` before `relay_identity_with_config`; entries use `HashMap<RelayIdentity, _>`. |
| `WebSocketRelayFactory` | managed socket and typed relay | One inert matched pair | ✓ WIRED | `managed_socket` feeds `Nip01Codec::new` then `Relay::with_config` (`pool.rs:870-884`). |
| Pooled activation | `PoolTermination` | Pre-activation and selected liveness checks | ✓ WIRED | `guard` checks status and selects its child against `termination.cancelled()` (`pool.rs:651-714`). |
| `RelayPool::shutdown` | `PoolDriver` | Permanent signal then aggregate drain | ✓ WIRED | Shutdown terminates all entries; `PoolDriver` retains every registered driver until shutdown plus child drain (`pool.rs:481-505`, `753-845`). |
| `PoolConfig::operation_capacity` | Pooled activation | Bounded delivery and typed lag | ✓ WIRED | Captured in `PooledRelay`, supplied to `ShareConfig::new`, and maps `ShareError::Lagged` to `PooledRelayError::Lagged`. |
| `OperationSpec::complete_when` | activation-local shared source | Two views, one child activation | ✓ WIRED | Delegates to `factory_complete_when`, which constructs two views of one local `Shared` source. |
| `factory_complete_when` | completion progress/teardown | Completion wins after initial downstream progress | ✓ WIRED | Completion branch has priority after one downstream item; named continuously-ready regression passed. |
| Replay-latest config | `SharedView::attach` | Atomic subscription/snapshot | ✓ WIRED | The receiver registration and optional latest snapshot are taken under the generation lock. |
| `TaggedMerge` | `StreamMap` | Keyed readiness merge | ✓ WIRED | `TaggedMerge` owns `StreamMap<K, BoxStream<T>>` and tags child output (`operators.rs:124-181`). |
| `dedup_lru_by` | `lru::LruCache` | Activation-local extracted-event cache | ✓ WIRED | An LRU is allocated inside each returned stream generator (`operators.rs:185-212`). |
| Group child factories | `TaggedMerge` then `dedup_lru_by` | Tag before merge; dedup only event IDs | ✓ WIRED | Fixed and dynamic subscribe/request paths retain all non-event outcomes and deduplicate only `RequestEvent::Event` / `SubscriptionEvent::Event`. |
| `DynamicRelayGroup` | replay-latest membership | Shared membership then set diff | ✓ WIRED | Constructor configures replay-latest; operations diff `BTreeSet` membership into keyed children. |
| Fixed and dynamic requests | `complete_when` then timeout | Policy observer before fused outer deadline | ✓ WIRED | Both `request_with_options` implementations call `complete_when` and then `map_completion_error(...).timeout(...)`. |

## Data-Flow Trace (Level 4)

| Artifact | Data variable | Source | Produces real data | Status |
| --- | --- | --- | --- | --- |
| Pool identity/handle | `RelayIdentity` and relay pair | Caller URL parsed by `url::Url`; factory creates managed WebSocket relay | Validated identity and real typed relay/driver pair | ✓ FLOWING |
| Pool operation guard | Child operation values | Actual typed relay operation through `Shared` | Values/lifecycle errors flow through a capacity-bounded view with typed lag | ✓ FLOWING |
| Fixed group | `RelayTagged` child values | Per-member pooled operation streams | Actual per-relay values/errors retain origin; event IDs only are deduplicated | ✓ FLOWING |
| Dynamic group | Membership plus tagged values | Caller-provided membership operation plus pooled children | Normalized set emissions add/remove actual child operations; no static fallback | ✓ FLOWING |

## Behavioral Spot-Checks

| Behavior | Command | Result | Status |
| --- | --- | --- | --- |
| Canonical identity/inert validation | `cargo test --lib relay::identity::tests -- --nocapture` | 2 passed | ✓ PASS |
| Concurrent normalized pool reuse | `cargo test --lib relay::pool::tests::concurrent_equivalent_lookups_share_one_pair -- --exact --nocapture` | 1 passed | ✓ PASS |
| Runtime capacity and per-operation override | `cargo test --test phase04_nyquist pool_operation_capacity_is_runtime_effective_and_overridable -- --exact --nocapture` | 1 passed | ✓ PASS |
| Completion fairness/one-tree drop | `cargo test --lib streams::operators::tests::complete_when_ready_condition_cannot_starve_behind_ready_downstream -- --exact --nocapture` | 1 passed | ✓ PASS |
| Separate-event activation-local `All` | `cargo test --test phase04_nyquist group_all_condition_is_activation_local_across_separate_events -- --exact --nocapture` | 1 passed | ✓ PASS |
| Completion before outer timeout | `cargo test --test phase04_nyquist group_requests_use_complete_when_before_outer_timeout -- --exact --nocapture` | 1 passed | ✓ PASS |
| Fixed fan-out/dedup/provenance | Named Phase 04 Nyquist fixed-group, dedup, and grace tests | 3 passed | ✓ PASS |
| Dynamic membership removal/open-empty | Named Phase 04 Nyquist removal and open-empty tests | 2 passed | ✓ PASS |
| Whole workspace quality | `cargo test --all-targets && cargo test --doc && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` | 132 unit + 14 integration + 4 doc tests passed; format and Clippy clean | ✓ PASS |

## Probe Execution

No phase-declared or conventional `scripts/**/tests/probe-*.sh` probe exists. **SKIPPED (no probes).**

## Requirements Coverage

| Requirement | Source plan(s) | Status | Evidence |
| --- | --- | --- | --- |
| POOL-01 | 04-01 | ✓ SATISFIED | Canonical identity table and parse-before-factory code path passed. |
| POOL-02 | 04-01 | ✓ SATISFIED | Barrier-raced lookup test proves one logical entry/factory/driver. |
| POOL-03 | 04-01, 04-04 | ✓ SATISFIED | Capacity is runtime-effective and overload returns typed lag; immutable override test passed. |
| POOL-04 | 04-01 | ✓ SATISFIED | Stale-handle/recreation and aggregate driver shutdown tests passed. |
| GRUP-01 | 04-03 | ✓ SATISFIED | Cold fixed subscribe/request/publish builders fan out once per unique member. |
| GRUP-02 | 04-02, 04-03 | ✓ SATISFIED | Bounded LRU preserves first provenance and re-emits after eviction. |
| GRUP-03 | 04-03 | ✓ SATISFIED | Tagged partial factory failure and EOSE remain observable in fixed-request test. |
| GRUP-04 | 04-02, 04-03, 04-04 | ✓ SATISFIED | Fair completion, activation-local composite latching, grace, and outer timeout order are directly tested. |
| GRUP-05 | 04-02, 04-03 | ✓ SATISFIED | Dynamic set diff starts/removes exactly changed members and preserves others. |
| GRUP-06 | 04-03 | ✓ SATISFIED | `RelayIdentity` plus `BTreeSet` prevent reordered/repeated/equivalent members from duplicating work. |
| GRUP-07 | 04-03 | ✓ SATISFIED | Fixed empty completes; open dynamic empty stays pending then responds to later membership. |

No Phase 04 requirement is orphaned from plan frontmatter. `REQUIREMENTS.md` still has pre-verification checkbox/traceability labels for several Phase 04 IDs; those metadata labels are stale, but implementation evidence above satisfies every mapped requirement.

### Decision Coverage

`check.decision-coverage-verify` found **24/24** tracked `04-CONTEXT.md` decisions honored. This is non-blocking and clean.

## Test Quality Audit

| Test file | Linked requirements | Active | Skipped | Circular | Assertion level | Verdict |
| --- | --- | ---: | ---: | --- | --- | --- |
| `src/relay/identity.rs` | POOL-01 | 2 | 0 | No | Value | Canonicalization, rejection, display, and serde rows asserted. |
| `src/relay/pool.rs` | POOL-02, POOL-03, POOL-04 | 5 relevant | 0 | No | Behavioral/value | Concurrency, typed lag, stale activation, and driver cleanup asserted. |
| `src/streams/operators.rs` | GRUP-02, GRUP-04 | 5 relevant | 0 | No | Behavioral/value | Continuously-ready starvation regression and LRU behavior asserted. |
| `src/relay/group.rs` | GRUP-01 through GRUP-07 | 8 relevant | 0 | No | Behavioral/value | Latching, empty, membership, and terminal behavior asserted. |
| `tests/phase04_nyquist.rs` | POOL-03, GRUP-01 through GRUP-07 | 14 | 0 | No | Behavioral | Public-API fixtures exercise capacity, provenance, completion, timeout, and churn. |

Disabled requirement tests: 0. Circular expected-value generation: 0. No test-quality blocker found.

## Anti-Patterns Found

No `TBD`, `FIXME`, `XXX`, placeholder, disabled-test, hardcoded-rendered-data, or empty-implementation blocker was found in Phase 04 implementation or requirement-linked tests. The apparent empty match arms in stream polling are deliberate pending/empty-child handling, not rendered or discarded output.

### Advisory (New Scope, Unevidenced)

None. The re-verification anti-pattern scan found no new-scope concern requiring an advisory. The three previous blockers were on files modified after the prior verification and are closed by executable evidence.

## Human Verification

N/A — infrastructure/foundation phase with no user-facing elements. Every behavior-dependent truth has direct passing test evidence; no manual UAT item remains.

## Gaps Summary

None. The previous capacity, completion-fairness, and group-condition/pipeline gaps are closed. No later-phase deferral was used.

---

_Verified: 2026-09-06T21:00:34Z_

_Verifier: the agent (gsd-verifier)_
