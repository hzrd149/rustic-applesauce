---
phase: 04-pool-and-multi-relay-composition
reviewed: 2026-09-06T19:55:17Z
depth: standard
files_reviewed: 12
files_reviewed_list:
  - Cargo.toml
  - Cargo.lock
  - src/relay/identity.rs
  - src/relay/pool.rs
  - src/relay/group.rs
  - src/relay/mod.rs
  - src/streams/operation.rs
  - src/streams/operators.rs
  - src/streams/share.rs
  - src/streams/mod.rs
  - src/lib.rs
  - tests/phase04_nyquist.rs
findings:
  critical: 2
  warning: 3
  info: 0
  total: 5
status: issues_found
---

# Phase 04: Code Review Report

**Reviewed:** 2026-09-06T19:55:17Z
**Depth:** standard
**Files Reviewed:** 12
**Status:** issues_found

## Summary

The Phase 04 pool, group, and stream-composition surface was reviewed in context, including its public operation contracts and test coverage. The implementation compiles and its current tests pass, but two advertised behaviors are not implemented correctly: composite `All` request conditions do not retain prior matches, and the advertised bounded pool operation-delivery setting is only stored and returned. Additional lifecycle/error-reporting paths can starve completion, misreport an invalid membership update as receiver lag, or deadlock while invoking caller code under the share-state lock.

## Critical Issues

### CR-01: `all_conditions` does not remember previously satisfied conditions (BLOCKER)

**File:** `src/relay/group.rs:183-201`

**Issue:** The public documentation promises that `All` completes once every nested condition “has matched at least once,” but `GroupRequestCondition::matches` re-evaluates every predicate only against the current event. A request with `all_conditions([predicate_for_eose, predicate_for_event])` can therefore never complete when those predicates are satisfied by separate relay events. The request loop at lines 456-460 relies on this stateless result, so this is observable behavior rather than a documentation-only mismatch.

**Fix:** Keep activation-local condition state and latch each nested condition once it succeeds. For example, build a recursive `ConditionState` alongside `GroupRequestCondition`, update it for every event, and make `All` return true only after all child states have latched. Add a test where two predicates match two different request events.

### CR-02: Pool operation capacity is validated but never bounds delivery (BLOCKER)

**File:** `src/relay/pool.rs:26-30`

**Issue:** `PoolConfig::operation_capacity` is presented as the bounded operation-delivery default, validated at lines 143-145, and exposed through a builder/getter, but it is never consumed when constructing a relay, pooled operation, or delivery stream. Changing `with_operation_capacity` has no runtime effect, so callers cannot obtain the documented bounded backpressure behavior and an apparent safety setting is silently ignored.

**Fix:** Store this as `Capacity` after validation and thread it into the pooled operation delivery mechanism so every configured operation has an actual bounded queue/fan-out boundary with observable lag. If no such boundary belongs in the pool API, remove this public setting and its documentation rather than accepting a no-op configuration.

## Warnings

### WR-01: A permanently ready downstream can prevent `complete_when` from ever observing its condition (WARNING)

**File:** `src/streams/operators.rs:61-79`

**Issue:** The `biased` select always polls `downstream` before `completion`. If downstream is continuously ready, the condition view is never polled, even after it has received its first successful signal. This violates `complete_when`’s completion contract and can leave source demand and its lease alive indefinitely.

**Fix:** Use an activation-local fairness mechanism (for example, alternate the priority after each ready branch) so each view is polled when both are ready; add a test with an always-ready downstream and an already-ready completion signal.

### WR-02: Oversized dynamic membership is reported as fabricated lag

**File:** `src/relay/group.rs:613-615`

**Issue:** A membership emission exceeding the configured member bound is converted to `ShareError::Lagged { missed: 0 }`. No receiver lag occurred, and a zero-missed lag report is nonsensical. Consumers cannot distinguish invalid/oversized membership from genuine bounded-delivery loss; the same fabricated error is repeated at lines 639, 745, and 766.

**Fix:** Add a distinct group-level terminal variant such as `GroupOperationError::TooManyMembers { capacity, actual }` (or a dedicated membership validation error) and emit it for these checks. Preserve `ShareError::Lagged` only for errors received from the shared membership view.

### WR-03: `Shared` invokes arbitrary source factories while holding its internal mutex (WARNING)

**File:** `src/streams/share.rs:258-287`

**Issue:** `SharedView::attach` holds `inner.state` while calling the user-provided `factory` at line 286. The factory has no documented non-reentrancy restriction and can synchronously interact with the same `Shared` value (or acquire another lock that in turn does), causing an unrecoverable lock-order/self-deadlock. It also unnecessarily serializes demand attachment behind arbitrary caller work.

**Fix:** Install an initializing generation/receiver under the mutex, release the mutex, then invoke the factory and start its task; synchronize completion of initialization so concurrent views join the same generation. At minimum, document and enforce a non-reentrant factory contract, though avoiding user callbacks under the lock is the robust solution.

---

_Reviewed: 2026-09-06T19:55:17Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
