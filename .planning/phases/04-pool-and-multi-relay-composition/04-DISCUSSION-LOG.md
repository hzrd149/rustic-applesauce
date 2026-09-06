# Phase 4: Pool and Multi-Relay Composition - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-09-06
**Phase:** 4-Pool and Multi-Relay Composition
**Areas discussed:** Relay identity, Pool ownership, Merged outcomes, Group lifecycle

---

## Relay Identity

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Equivalence | Conservative canonicalization; origin only; strict URL identity | Conservative canonicalization ✓ |
| Risky components | Reject credentials/fragments; strip them; preserve all | Reject credentials/fragments ✓ |
| Public identity | Validated normalized newtype; plain string; opaque generated ID | Validated normalized newtype ✓ |
| Path/query boundary | Structural normalization; aggressive semantic normalization; preserve all text | Structural normalization ✓ |

**User's choice:** Recommended conservative and typed identity rules throughout.
**Notes:** `ws` and `wss` remain distinct; meaningful paths and exact query semantics remain identity-bearing.

---

## Pool Ownership

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Driver ownership | Aggregate pool driver; driver per relay; internally spawned drivers | Aggregate pool driver ✓ |
| Defaults | Immutable construction defaults; future-relay updates; live mutable defaults | Immutable construction defaults ✓ |
| Removal | Evict and terminate; wait for idle; cache-only eviction | Evict and terminate ✓ |
| Shutdown | Immediate coordinated termination; graceful drain; configurable modes | Immediate coordinated termination ✓ |

**User's choice:** A pool is a convenience that prevents duplicate relays and drivers. It uses a generic factory for a homogeneous driver strategy and owns one cached relay/driver pair per normalized URL.
**Notes:** Removal or shutdown is explicit application intent to close the relay connection and socket, not merely clear a cache entry.

---

## Merged Outcomes

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Provenance | First-seen relay; later provenance updates; delayed all-source collection | First-seen relay ✓ |
| Dedup scope | Per-activation LRU; time window; capacity plus time | Per-activation LRU ✓ |
| Outcomes | One tagged mixed stream; separate outcome stream; aggregate-only summary | One tagged mixed stream ✓ |
| Publish completion | Per-relay values then completion; values plus summary; summary only | Per-relay values then completion ✓ |
| Composition surface | Public operators plus convenience methods; private operators; operators only | Public operators plus convenience methods ✓ |
| Ordering | Observed arrival; timestamp ordering; relay priority | Observed arrival ✓ |
| Duplicate visibility | Silent; typed diagnostic; configurable | Silent ✓ |
| Selective filtering | NIP-specific enum; generic key filter; two public layers; mixed-stream event recognition | Mixed-stream event recognition ✓ |

**User's choice:** Treat groups as RxJS-style dependency trees. Merge relay-tagged streams and append a smart NIP-01-aware event deduplication filter whose state is atomic to one operation.
**Notes:** The operator filters recognized Nostr events by ID and allows every unknown or non-event value to pass through. A tap before it can observe duplicates.

---

## Group Lifecycle

| Decision | Alternatives considered | Selected |
|----------|-------------------------|----------|
| Fixed activation | Together on first poll; eager readiness; sequential | Together on first poll ✓ |
| Membership completion | Freeze final set; cancel final set; operation-dependent | Freeze final set ✓ |
| Membership failure | Typed error and cancel; error then freeze; ignore | Typed error and cancel ✓ |
| Empty groups | Fixed completes/dynamic waits; all complete; all wait | Fixed completes/dynamic waits ✓ |
| Dynamic requests | Snapshot; track changes; admission deadline | Track changes ✓ |
| Default request completion | First EOSE plus grace; all settle; timeout only | First EOSE plus grace ✓ |
| Completion API | Generic operator plus helpers; policy enum; default only | Generic operator plus helpers ✓ |
| Whole-operation timeout | One group timeout; child cancellations plus timeout; silent completion | One group timeout ✓ |

**User's choice:** Dynamic groups use a shared latest-value relay-set stream. Group subscription and request factories dynamically create, pull, merge, and remove relay operations until their own completion or drop.
**Notes:** Inspection of current Applesauce confirmed `completeWhen`, a default first-EOSE-plus-five-second grace condition, customizable completion operators, and a separate whole-operation timeout. Rustic Applesauce should retain the same compositional distinction using its generic factory operators.

---

## the agent's Discretion

- Exact Rust mechanism for recognizing optional Nostr events in mixed items while preserving order.
- Concrete names, generic bounds, synchronization details, and documented nonzero default capacities.

## Deferred Ideas

- Concrete non-WebSocket/serial pool implementations beyond the generic relay-factory seam.
- Replaceable-event winner filtering beyond exact event-ID deduplication.
