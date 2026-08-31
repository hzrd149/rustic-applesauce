# Phase 1: Stream Contracts and Client Surface - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-08-31
**Phase:** 1-Stream Contracts and Client Surface
**Areas discussed:** Public stream vocabulary, Operation and demand semantics, Outcome and completion model, Bounded delivery and shutdown

---

## Public Stream Vocabulary

Considered a minimal contract surface, the full prototype surface, and public primitives without operators. The user selected the minimal surface in a dedicated `streams` module, renamed the package/import identity to Rustic Applesauce, and preferred general reusable vocabulary. Further discussion selected externally implementable capability-specific traits, retained `Source` and `Sender` initially, and required minimal stable methods. The later bounded-delivery discussion refined this: `Sender` is not part of Phase 1's consumer-facing atomic operation API.

## Operation and Demand Semantics

Considered cloneable cold-operation recipes, shared cloned operations, and single-use Rust streams. After comparing RxJS Observables with JavaScript async generators and Rust `Stream`, the user selected single-use operations plus explicit bounded sharing for multiple listeners. A generic first-poll lease wrapper was selected over relay coupling or documentation-only semantics; activation failure is typed and terminal, and completion permanently fuses the wrapper.

## Outcome and Completion Model

Considered a universal outcome enum, generic `Result<T, E>`, and separate channels. The discussion separated primitive delivery errors from layer-specific lifecycle and protocol outcomes. The user selected reported-and-continuing bounded lag, with a strict terminate-on-lag adapter and separate latest-value semantics. Terminal errors complete only their local operation scope, allowing group composition to preserve child failures as nonterminal outcomes. Primitive cancellation is represented by drop only.

## Bounded Delivery and Shutdown

The initial `Sender` saturation question exposed that atomic consumer operations should not accept repeated inputs. The user chose to defer duplex sending to the relay backend layer. Invalid capacity returns a typed construction error. Shared drivers use immediate permanent shutdown, while operation drop cancels only the individual action. A synchronous idempotent shutdown signal plus awaiting the explicitly owned driver confirms cleanup.

## Codex's Discretion

- Exact names beyond the locked general vocabulary.
- Private channel APIs and queue mechanics.
- Selective crate-root re-exports within the minimal-surface constraint.

## Deferred Ideas

- Public duplex/backend sending capability, to be decided in Phase 2 if custom backend needs justify it.
- Public multicast, replay, and pipe operators, pending demonstrated downstream need.
