# Phase 3: Typed Single-Relay Operations - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-09-04
**Phase:** 03-Typed Single-Relay Operations
**Areas discussed:** Live subscription lifecycle, finite request completion and factory composition, publish outcomes, routing and diagnostics

---

## Live Subscription Lifecycle

| Decision | Options considered | Selected |
|----------|--------------------|----------|
| EOSE | Emit and stay live; hide it; complete | Emit and stay live |
| Transport loss | Resubscribe with diagnostic; resubscribe silently; terminate | Terminate atomic operation |
| Relay `CLOSED` | Emit reason and complete; terminal error; stay open | Emit reason and complete |
| Drop cleanup | Best-effort `CLOSE`; guaranteed queued `CLOSE`; no `CLOSE` | Best-effort `CLOSE` and prompt release |

**User's choice:** Live streams are atomic operations. Resubscription must be explicit through an RxJS `repeat()`/`retry()` equivalent.
**Notes:** This conflicts with existing automatic epoch-resubscription wording and must be reconciled during planning.

---

## Finite Request Completion and Factory Composition

| Decision | Options considered | Selected |
|----------|--------------------|----------|
| EOSE | Emit then complete; silent completion; terminal summary | Emit then complete |
| Timeout window | After transport admission; from first poll; after first response; whole wait to EOSE | From subscription through EOSE |
| Timeout result | Typed event; terminal stream error; silent completion | Terminal stream error |
| Timeout configuration | Relay default plus override; required every call; fixed library value | Relay default plus override |
| Reusable composition | Closure factory; `pipe` API; cloneable operation specification | Cloneable inert operation specification |
| Retry visibility | RxJS-style suppression; every attempt error; buffer attempts | RxJS-style suppression |

**User's choice:** Use reusable factory-based primitives for consumer APIs and their internal composition. Each subscription creates a fresh atomic pull-based stream.
**Notes:** We verified that generic Rust `Stream` has no clone/reset contract. Concrete cloneable streams and `cycle()` do not provide a general restart/error-retry contract; hiding reconstruction in `Clone` would still be a factory with surprising semantics.

---

## Publish Outcomes

| Decision | Options considered | Selected |
|----------|--------------------|----------|
| Matching `OK` | Typed acknowledgement; silent acceptance/error rejection; `Result` only | Typed acknowledgement then completion |
| Missing `OK` | Composed default timeout; wait forever; local admission is success | Composed default timeout |
| Loss before `OK` | Indeterminate error; automatic retry; local admission is success | Indeterminate terminal error |
| Explicit retry | Named resend policy only; unrestricted generic retry; never reconstruct | Unrestricted generic retry |

**User's choice:** Convenience methods supply safe compositions, but consumers may modify them or build behavior themselves from public primitives.
**Notes:** Default publish does not replay after an indeterminate loss. Explicit consumer retry remains allowed and its duplicate risk must be documented.

---

## Routing and Diagnostics

| Decision | Options considered | Selected |
|----------|--------------------|----------|
| `NOTICE` | Relay diagnostics only; every operation; both | Relay diagnostics only |
| Invalid relay message | Diagnose and continue; terminate connection; ignore | Diagnose and continue |
| Typed message source | Public typed source; private plus taps; raw frames only | Public typed source |
| Lower-layer terminal failure | Concrete error in every operation; generic operation error; silent completion | Concrete typed terminal error |

**User's choice:** Operations filter a public shared decoded source. The socket cannot and should not track every downstream subscription.
**Notes:** The initial proposal for globally diagnosing unmatched IDs was rejected because it would require inappropriate downstream-operation awareness in the shared socket/source.

---

## Codex's Discretion

- Exact public factory/operator names and concrete Rust type shapes.
- Exact default timeout durations.
- Detailed typed enum organization consistent with the locked propagation boundaries.

## Deferred Ideas

None.
