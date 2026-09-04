---
phase: 03-typed-single-relay-operations
verified: 2026-09-04T16:30:34Z
status: gaps_found
score: 7/8 must-haves verified
behavior_unverified: 0
overrides_applied: 0
overrides:
  - must_have: "A live subscription resends exactly one REQ in each new connection epoch and does not automatically retry a relay-declared CLOSED operation."
    reason: "Phase 3 discussion decisions D-06 and D-09 intentionally supersede automatic epoch resubscription with one atomic activation per transport session; the reconciled ROADMAP criterion 2 and NIP1-03 require typed terminal transport loss and explicit retry or repeat reconstruction."
    accepted_by: "user via Phase 3 discussion D-09"
    accepted_at: "2026-09-04T00:00:00Z"
decision_coverage:
  honored: 22
  total: 22
  not_honored: []
gaps:
  - truth: "A live subscription resends exactly one REQ in each new connection epoch and does not automatically retry a relay-declared CLOSED operation."
    status: failed
    reason: "The implemented subscription is intentionally atomic to one transport session. Any terminal parent event yields RelayOperationError::Transport and terminates; no epoch/reconnect path sends another REQ. This directly contradicts ROADMAP success criterion 2 and NIP1-03. CONTEXT D-06/D-09 says it supersedes those contracts, but ROADMAP success criteria are non-negotiable during verification and no accepted verification override exists."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "Relay::subscribe sends one REQ at activation (lines 869-873) and terminates on parent terminal/operation-finished events (lines 886-889), with no reconnect or epoch resend loop."
      - path: "README.md"
        issue: "Lines 121-122 explicitly document session-atomic behavior and say reconnecting does not reconstruct the operation."
    missing:
      - "Either implement exactly one REQ resend per new connection epoch, or formally update ROADMAP.md and REQUIREMENTS.md and add an accepted override for the superseded contract before re-verification."
---

# Phase 3: Typed Single-Relay Operations Verification Report

**Phase Goal:** Consumers can subscribe, make finite requests, and publish against one relay with typed routing, completion, retry, and cancellation semantics.
**Verified:** 2026-09-04T16:30:34Z
**Status:** gaps_found
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Required NIP-01 client messages encode and typed EVENT, EOSE, CLOSED, NOTICE, and OK messages decode and route correctly. | ✓ VERIFIED | Structural codec and relay-diagnostic tests exist and are active; exact ID filtering is implemented in `src/relay/protocol.rs:891-902` and `:1161-1169`. `codec_rejects_every_invalid_phase_three_shape` and concurrent routing tests are substantive behavioral tests. |
| 2 | A live subscription resends exactly one REQ per new connection epoch and does not retry CLOSED. | ✗ FAILED | `Relay::subscribe` sends one REQ once (`src/relay/protocol.rs:869-873`) and terminates on transport termination (`:886-889`). README explicitly says reconnect does not reconstruct (`README.md:121-122`). No override exists for ROADMAP criterion 2/NIP1-03. |
| 3 | A finite request emits events and completes at EOSE or its whole-operation timeout, including a silent relay. | ✓ VERIFIED | `request_with_timeout` wraps the entire atomic attempt (`src/relay/protocol.rs:923-933`); exact paused-time `request_deadline_covers_events_until_eose` passed, proving EVENT does not reset the timer. |
| 4 | Publishing yields a correlated typed acknowledgement or typed admission, timeout, cancellation, transport, or indeterminate outcome without ambiguous convenience replay. | ✓ VERIFIED | Exact event-ID matching and failure classification at `src/relay/protocol.rs:1131-1168`; focused publish failure and no-replay tests passed. Convenience uses only `publish_attempt(...).timeout(...)`, no retry/repeat wrapper. |
| 5 | Dropping or completing an admitted REQ operation promptly releases its local tree, attempts one bounded best-effort CLOSE, and excludes stale emissions. | ✓ VERIFIED | Armed/attempted guard at `src/relay/protocol.rs:1232-1269`; exact live cleanup test passed. CLOSED disarms cleanup and terminates normally. |
| 6 | Operation factories are inert/reusable and retry/repeat build fresh attempts while retry retains earlier successful values. | ✓ VERIFIED | `OperationSpec` activation operators are public; protocol tests assert distinct IDs/state on retry and operator tests cover first-poll activation and child disposal. |
| 7 | Shared operation execution is bounded, reports typed lag, shares one child only during overlap, and cancels the child on last-view drop. | ✓ VERIFIED | `SharedOperationSpec` config uses immediate reset policies (`src/streams/operators.rs:174-200`); exact `shared_factory_is_inert_bounded_and_last_drop_cancels_child` passed with lag and last-drop assertions. |
| 8 | Public exports and docs expose the typed operations, timeout policies, diagnostics, cleanup, and explicit publish retry risk. | ✓ VERIFIED | `relay/mod.rs`, `streams/mod.rs`, and `lib.rs` expose canonical APIs. Four rustdoc tests passed. README lines 117-220 document first-poll demand, EOSE/CLOSED, CLOSE, diagnostics, timeouts, cancellation, and duplicate-risk retry. |

**Score:** 7/8 truths verified (0 present, behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/relay/protocol.rs` | Typed codec, operations, outcomes, routing, cleanup | ✓ VERIFIED | Substantive implementation and active tests; manually confirmed public types/functions. The generic artifact checker falsely reported bracketed export arrays as one symbol. |
| `src/streams/operation.rs` | Reusable operation factory API | ✓ VERIFIED | Public `OperationSpec` with timeout/retry/repeat/tap/share composition. |
| `src/streams/operators.rs` | Fresh-attempt operators and bounded sharing | ✓ VERIFIED | Substantive, exported through `streams/mod.rs`, behaviorally tested. |
| `src/streams/read.rs` | Factory/execution and bounded-source contracts | ✓ VERIFIED | Public typed bounded-source vocabulary and documentation. |
| `src/relay/mod.rs` | Curated relay exports and compiling examples | ✓ VERIFIED | Explicit exports; doctests pass. |
| `src/streams/mod.rs` | Curated operator exports | ✓ VERIFIED | `OperationSpec`, `SharedOperationSpec`, retry/repeat/timeout/tap and sharing exports present. |
| `src/lib.rs` | Canonical module reachability | ✓ VERIFIED | Public `relay`, `streams`, and `transport` modules compile. |
| `README.md` | Consumer lifecycle and replay-risk guidance | ✓ VERIFIED | Complete single-relay examples and risk statements; doctest-covered equivalents compile. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| `Relay::subscribe` | `TypedRelaySocket::relay_events/send_req` | View-before-send, fresh ID exact filter | ✓ WIRED | Lines 857-873 and 891-902. |
| `CloseReqOnDrop` | `TypedRelaySocket::close_req` | Admission-armed, once-only guard | ✓ WIRED | Lines 1232-1269; exact cleanup tests pass. |
| `Relay::request` | factory timeout | Whole atomic attempt | ✓ WIRED | Lines 916-933; paused-time test passes. |
| retry/repeat | fresh `OperationSpec::activate` | Child reconstruction | ✓ WIRED | Active operator/protocol tests prove distinct activation state. |
| `OperationSpec::share` | `SharedOperationSpec`/bounded `Shared` | Immediate ref-count reset and typed lag | ✓ WIRED | Lines 174-200 and exact sharing test. |
| `Relay::publish` | exact `RelayMessage::Ok` | View-before-send/event-ID correlation | ✓ WIRED | Lines 1090-1168; concurrent acknowledgement test active. |
| README risky retry | public retry operator | Explicit opt-in warning | ✓ WIRED | README lines 211-217; rustdoc example compiles. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| Subscription/request operations | EVENT/EOSE/CLOSED | Bounded `TypedRelaySocket::relay_events()` view | Yes, exact operation ID filtering | ✓ FLOWING |
| Relay diagnostics | NOTICE/decode errors | Shared relay event source | Yes, one relay-scoped view | ✓ FLOWING |
| Publish | OK accepted/message | Bounded relay event view after local EVENT admission | Yes, exact immutable event ID filtering | ✓ FLOWING |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Subscription inertness/routing/cleanup | `cargo test --lib relay::protocol::tests::live_subscription_traces_inert_factory_to_exact_cleanup -- --exact` | 1 passed | ✓ PASS |
| Whole-request non-resetting deadline | `cargo test --lib relay::protocol::tests::request_deadline_covers_events_until_eose -- --exact` | 1 passed | ✓ PASS |
| Publish typed failure phases | `cargo test --lib relay::protocol::tests::publish_failure_phase_is_typed_and_indeterminate_after_admission -- --exact` | 1 passed | ✓ PASS |
| Convenience no-replay / explicit retry | `cargo test --lib relay::protocol::tests::convenience_publish_never_replays_but_explicit_retry_can -- --exact` | 1 passed | ✓ PASS |
| Bounded sharing and last-drop cancellation | `cargo test --lib streams::operators::tests::shared_factory_is_inert_bounded_and_last_drop_cancels_child -- --exact` | 1 passed | ✓ PASS |
| Public documentation | `cargo test --doc` | 4 passed | ✓ PASS |
| Formatting/lints | `cargo fmt --all -- --check`; `cargo clippy --all-targets -- -D warnings` | exit 0 | ✓ PASS |

The orchestrator separately reports `cargo test --all-targets` passed with 100 tests.

### Probe Execution

No Phase 3 probe scripts are declared; not applicable.

### Requirements Coverage

| Requirement | Status | Evidence |
|---|---|---|
| NIP1-01 | ✓ SATISFIED | Typed encode/decode implementation and structural test table. |
| NIP1-02 | ✓ SATISFIED | Exact per-ID subscription routing plus relay-scoped diagnostics. |
| NIP1-03 | ✗ BLOCKED | Required per-new-epoch automatic REQ resend is intentionally absent. |
| NIP1-04 | ✓ SATISFIED | EOSE completion and whole-operation default/override timeout tests. |
| NIP1-05 | ✓ SATISFIED | Exact OK correlation and typed terminal outcomes. |
| NIP1-06 | ✓ SATISFIED | Once-only best-effort CLOSE, drop isolation, and fused termination tests. |
| NIP1-07 | ✓ SATISFIED | Convenience publishing sends once; post-admission loss is indeterminate; only explicit retry replays. |

No Phase 3 requirements are orphaned from the plans.

### Threat Mitigation Verification

- Malformed/oversized protocol shapes are rejected by typed decoding tests without panics.
- Exact activation/event identifiers prevent cross-routing under concurrent interleaving.
- Fan-out and shared operation delivery remain bounded and expose lag explicitly.
- Request deadlines cover chatty and silent relays without resetting on EVENT.
- Cleanup is nonblocking, local, admission-scoped, and once-only.
- Publish post-admission loss is indeterminate and the convenience path has no implicit retry.
- Untrusted relay text is returned as data, not logged by library code; README warns consumers to escape it.
- Cargo dependencies and lockfile were unchanged by the phase.

The Plan 03 prohibition (convenience publish must not silently replay after ambiguous admission) is deterministically enforced by `convenience_publish_never_replays_but_explicit_retry_can`, which passed.

### Test Quality Audit

| Test Area | Linked Req | Active | Skipped | Circular | Assertion Level | Verdict |
|---|---|---:|---:|---|---|---|
| Protocol codec/routing | NIP1-01/02/03/06 | Yes | 0 | No | Behavioral/value | Strong |
| Request deadlines/completion | NIP1-04/06 | Yes | 0 | No | Behavioral, paused-time | Strong |
| Publish correlation/failure/replay | NIP1-05/07 | Yes | 0 | No | Behavioral/value | Strong |
| Factory sharing/retry | NIP1-03/04 | Yes | 0 | No | Behavioral/lifecycle | Strong |

No `#[ignore]`, debt markers, fixture-generating circular oracle, or disabled requirement test was found in the Phase 3 files.

### Anti-Patterns Found

No `TBD`, `FIXME`, `XXX`, `TODO`, `HACK`, placeholder, empty-handler, or hardcoded-output stub was found in the modified production/doc files. The legacy direct request/publish helpers remain test-only and do not replace the public Phase 3 path.

### Decision Coverage

All 22 trackable CONTEXT.md decisions are honored by shipped artifacts. This is advisory and does not override the contradictory roadmap/requirement contract.

### Human Verification Required

N/A — core-library phase with no user-facing visual or external-service UX; all implemented behaviors are programmatically testable. No behavior-dependent truth lacks an active behavioral test.

### Deferred Items

None. Later Phases 4 and 5 do not specifically promise to resolve the Phase 3 epoch-resubscription contract mismatch.

### Gaps Summary

The implementation is coherent and well-tested under the session-atomic design selected in CONTEXT D-06/D-09, but the authoritative ROADMAP and REQUIREMENTS still promise automatic per-epoch live-subscription resubmission. Because code, docs, and tests deliberately implement the opposite behavior and no accepted override exists, Phase 3 cannot pass goal verification. Resolve the product-contract mismatch by implementing epoch resubmission or formally amending/overriding the roadmap requirement, then re-verify.

---

_Verified: 2026-09-04T16:30:34Z_
_Verifier: the agent (gsd-verifier)_
