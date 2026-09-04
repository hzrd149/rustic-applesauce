---
phase: 03-typed-single-relay-operations
verified: 2026-09-04T17:45:45Z
status: gaps_found
score: 5/9 must-haves verified
behavior_unverified: 0
overrides_applied: 1
overrides:
  - must_have: "A live subscription resends exactly one REQ in each new connection epoch and does not automatically retry a relay-declared CLOSED operation."
    reason: "D-06/D-09 supersede automatic epoch resubscription with one atomic activation per transport session; reconciled ROADMAP criterion 2 and NIP1-03 require typed transport termination and explicit retry/repeat reconstruction."
    accepted_by: "user via Phase 3 discussion D-09"
    accepted_at: "2026-09-04T00:00:00Z"
re_verification:
  previous_status: gaps_found
  previous_score: 7/8
  gaps_closed:
    - "Stale epoch-resend contract reconciled to D-06/D-09; accepted override applied."
  gaps_remaining: []
  regressions:
    - "Public subscribe/request send invalid empty-filter REQs."
    - "Public finite-request cleanup is deferred past EOSE delivery."
    - "Admitted operations silently complete when their reply view ends abnormally."
decision_coverage: { honored: 22, total: 22, not_honored: [] }
gaps:
  - truth: "Public typed subscription/request APIs only send structurally valid NIP-01 REQ messages."
    status: failed
    reason: "Empty filters serialize and send as [REQ,id], although the decoder rejects this shape."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "to_json (135-141), subscribe (839-857), and request_attempt (940-955) do not reject empty filters."
    missing:
      - "Return a concrete typed invalid-input error before view/demand allocation."
      - "Prevent ClientMessage::Req from encoding zero filters and test all public paths."
  - truth: "A finite request attempts CLOSE and releases demand as part of delivering terminal EOSE."
    status: failed
    reason: "The public generator yields EOSE before returning, retaining CloseReqOnDrop and demand until another poll or drop."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "Lines 993-995 defer cleanup across yield; the immediate-CLOSE test uses test-only legacy_request."
      - path: "README.md"
        issue: "The documented request loop breaks on EOSE while retaining the request binding."
    missing:
      - "Perform terminal cleanup before exposing EOSE."
      - "Test Relay::request immediately after the EOSE poll, without next() or drop."
  - truth: "Admitted subscription, request, and publish operations never turn abnormal reply-view closure into successful completion."
    status: failed
    reason: "All three public loops fall through when relay_events() returns None; admitted publish can complete normally without OK or a typed indeterminate outcome."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "Loops at 876, 973, and 1137 emit no error after event-view exhaustion."
    missing:
      - "Represent unexpected event-view exhaustion as a typed terminal error."
      - "Map post-admission publish exhaustion to indeterminate and test all three operations."
  - truth: "Dropping or completing a REQ operation promptly releases demand and attempts best-effort CLOSE."
    status: failed
    reason: "Drop cleanup works, but normal public finite-request EOSE completion depends on an extra poll/drop."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "CloseReqOnDrop remains alive across RequestEvent::Eose delivery."
    missing:
      - "Complete cleanup before returning the terminal public EOSE item."
---

# Phase 3: Typed Single-Relay Operations Verification Report

**Phase Goal:** Consumers can subscribe, make finite requests, and publish against one relay with typed routing, completion, retry, and cancellation semantics.
**Verified:** 2026-09-04T17:45:45Z
**Status:** gaps_found
**Re-verification:** Yes — prior contract gap closed; runtime regressions found

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Required client messages encode valid NIP-01 and typed relay messages decode/route correctly. | ✗ FAILED | Valid forms work, but public typed APIs accept zero filters and emit an invalid `['REQ', id]` shape rejected by their own decoder. |
| 2 | Historical automatic epoch resend is superseded by atomic activation and explicit reconstruction. | PASSED (override) | D-06/D-09 override accepted by the user; ROADMAP and NIP1-03 now carry the reconciled contract. |
| 3 | Current atomic live subscriptions use fresh IDs, exact routing, typed transport termination, and explicit reconstruction. | ✓ VERIFIED | `subscribe` is view-before-send and exact-ID filtered; concurrent activation and fresh-retry tests pass. |
| 4 | Finite requests complete at EOSE/timeout with prompt cleanup. | ✗ FAILED | Deadline behavior passes, but public EOSE delivery precedes CLOSE and lease release. |
| 5 | Publish yields correlated typed success/failure without ambiguous convenience replay. | ✗ FAILED | OK/parent paths work, but reply-view exhaustion after admission silently completes instead of yielding indeterminate. |
| 6 | Dropping or completing REQ operations promptly releases their tree and attempts one CLOSE. | ✗ FAILED | Drop works; public finite EOSE retains cleanup until another poll/drop. |
| 7 | Factories are inert/reusable and retry/repeat construct fresh attempts while preserving values. | ✓ VERIFIED | Public operator implementation and behavioral tests pass. |
| 8 | Shared execution is bounded, exposes lag, shares one overlapping child, and cancels on final drop. | ✓ VERIFIED | Focused sharing lifecycle test passes. |
| 9 | Public exports/docs expose typed operations, timeouts, diagnostics, cancellation, and replay risk. | ✓ VERIFIED | Canonical exports and four doctests pass; legacy public `req` remains a warning. |

**Score:** 5/9 truths verified (includes 1 override; 0 behavior-unverified)

### Required Artifacts

| Artifact | Status | Details |
|---|---|---|
| `src/relay/protocol.rs` | ⚠️ PARTIAL | Substantive/wired, but contains all three blocking input/terminal defects. |
| `src/streams/operation.rs` | ✓ VERIFIED | Lazy first-poll activation and lease ownership are substantive. |
| `src/streams/operators.rs` | ✓ VERIFIED | Timeout/retry/repeat/tap/share are wired and tested. |
| `src/streams/read.rs` | ✓ VERIFIED | Substantive bounded-source/factory documentation. |
| `src/relay/mod.rs`, `src/streams/mod.rs`, `src/lib.rs` | ✓ VERIFIED | Canonical APIs are exported and compile. |
| `README.md` | ⚠️ PARTIAL | Substantial, but break-on-EOSE usage exposes delayed cleanup. |

The artifact query mis-parses bracketed `exports` arrays as one symbol; manual public-symbol inspection supersedes those false negatives.

### Key Links and Data Flow

| Link | Status | Evidence |
|---|---|---|
| subscribe → event view/send_req | ✓ WIRED | View opened before admission; fresh exact ID filtering. |
| CloseReqOnDrop → close_req | ⚠️ PARTIAL | Once-only drop wiring works; public EOSE sequencing is late. |
| request → whole-operation timeout | ✓ WIRED | Activation-scoped timeout does not reset on EVENT. |
| retry/repeat → fresh activate | ✓ WIRED | Distinct state verified behaviorally. |
| share → bounded active child | ✓ WIRED | Lag and final-drop behavior tested. |
| publish → correlated OK | ⚠️ PARTIAL | Real OK data flows; source exhaustion bypasses typed termination. |
| README retry warning → operator | ✓ WIRED | Compiling explicit opt-in example warns of duplicates. |

### Behavioral Spot-Checks / Quality Gates

| Command | Result | Status |
|---|---|---|
| `cargo test --all-targets` | 100 passed; 0 failed/ignored | ✓ PASS |
| `cargo test --doc` | 4 passed | ✓ PASS |
| `cargo fmt --all -- --check` | exit 0 | ✓ PASS |
| `cargo clippy --all-targets -- -D warnings` | exit 0 | ✓ PASS |

No Phase 3 probes are declared.

### Requirements Coverage

| Requirement | Status | Evidence |
|---|---|---|
| NIP1-01 | ✗ BLOCKED | Public typed paths permit an invalid zero-filter REQ. |
| NIP1-02 | ✓ SATISFIED | Exact routing and relay diagnostics work. |
| NIP1-03 | ✓ SATISFIED (override) | Atomic activation contract is implemented and reconciled. |
| NIP1-04 | ✗ BLOCKED | EOSE does not complete/release resources as part of delivery. |
| NIP1-05 | ✗ BLOCKED | Reply-view exhaustion can erase an admitted publish outcome. |
| NIP1-06 | ✗ BLOCKED | Drop cleanup works; EOSE completion cleanup is not prompt. |
| NIP1-07 | ✓ SATISFIED | Convenience publish never retries; explicit retry is risk-documented. |

All NIP1-01 through NIP1-07 appear in phase PLAN frontmatter; none are orphaned.

### Test Quality Audit

| Area | Active/Skipped | Assertion | Verdict |
|---|---|---|---|
| Codec/routing | active / 0 | behavioral/value | Missing empty public REQ cases |
| Finite completion | active / 0 | behavioral | Misleading immediate-CLOSE test targets `legacy_request`; public test performs the extra poll |
| Publish outcomes | active / 0 | behavioral/value | Missing reply-view exhaustion case |
| Factory operators | active / 0 | behavioral/lifecycle | Strong |

No disabled tests or circular fixture generation were found. The green suite does not exercise the three failing paths.

### Anti-Patterns, Decisions, and Human Verification

- 🛑 Invalid empty public REQ encoding/admission.
- 🛑 Cleanup sequenced after yielded EOSE.
- 🛑 Reply-view exhaustion treated as successful completion.
- ⚠️ Public `Relay::req`/`ReqEvent` retain a weaker legacy contract.
- No unreferenced `TBD`, `FIXME`, or `XXX` markers found.
- Decision coverage gate: 22/22 CONTEXT decisions honored (advisory).
- Human verification: none; this foundation phase and its failures are deterministically testable.
- Deferred items: none; later phases do not specifically own these single-relay correctness defects.

### Gaps Summary

The D-06/D-09 contract mismatch is closed and its accepted override is applied. Phase 3 still misses its goal because public operations admit invalid empty REQs, delay finite EOSE cleanup past the terminal value, and silently complete admitted operations when their reply view ends. These block NIP1-01, NIP1-04, NIP1-05, and NIP1-06 despite all current quality gates passing.

---

_Verified: 2026-09-04T17:45:45Z_
_Verifier: the agent (gsd-verifier)_
