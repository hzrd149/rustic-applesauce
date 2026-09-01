---
phase: 01-stream-contracts-and-client-surface
verified: 2026-09-01T15:02:40Z
status: gaps_found
score: 3/5 must-haves verified
behavior_unverified: 0
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 2/5
  gaps_closed:
    - "Direct Nip01Codec operations now subscribe before sampling the current open epoch."
    - "Managed lifecycle waits now register Notify futures before rechecking shutdown and demand predicates."
    - "A saturated best-effort REQ CLOSE now escalates to driver shutdown and typed cancellation."
    - "Formatting, all-target, doctest, and warnings-denied Clippy gates pass."
  gaps_remaining: []
  regressions:
    - "Multiplex does not forward relay_events_with_open_epoch, discarding the already-open epoch snapshot."
    - "REQ startup records a sampled epoch although the epoch-agnostic send may run on a replacement epoch."
gaps:
  - truth: "A consumer receives distinct lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes rather than panics or ambiguous stream termination."
    status: failed
    reason: "REQ startup can report an Opened epoch that did not carry the send and can resend the same REQ after a reconnect race."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "Lines 624-628 sample current_epoch, call epoch-agnostic send_req, then label success with the sampled epoch; lines 640-644 can resend."
      - path: "src/transport/connection.rs"
        issue: "ManagedSocket::send at lines 584-590 waits for whichever epoch is open instead of binding the write to the sampled epoch."
    missing:
      - "An epoch-bound request send or a send result returning the actual carrying epoch."
      - "A deterministic reconnect-race test proving exactly one REQ and a matching emitted epoch."
  - truth: "The compiled public crate exposes only the v0.1 client stream, WebSocket, NIP-01 relay, pool, and group surface; deferred experiments are absent."
    status: failed
    reason: "The retained public Multiplex composition loses the already-open epoch snapshot, so a later request or publish can wait forever."
    artifacts:
      - path: "src/relay/protocol.rs"
        issue: "TypedRelaySocket for Multiplex implements relay_events only (lines 493-502) and inherits the None snapshot default (lines 398-402)."
    missing:
      - "Forward relay_events_with_open_epoch through Multiplex while mapping its stream."
      - "Already-open request and publish tests using Relay<Multiplex<Nip01Codec<ManagedSocket>>>."
---

# Phase 1: Stream Contracts and Client Surface Verification Report

**Phase Goal:** Consumers have a small client-only crate surface whose inert operation values, typed outcomes, bounded delivery, and deterministic driver control make resource behavior explicit.
**Verified:** 2026-09-01T15:02:40Z
**Status:** gaps_found
**Re-verification:** Yes — after gap-closure plan 01-15 and code review

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|---|---|---|
| 1 | Construct/clone is inert; poll/drop visibly acquires/releases demand. | ✓ VERIFIED | Primitive and concrete tests cover inert construction, first-poll activation, independent leases, exact release, and fusion. |
| 2 | Lifecycle, protocol, timeout, cancellation, lag, saturation, and invalid-configuration outcomes remain typed and unambiguous. | ✗ FAILED | REQ startup can emit an old sampled epoch after the send crossed a reconnect, then resend on the replacement `Opened`. |
| 3 | Slow consumers cannot indefinitely block shared work and bounded loss is explicit. | ✓ VERIFIED | Independent bounded receivers, missed counts, recovery, strict fusion, and managed lag tests pass. |
| 4 | A consumer can stop a driver deterministically from every lifecycle state. | ✓ VERIFIED | Register-then-recheck waits exist in dormant, connecting, backoff, open, and keep-alive paths; lifecycle tests pass. |
| 5 | The compiled public crate is a usable client-only surface and excludes deferred experiments. | ✗ FAILED | Pruning/build gates pass, but `Multiplex` drops the current-epoch snapshot and can strand an operation on an open connection. |

**Score:** 3/5 truths verified (0 behavior-unverified)

### Required Artifacts

| Artifact | Expected | Status | Details |
|---|---|---|---|
| `src/streams/operation.rs` | Lazy operation contract | ✓ VERIFIED | Substantive, exported, tested. |
| `src/streams/read.rs`, `src/streams/multicast.rs` | Bounded typed delivery | ✓ VERIFIED | Substantive, wired, tested. |
| `src/streams/driver.rs` | Permanent shutdown contract | ✓ VERIFIED | Substantive and tested. |
| `src/transport/connection.rs` | Managed lifecycle and epochs | ⚠ PARTIAL | Wait races are fixed; high-level send is still epoch-agnostic. |
| `src/relay/protocol.rs` | Typed NIP-01 operations and wrappers | ✗ FAILED | Multiplex snapshot forwarding and reconnect-race epoch binding are absent. |
| Cargo registries and facade | Client-only compiled surface | ✓ VERIFIED | One binary; deferred store/model/server/Unix/JSONL/NAK implementations remain absent. |
| `README.md` | Accurate contracts | ⚠ PARTIAL | Compiles, but wrapper/reconnect correctness is overstated. |

### Key Link Verification

| From | To | Via | Status | Details |
|---|---|---|---|---|
| operation poll/drop | demand lease | activation/RAII | ✓ WIRED | Exact release and fusion tested. |
| bounded broadcast | consumers | `StreamError::Lagged` | ✓ WIRED | Loss/recovery tested. |
| `ManagedSocket` | `Nip01Codec` | atomic subscription handshake | ✓ WIRED | Direct stable-epoch path works. |
| `Nip01Codec` | `Multiplex` | typed event wrapper | ✗ NOT WIRED | Wrapper omits `relay_events_with_open_epoch`; default returns `None`. |
| sampled epoch | REQ write | `send_req` | ✗ NOT WIRED | Success does not prove which epoch carried the frame. |
| REQ drop | driver teardown | saturated `try_send` then shutdown | ✓ WIRED | Surviving observers receive cancellation. |
| shutdown/demand | lifecycle waits | register then recheck | ✓ WIRED | Prior lost-wakeup windows are closed. |

### Data-Flow Trace (Level 4)

| Artifact | Data | Source | Produces Real Data | Status |
|---|---|---|---|---|
| `Nip01Codec<ManagedSocket>` | events/current epoch | WebSocket driver/latest state | Yes in stable paths | ✓ FLOWING |
| `Multiplex<Nip01Codec<ManagedSocket>>` | current epoch | wrapped socket | Snapshot discarded | ✗ DISCONNECTED |
| REQ startup during reconnect | emitted `Opened.epoch` | pre-send snapshot | May differ from carrying transport | ✗ DISCONNECTED |

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|---|---|---|---|
| Full targets | `cargo test --all-targets` | 58 library tests pass; 0 ignored; binary target passes | ✓ PASS |
| Rustdoc | `cargo test --doc` | 2 pass | ✓ PASS |
| Format/lints | `cargo fmt --all -- --check`; `cargo clippy --all-targets -- -D warnings` | Pass | ✓ PASS |
| Direct already-open operations | full-suite named tests | Stable direct request/publish pass | ✓ PASS |
| Multiplex already-open operations | test enumeration/code trace | No tests; snapshot defaults to `None` | ✗ FAIL |
| REQ reconnect race | test enumeration/code trace | No test; sampled epoch is not bound to send | ✗ FAIL |

### Probe Execution

No standalone probe scripts are declared or present.

### Requirements Coverage

| Requirement | Source Plans | Status | Evidence |
|---|---|---|---|
| STRM-01 | 01-01, 12-14 | ✓ SATISFIED | Inert primitive/concrete behavior tested. |
| STRM-02 | 01-01, 12-14 | ✓ SATISFIED | Poll/drop demand RAII tested. |
| STRM-03 | 01-01/02/03/09, 12-15 | ✗ BLOCKED | `Opened` can name the wrong epoch and REQ can duplicate across reconnect. |
| STRM-04 | 01-02, 12-14 | ✓ SATISFIED | Bounded loss behavior tested. |
| STRM-05 | 01-03, 12-15 | ✓ SATISFIED | Race-safe waits and shutdown/cancellation tests pass. |
| REL-01 | 01-04 through 15 | ✗ BLOCKED | Pruning passes, but retained Multiplex composition can hang. |
| REL-02 | 01-02/09, 12-14 | ✓ SATISFIED | Invalid configuration/setup is typed and tested. |

All seven Phase 1 requirement IDs are claimed by PLAN frontmatter and mapped to Phase 1 in `.planning/REQUIREMENTS.md`; none is orphaned.

### Test Quality Audit

| Area | Linked Req | Active | Skipped | Assertion | Verdict |
|---|---|---:|---:|---|---|
| operation | STRM-01/02 | 4 | 0 | Behavioral | PASS |
| bounded delivery | STRM-03/04, REL-02 | 10+ | 0 | Behavioral/value | PASS |
| managed lifecycle | STRM-03/05 | 14+ | 0 | Behavioral | PASS for repaired paths |
| direct protocol | STRM-03, REL-01 | 9 | 0 | Behavioral/value | INSUFFICIENT: stable direct codec only |
| Multiplex/reconnect boundary | STRM-03, REL-01 | 0 | 0 | None | BLOCKER |

Disabled requirement tests: 0. Circular patterns: 0. Passing direct-codec tests do not exercise the public Multiplex wrapper or reconnect between snapshot and send admission.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|---|---:|---|---|---|
| `src/relay/protocol.rs` | 493 | wrapper omits atomic override | 🛑 Blocker | Already-open snapshot erased. |
| `src/relay/protocol.rs` | 624 | sampled epoch labeled as send epoch | 🛑 Blocker | False lifecycle data and duplicate REQ. |
| `src/transport/connection.rs` | 584 | epoch-agnostic send | 🛑 Blocker | Protocol cannot bind write to reported epoch. |

No disabled tests or unreferenced `TBD`, `FIXME`, or `XXX` markers were found in modified production files.

### Decision Coverage

All 18 trackable context decisions are honored by shipped artifacts. This warning-only heuristic does not supersede runtime defects.

### Human Verification Required

N/A — infrastructure/foundation phase. Failures are programmatically determinable and require regressions, not subjective UAT.

### Deferred Items

None. Phase 2 depends on epoch-correct lifecycle behavior and Phase 3 builds operations on this surface; neither explicitly defers these Phase 1 contract defects.

### Gaps Summary

Plan 15 closed all previously reported gaps and restored the complete quality suite. Phase 1 still fails because `Multiplex` discards the atomic current-epoch snapshot and REQ startup does not bind a write to the epoch it reports. Both gaps are structured above for `$gsd-plan-phase 01 --gaps`.

---

_Verified: 2026-09-01T15:02:40Z_
_Verifier: the agent (gsd-verifier)_
