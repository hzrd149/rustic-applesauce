---
phase: 01-stream-contracts-and-client-surface
reviewed: 2026-09-01T15:22:51Z
depth: standard
files_reviewed: 16
files_reviewed_list:
  - Cargo.toml
  - README.md
  - src/demos/mod.rs
  - src/demos/relay_common.rs
  - src/demos/relay_websocket.rs
  - src/lib.rs
  - src/main.rs
  - src/relay/mod.rs
  - src/relay/protocol.rs
  - src/streams/driver.rs
  - src/streams/mod.rs
  - src/streams/multicast.rs
  - src/streams/operation.rs
  - src/streams/read.rs
  - src/transport/connection.rs
  - src/transport/mod.rs
findings:
  critical: 2
  warning: 0
  info: 0
  total: 2
status: issues_found
---

# Phase 01: Code Review Report

**Reviewed:** 2026-09-01T15:22:51Z
**Depth:** standard
**Files Reviewed:** 16
**Status:** issues_found

## Summary

The Phase 01 client surface was re-reviewed after the epoch-bound request gap closure, with focused tracing through `src/relay/protocol.rs` and `src/transport/connection.rs`. The Multiplex snapshot forwarding and REQ admission fixes address the two prior findings, and the formatting, all-target test, doctest, and warnings-denied Clippy gates pass. Two remaining lifecycle correctness defects can still terminate valid operations or permanently stop a shared backend.

## Narrative Findings (AI reviewer)

## Critical Issues

### CR-01: Publish startup remains unbound to the sampled connection epoch

**Classification:** BLOCKER

**File:** `src/relay/protocol.rs:765-787`

**Issue:** The gap fix added epoch-bound admission only for REQ. `publish` still samples `current_epoch`, discards its value, and calls the epoch-agnostic `send_event`. For `ManagedSocket`, that send independently waits for whichever epoch is open and can therefore succeed on a replacement transport after the sampled epoch disconnects. The already-subscribed event stream still contains the old epoch's `Disconnected` event; because `sent` is now true, lines 785-787 report `connection lost before publish acknowledgement` and terminate before the replacement transport's valid `OK` can arrive. The operation can thus claim failure after the event was actually published, encouraging caller retries and duplicate publication.

**Fix:** Add an epoch-bound publish method parallel to `send_req_at_epoch` (or a generic epoch-bound typed send) that returns the carrying epoch. Track `sent_epoch`, and only treat a disconnection as terminal when its epoch matches `sent_epoch`. Treat `Stale`/`NotOpen` as transition outcomes and retry on the next distinct `Opened` epoch. Add a deterministic sample-to-admission reconnect test that asserts one EVENT, one `Sent`, and acceptance of the matching replacement-epoch acknowledgement.

### CR-02: The cleanup guard can shut down the backend when no REQ was admitted

**Classification:** BLOCKER

**File:** `src/relay/protocol.rs:669-674, 818-825`

**Issue:** `CloseReqOnDrop` is installed before capability validation or any successful REQ admission. Every early return therefore attempts `close_req`, including an unsupported multiple-filter request and a terminal initial send error. If that best-effort CLOSE returns `NotOpen`, `Saturated`, or another error, the guard permanently invokes `shutdown` on the shared socket even though no subscription was ever opened and there is nothing to clean up. A single invalid or failed operation can consequently cancel unrelated live users of the same backend. The shutdown escalation is valid only after a REQ may have reached a relay.

**Fix:** Arm the cleanup guard only after a successful `send_req`/`send_req_at_epoch` acknowledgement, or store an `armed` flag that becomes true on first successful admission and make `Drop` a no-op while unarmed. Perform capability checks before constructing the guard. Add tests proving unsupported filters and pre-admission send failures neither emit CLOSE nor call backend shutdown, while a successfully admitted request still preserves the existing saturated-cleanup escalation.

---

_Reviewed: 2026-09-01T15:22:51Z_
_Reviewer: the agent (gsd-code-reviewer)_
_Depth: standard_
