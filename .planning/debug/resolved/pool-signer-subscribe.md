---
status: resolved
trigger: "Issue #4, NIP-46 requests can beat the relay subscription for their replies"
created: 2026-12-22T11:21:02Z
updated: 2026-12-22T12:32:48Z
---

## Reproduction

[Issue #4](https://github.com/hzrd149/rustic-applesauce/issues/4) was reproducible on the #2 head `7c8e797` without any example code. A loopback WebSocket relay received `EVENT` before `REQ` on 56 of 100 new bunker connections. The Iced integration test saw 52 failures in 100 tries.

## Cause

Polling the lazy response stream once starts connection work. It does not tell the caller when a relay has accepted the subscription write. Starting the RPC at this point lets the two writes race. Waiting for only the first connected relay left 42 of 100 late connections out of order in a two-relay trial.

## Fix

Commit `9798b32` on `fix/pool-signer-subscribe` keeps this change separate from the desktop examples.

Use the live query's per-relay `Open` signal after `send_req` completes. Wait for every active relay to open or fail and require at least one successful subscription. Keep early events in the bounded stream and preserve the ordinary authentication, deduplication and reconnect handling. The readiness signal does not depend on receiving EOSE.

Keep the synchronous custom-pool API as the default. The asynchronous hook also works through a connection adapter with a custom publish method. Closing a listener cancels its pending work, and later callers get a fresh session.

## Verification

- No out-of-order writes across 1,000 fresh connections and 1,000 pairs with a delayed relay. All 10 trials with one healthy and one stalled WebSocket opened successfully.
- 2,370 Rust tests, four doctests and the pinned API inventory passed. The eight new lifecycle tests also passed 192 repeated runs across four thread counts.
- All 51 Iced tests passed against this branch in an isolated checkout. The stalled-handshake test passed 100 repeat runs.
- Formatting, strict Clippy and the zero-miss LLVM checks passed. All 101,514 lines, 15,192 functions and 113,988 regions were covered. The separate benchmark check covered all 190 lines, 42 functions and 249 regions.
