---
phase: quick-261222-gz4
plan: 01
subsystem: examples
tags: [nostr, iced, desktop, nip46, outbox]
requirements-completed: [QUICK-ICED-OUTBOX]
affects: [examples/outbox_iced, examples/outbox_feed/model.rs, examples/outbox_feed/avatars.rs, .github/workflows/ci.yml]
base: 99cac3a9367907d9623572c25fef466707676d53
signer: a9e5031b32fddf9f1308ef6070eaff269a0e725e
reader: 0fa6df4e68784e18051f64e10d9b7a07ae413605
retry: 9d82234338413826c7fa429335eb2c048e6f11a8
checks: 95da125bdb96af45689dd1d29e139c0004de345c
implementation: 57114bd5b6848f342eb23af24b0b54fe8268889e
completed: 2026-12-22
duration: 42min
status: complete
---

# Native Iced outbox reader

The `example/outbox-iced` branch stacks directly on [PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3). The Tauri example is separate. This branch adds a standalone Rust 2024 crate with its own lockfile. It changes no library code.

Run `cargo run --locked` from `examples/outbox_iced`. Add `-- --pubkey NPUB` for direct public reading or `-- --check` to open a hidden window, check its dimensions and exit offline. The normal window starts signed out. A QR code or a bunker URI asks a NIP-46 signer for one fresh kind 27235 proof. The app verifies the proof locally and discards the pairing. It never publishes a post. The dedicated signer pool waits for the reply subscription before making the first request. The related library race belongs to [issue #4](https://github.com/hzrd149/rustic-applesauce/issues/4) in its own worktree.

`examples/outbox_iced/src/session.rs` connects an Iced subscription to the shared feed using Tokio watch channels. Changing limits or pausing preserves the current session. Sign-out drops its demand and cancels outstanding thumbnails. Visible profiles use the shared bounded photo loader and fall back to initials. Image hosts see the reader machine's network address. `examples/outbox_iced/src/reader.rs` controls the timeline, people, filters, saved notes and relay inspection. Only the theme and explicitly saved public notes persist. Bookmarks are plain JSON per public key. The only shared model changes are two deserialization derives used when reopening bookmarks.

The first version retained initials indefinitely after a temporary network outage. A paused-time test reproduced it. The shared thumbnail policy now also controls how long Iced holds decoded images. Its existing 30-second clock expires misses after a minute and successes after 15 minutes. Only visible profiles request fresh images through the same bounded queue.

## Verification

| Check | Local result |
| --- | --- |
| Real read-only session | 744 follows, 250 notes, 12 routes and seven connected relays in the captured session. All 16 visible feed portraits loaded. |
| Native app | 51 tests passed, including signed loopback relays, native controls at several window sizes, cancellation, bookmark recovery and avatar loading. The hidden native window opened and exited successfully. |
| Remote signer | The controlled NIP-46 signer exercised both pairing paths, denial, timeouts, cancellation, wrong keys and replayed proofs. No personal signer was used. |
| Native LLVM coverage | Rust 1.100.1 recorded 3,238 of 3,238 lines, 295 of 295 functions and 3,753 of 3,753 regions in `examples/outbox_iced/src`, including startup and tests. |
| Shared example | All 44 browser example Rust tests and the offline check passed. LLVM covered all 3,424 lines, 445 functions and 3,546 regions. |
| Tooling | Rustfmt, strict Clippy and actionlint passed. The isolated Linux CI job uses Xvfb for the hidden window. |

The ordinary application connected to public relays on macOS. A separate test executable encountered local socket errors on outbound connections. The automated suite uses deterministic local relays. No system access settings changed. The live shots came from the Iced simulator rendering the application's widgets off-screen with real public data. Keep the reader's identity and pairing information out of images. No desktop capture is needed.
