---
phase: quick-261222-gyz
plan: 01
subsystem: examples
tags: [nostr, tauri, desktop, sigport, outbox]
requirements-completed: [QUICK-OUTBOX-TAURI]
affects: [examples/outbox_feed, examples/outbox_tauri, tools/parity/outbox, .github/workflows/ci.yml]
base: 99cac3a9367907d9623572c25fef466707676d53
implementation: f1cb29377afc54dbbf281f36add2c61e28f33ade
screenshots: d99791c13e45a446830b321a2a8931ee40427cb0
completed: 2026-12-22
duration: 42min
status: complete
---

# Outbox in a Tauri window

`example/outbox-tauri` stacks directly on [PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3). The Iced implementation and the library change for [issue #4](https://github.com/hzrd149/rustic-applesauce/issues/4) have their own branches. This branch changes no library code.

Run `cargo run --locked` from `examples/outbox_tauri`. The app starts signed out. Sign in read-only with a public npub or use Sigport with a remote signer. Only the theme and explicitly saved public notes persist. Pairing is confined to the sign-in page. The shared thumbnail loader requests public HTTPS images directly, so the image hosts see the reader machine's network address.

The browser and desktop share the Rust reader in `examples/outbox_feed/reader.rs` and the UI. Each provides a small JavaScript transport. The desktop uses native commands, with a single pending snapshot per window and immediate cancellation on navigation. No HTTP listener runs in the app. The standalone workspace in `examples/outbox_tauri/Cargo.toml` keeps Tauri dependencies out of the library.

## Verification

| Check | Local result |
| --- | --- |
| Read-only session | 744 follows, 250 notes, nine connected relays out of 12 routes, and real profile photos. Verified persistence after restarting, live pause and resume, relay inspection and sign-out. |
| Native | 24 reader and eight desktop Rust tests passed. The release macOS app passed three consecutive `--check` runs in isolated WebViews with signed loopback data. |
| Browser | All 47 Rust example tests, the signed offline check and 16 Chromium tests passed. V8 covered every first-party UI and transport source range. |
| Coverage | Rust 1.100.1 and LLVM covered all 462 desktop lines, 75 functions and 568 regions, including the build script. The shared example covered 3,528 lines, 464 functions and 3,697 regions. |
| Tooling | Both manifests passed rustfmt and strict Clippy. The workflow passed actionlint. |
| Screenshots | Four [app-rendered PNGs](https://github.com/hzrd149/rustic-applesauce/tree/d99791c13e45a446830b321a2a8931ee40427cb0) matched the published bytes. The logged-in views omit the account header. |

The real profile was read-only. Signer tests used a controlled signer and a synthetic local proof. No personal signer was used. During a restart test, a lookup relay timeout triggered the retry state. A later live session recovered and displayed the full feed. The macOS build was signed ad hoc for local testing.
