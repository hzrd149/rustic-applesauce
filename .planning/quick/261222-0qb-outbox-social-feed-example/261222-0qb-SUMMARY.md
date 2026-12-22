---
phase: quick-261222-0qb
plan: 01
subsystem: examples
tags: [applesauce, nostr, outbox, tokio, rx-rust, axum]
requirements-completed: [QUICK-OUTBOX-SOCIAL-FEED]
affects: [examples/outbox_feed, tools/parity/outbox, .github/workflows/ci.yml]
upstream: 40060f5bc374c90fc6cba60fed01029f4f24b78a
base: 7c8e79742a653fe7d20e3edf1aa5c56779b6d0b6
pull_request: https://github.com/hzrd149/rustic-applesauce/pull/3
completed: 2026-12-22
status: complete
---

# Outbox social feed

[PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) targets [PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) on `feat/applesauce-parity`. Run `cargo run --locked --example outbox_feed` and open the printed loopback address.

## Implementation

- `ec6474d` follows [the upstream social feed](https://github.com/hzrd149/applesauce/blob/40060f5bc374c90fc6cba60fed01029f4f24b78a/apps/examples/src/examples/outbox/social-feed.tsx). Start in `examples/outbox_feed/feed.rs`. One replayed relay map drives the timeline loader, live subscription and network view. The store verifies signatures and deduplicates notes. Pausing drops the live subscription. Resuming includes the pause second.
- The sample runs five local WebSocket relays with 12 fictional follows. Axum is a dev dependency. It streams the latest view to the browser and releases demand on the last disconnect. The UI needs no build or remote assets. The sample portraits and two pictures were generated for this example.
- `06a563f` adds the Playwright suite and first-party coverage checks. CI measures example binaries separately because Cargo's default coverage report skips them.
- No changes under `src/`. A failed history request now appears against its own relay in the example, leaving other routes usable. Any library fixes belong in separate worktrees and PRs.

## Verification

| Local check | Result |
| --- | --- |
| `cargo fmt --all -- --check`, `cargo clippy --locked --workspace --all-features --all-targets -- -D warnings`, actionlint | Passed |
| `cargo test --locked --workspace --all-features --all-targets` and `cargo test --locked --workspace --all-features --doc` | 2,382 tests plus four doctests passed |
| `cargo test --locked --example outbox_feed` | 24 tests passed in 25 consecutive runs |
| `cargo run --locked --example outbox_feed -- --check` | Saw signed history, live delivery and relay provenance through the same SSE endpoint as the browser |
| LLVM coverage workflow | 100% of first-party lines, functions and regions. The example covered 2,054 lines, 296 functions and 2,154 regions |
| `OUTBOX_COVERAGE=1 node --test tools/parity/outbox/browser.test.mjs` | All five tests passed with all V8 source ranges covered in the four UI modules |
| Layout, accessibility and lifecycle | Checked Chromium, WebKit and Firefox at 320, 390 and 1,440 px. No axe findings in 17 Chromium views. Pausing released all five requests and resuming recovered a missed note |

Public mode is read-only and uses a bounded relay list. A live check saw 189 notes from the first 300 of 889 follows. One separate public lookup timed out. Use the local sample for repeatable results. The view holds up to 250 notes and requests up to seven days of history.

## Screenshots

The PR renders the [desktop feed](https://raw.githubusercontent.com/hzrd149/rustic-applesauce/aceb228dd17bb2096ca3460f5d02803fb3dc90f2/desktop.png), [mobile feed](https://raw.githubusercontent.com/hzrd149/rustic-applesauce/aceb228dd17bb2096ca3460f5d02803fb3dc90f2/mobile.png), [relay network](https://raw.githubusercontent.com/hzrd149/rustic-applesauce/aceb228dd17bb2096ca3460f5d02803fb3dc90f2/relays.png) and [relay settings](https://raw.githubusercontent.com/hzrd149/rustic-applesauce/aceb228dd17bb2096ca3460f5d02803fb3dc90f2/settings.png) inline. The four PNGs on `assets/outbox-feed-261222` match the browser captures byte for byte.
