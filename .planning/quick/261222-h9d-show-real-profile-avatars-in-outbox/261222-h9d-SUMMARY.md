---
phase: quick-261222-h9d
plan: 01
subsystem: examples
tags: [nostr, profiles, outbox, avatars]
requirements-completed: [QUICK-AVATARS]
affects: [examples/outbox_feed, tools/parity/outbox]
base: dc004f627a9342503a560658ce17a7c2761ffde7
implementation: 07318eba31fd23c1866164665db2bba739502aec
screenshots: b1be15d26543e0e1c37a05cac55139be65610c6d
pull_request: https://github.com/hzrd149/rustic-applesauce/pull/3
completed: 2026-12-22
duration: 16min
status: complete
---

# Public profile photos

While testing the desktop app the reader reported that pictures were missing. The library already provided the HTTPS picture in the profile. The example had only rendered its offline sprite sheet.

[PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) now resolves visible profile keys against the current feed. Rust restricts requests to public HTTPS destinations, rechecks redirects, bounds image bytes and dimensions and returns small PNGs. The browser only requests local thumbnails. Image hosts see the reader machine's network address. A missing photo leaves the initials in place. The desktop examples share this loader.

The signer's independent subscription race is tracked in [issue #4](https://github.com/hzrd149/rustic-applesauce/issues/4). It belongs to the library worktree.

## Verification

| Check | Result |
| --- | --- |
| Real read-only session | 744 follows, 250 distinct public notes with routes, nine connected relays, zero outstanding requests after pause and live requests after resume. Signed out successfully. |
| Public thumbnails | 19 of the first 20 profiles returned 128×128 PNGs in a separate sample. The live browser UI showed circular portraits and initials, with no external browser requests. |
| Local Rust | 2,358 workspace tests, 44 example tests and four doctests passed. Strict Clippy, formatting and the signed offline check passed. |
| Example coverage | LLVM counted 3,424 of 3,424 lines, 444 of 444 functions and 3,543 of 3,543 regions. |
| Browser | All 12 Chromium tests passed with every first-party V8 range covered. Portrait checks also passed on WebKit and Firefox at two widths. |
| Images | Seven [app-rendered images](https://github.com/hzrd149/rustic-applesauce/tree/b1be15d26543e0e1c37a05cac55139be65610c6d) were verified against their published bytes. |

The browser PR stays on the parity branch. Both desktop PRs stack directly on this browser PR.
