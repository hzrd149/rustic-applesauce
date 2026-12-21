---
phase: quick-261221-q6e
plan: 01
subsystem: library
tags: [applesauce, rx-rust, tokio, parity]
requirements-completed: [QUICK-APPLESAUCE-FULL-PARITY]
provides: [package-apis, observable-adapters, conformance-tests, paired-benchmarks]
affects: [src, tests, benches, tools/parity, .github/workflows/ci.yml]
upstream: 40060f5bc374c90fc6cba60fed01029f4f24b78a
pull_request: https://github.com/hzrd149/rustic-applesauce/pull/2
completed: 2026-12-21
status: complete
---

# Applesauce port and verification

[PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) targets `master`. The user requested the library port across all packages, including the layers deferred in the original roadmap. Public docs are unchanged.

## Implementation

- `24922a6` implements all 13 packages. The port uses `rx-rust` 4.0.0 on Tokio with RxJS-compatible subscription, switching, notifier and replay behavior. Native transports preserve typed lag and explicit connection drivers.
- `8d35c87` adds the pinned TypeScript inventory, trace generators, type checks, upstream baseline, Kehto browser harness and CI coverage gates.
- `fd884d5` tests profile publication and subscription on one socket with SQLite replacement, restart and verified rejection. Both loopback tests passed 100 consecutive runs.

## Local verification

| Gate | Result |
|---|---|
| Rust | 2,358 unit and integration passes, four doctests, formatting and strict Clippy |
| LLVM | 104,112/104,112 lines, 14,942/14,942 functions, 164,221/164,221 regions |
| Benchmark harness | 200/200 lines, 42/42 functions, 369/369 regions, eight matching paired checksums |
| Upstream | 4,828 distinct library passes across Node, Bun, Chromium and Firefox, 4,850 with examples and scripts |
| API evidence | 5,103 runtime and 891 type entries resolved publicly with passing test links, 10 compiler controls and 31 expected rejections |
| TypeScript tooling | 22 passes at 100% line, branch and function coverage across 12 modules |
| Browser | Real JavaScript Kehto SDK, 117 messages across ten services, no external requests |

## Boundaries

The inventory distinguishes test links from execution. Of 4,095 executable upstream declarations, 4,085 have equivalents and 10 have explicit differences covering kind validation, URL behavior, signature checks and QR linking. Browser capabilities use host adapters. Rust clears relocked contacts, uses UTC for timezone-free dates and bounds queues and batch sizes. The upstream baseline was measured separately. CI reproduces pinned traces and checks the recorded baseline.

The macOS linker warned about compact unwind data in the large test binary. Generating rustdoc JSON reports link warnings in the pre-existing stream docs. Cargo audit flagged two transitive maintenance notices and zero vulnerabilities. npm audit found zero vulnerabilities. No live payments, public relay writes, releases or merges were performed.
