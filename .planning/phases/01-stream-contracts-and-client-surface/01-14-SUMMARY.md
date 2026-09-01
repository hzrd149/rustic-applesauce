---
phase: 01-stream-contracts-and-client-surface
plan: 14
subsystem: client-surface
tags: [rust, cargo, websocket, nip01, doctest]
requires:
  - phase: 01-13
    provides: concrete managed WebSocket to NIP-01 relay composition
provides:
  - one registered retained WebSocket client executable
  - canonical managed WebSocket to NIP-01 demo construction
  - compiling public operation and concrete client examples
  - Cargo target and active protocol test audit evidence
affects: [release-packaging, client-surface, phase-02]
actuals:
  tokens: 1800
  tasks: 2
  commits: 2
tech-stack:
  added: []
  patterns: [explicit Cargo target registry, typed fallible setup, separately awaited driver]
key-files:
  created: []
  modified: [Cargo.toml, src/demos/relay_websocket.rs, src/demos/relay_common.rs, README.md]
key-decisions:
  - "The retained executable is explicitly registered while Cargo autobinary discovery remains disabled."
  - "Examples construct Relay directly over Nip01Codec<ManagedSocket> and preserve separate driver ownership."
requirements-completed: [STRM-01, STRM-02, STRM-03, STRM-04, STRM-05, REL-01, REL-02]
duration: 6min
completed: 2026-09-01
status: complete
---

# Phase 01 Plan 14: Compiled Client Surface Summary

**Cargo now compiles one retained WebSocket client executable whose demo and public documentation use the concrete managed transport, NIP-01 codec, and lazy relay APIs.**

## Performance

- **Duration:** 6 min
- **Completed:** 2026-09-01
- **Tasks:** 2
- **Files modified:** 4

## Accomplishments

- Registered `src/main.rs` as Cargo's sole binary while retaining `autobins = false` so deferred targets remain excluded.
- Migrated the WebSocket demo to `managed_socket` → `Nip01Codec` → `Relay`, with typed setup-error reporting and awaited driver cleanup.
- Corrected the boxed operation-stream example and added a compiling `no_run` concrete-client lifecycle example.
- Updated the audit ledger to cite Cargo target inventory and six active protocol/composition tests.

## Task Commits

1. **Task 1: Register and compile the retained relay-websocket executable** — `1c586d5` (feat)
2. **Task 2: Make public examples and the Phase 1 audit prove the concrete stack** — `850ae53` (docs)

## Files Created/Modified

- `Cargo.toml` — Explicit sole retained binary target.
- `src/demos/relay_websocket.rs` — Canonical concrete relay stack and typed setup failure handling.
- `src/demos/relay_common.rs` — Canonical module imports for typed request and publish streams.
- `README.md` — Compiling operation/client examples and updated probe evidence.

## Decisions Made

- Kept automatic binary discovery disabled and named only the retained package executable.
- Used canonical `relay`, `transport`, and `streams` modules in executable and documentation code.

## Deviations from Plan

None — plan executed within its assigned files and architecture.

## Issues Encountered

None.

## User Setup Required

None. Automated verification does not contact a public relay.

## Verification

- `cargo fmt --all -- --check` — passed
- `cargo test --all-targets` — 55 library tests and the binary test target passed
- `cargo test --doc` — 2 doctests passed
- `cargo clippy --all-targets -- -D warnings` — passed
- Cargo metadata — exactly one library and one binary target
- Protocol inventory — six active `relay::protocol::tests` cases
- `cargo run --quiet --` — printed retained executable usage

## Known Stubs

None.

## Threat Flags

None. The registered demo uses the plan's existing CLI-to-WebSocket trust boundary and adds no new endpoint, secret, or persistence surface.

## Next Phase Readiness

- The v0.1 concrete client surface is compiled, documented, and covered by the full quality suite.
- Deferred store, model, server, Unix, JSONL, `nak`, and benchmark surfaces remain excluded.

## Self-Check: PASSED

- All four modified files exist.
- Task commits `1c586d5` and `850ae53` exist in git history.
- All task and plan-level verification gates passed.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-09-01*
