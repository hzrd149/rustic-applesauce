---
phase: 01-stream-contracts-and-client-surface
plan: 05
subsystem: relay
tags: [rust, scope-pruning, relay-server, client-only]
requires:
  - phase: 01-04
    provides: deferred observable-store removal
provides:
  - Removal of deferred relay server, JSONL, and process-backed implementations
  - Relay registry exposing only the retained client NIP-01 protocol module
affects: [phase-01-plan-06, phase-01-plan-09, phase-01-plan-10]
tech-stack:
  added: []
  patterns: [dependency-ordered source pruning, positive retained-boundary verification]
key-files:
  created: []
  modified:
    - src/relay/mod.rs
    - src/relay/server.rs
    - src/relay/legacy_nak.rs
    - src/relay/backends/mod.rs
    - src/relay/backends/jsonl.rs
    - src/relay/backends/nak.rs
key-decisions:
  - "The exploratory relay server and filesystem/process backends remain deferred rather than being repaired for v0.1."
  - "The relay registry retains only the client NIP-01 protocol boundary for later protocol work."
actuals:
  tokens: 17941
  tasks: 2
  commits: 2
requirements-completed: [REL-01]
duration: 4min
completed: 2026-08-31
status: complete
---

# Phase 1 Plan 5: Deferred Relay Server and Backend Removal Summary

**The relay server, legacy `nak`, JSONL, and child-process backend implementations were removed, leaving a client-only relay registry centered on the retained NIP-01 protocol module.**

## Performance

- **Duration:** 4 min
- **Completed:** 2026-08-31
- **Tasks:** 2
- **Files modified:** 6

## Accomplishments

- Deleted all five deferred relay server/backend source files and removed the empty `src/relay/backends` directory.
- Removed every deleted module declaration and re-export from `src/relay/mod.rs`.
- Positively verified that `src/relay/protocol.rs` remains available as the Phase 3 client protocol path.
- Eliminated the registry reachability identified by threat mitigations T-01-12 and T-01-13.

## Task Commits

1. **Task 1: Remove server and process/filesystem relay backends** - `4cef1d2`
2. **Task 2: Verify retained client protocol boundary** - `8383eeb`

## Files Removed

- `src/relay/server.rs` - Relay serving, admission, and backend-adaptation layer.
- `src/relay/legacy_nak.rs` - Legacy process-backed relay implementation.
- `src/relay/backends/mod.rs` - Deferred backend registry.
- `src/relay/backends/jsonl.rs` - Filesystem-backed JSONL relay implementation.
- `src/relay/backends/nak.rs` - Child-process `nak` relay implementation.

## Files Modified

- `src/relay/mod.rs` - Now declares and re-exports only `protocol`.

## Decisions Made

- Removed the deferred relay implementations without repairing or replacing them.
- Preserved the client protocol implementation unchanged for Plan 09 and Phase 3.

## Deviations from Plan

None - plan executed exactly as written.

## Issues Encountered

The exact file-absence gate initially found the empty `src/relay/backends` directory left after deleting its tracked files. The empty directory was removed before close-out; no source or commit correction was required because Git does not track directories.

## Verification

- Exact five-file and backend-directory absence gate - passed.
- Retained `src/relay/protocol.rs` existence gate - passed.
- Registry scan for `server`, `backends`, or `legacy_nak` - passed with no matches.
- `git diff --check HEAD~2..HEAD` - passed.
- Compilation was not run because later dependency-ordered plans own removal of demos, transports, and facade references to these deleted modules.

## User Setup Required

None.

## Next Phase Readiness

The deferred relay implementations are absent and the relay registry is client-only. Plan 06 can remove executable and benchmark sources before subsequent facade and transport cleanup.

## Self-Check: PASSED

- All five declared relay files and the `src/relay/backends` directory are absent.
- `src/relay/protocol.rs` exists and `src/relay/mod.rs` exposes only that module.
- Both task commits are present in git history.
- No replacement server or backend implementation was introduced.

---
*Phase: 01-stream-contracts-and-client-surface*
*Completed: 2026-08-31*
