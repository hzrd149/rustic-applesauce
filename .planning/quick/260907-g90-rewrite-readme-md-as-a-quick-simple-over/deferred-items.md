# Deferred Items — quick task 260907-g90

## Concurrent session contaminated task commit 38527d1 (2026-09-07)

- While this README-only task was executing, a concurrent session (another agent/user
  working on a relay-group demo) staged `git rm` deletions of
  `src/demos/backpressure_demo.rs`, `src/demos/broadcast_demo.rs`, and
  `src/demos/completion.rs` in the shared index between this task's initial clean
  `git status` check (16:54Z) and its single `git add README.md` + `git commit`.
  The commit therefore swept up those three deletions.
- The commit was auto-published to `origin/master` instantly by a nostr remote
  helper (`git reflog show origin/master` → "updated by nostr remote helper"),
  so the safe fix (soft-reset and recommit README.md alone) would require a
  force-push to a branch this task did not create — prohibited. The deletions
  also match the concurrent session's evident intent (its WIP removes the old
  demo registrations and adds `src/demos/relay_group.rs`), so reverting them in
  a follow-up commit would sabotage that work.
- Resolution: left as-is; ownership belongs to the concurrent session. No action
  from this task's executor is safe or appropriate.

## Task 2 final verify gate observes concurrent WIP in src/

- `git status --porcelain src/` is non-empty (` M src/demos/mod.rs`,
  ` M src/demos/relay_common.rs`, ` M src/main.rs`, `?? src/demos/relay_group.rs`)
  because the same concurrent session is mid-edit. The gate's intent — that THIS
  task modified nothing under src/, Cargo.toml, or Cargo.lock — holds: the task's
  only staged path was README.md, and no src/ path was ever written by it.
  Re-run the gate once the concurrent session commits.
