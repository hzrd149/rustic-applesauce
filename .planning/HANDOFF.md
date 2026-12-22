# Rustic Applesauce handoff

## Native Iced reader

[Quick task 261222-gz4](./quick/261222-gz4-iced-native-rust-outbox-desktop-app/261222-gz4-SUMMARY.md) records the Iced implementation and verification on `example/outbox-iced` based on PR #3 at `99cac3a`. Run `cargo run --locked --manifest-path examples/outbox_iced/Cargo.toml` or use `cargo test` with the same flags for the 51 deterministic tests. Add `-- --check` to the run command for an offline hidden-window check.

The app uses Rust widgets and direct feed subscriptions. The reader retries missing photos after one minute and refreshes loaded photos after 15 minutes. It saves only the theme and explicitly bookmarked public notes. The public session reached 744 follows and 250 notes. [PR #6](https://github.com/hzrd149/rustic-applesauce/pull/6) includes the app-rendered sign-in, feed and people views. All 51 tests also passed against [PR #7](https://github.com/hzrd149/rustic-applesauce/pull/7), the separate signer subscription fix for [issue #4](https://github.com/hzrd149/rustic-applesauce/issues/4).

## Outbox social feed

[Quick task 261222-h9d](./quick/261222-h9d-show-real-profile-avatars-in-outbox/261222-h9d-SUMMARY.md) adds live profile thumbnails to the shared example. The Tauri and Iced branches both stack on #3. Keep library bugs in their own issues and fixes, starting with [#4](https://github.com/hzrd149/rustic-applesauce/issues/4). For screenshots use only app-owned renders. The user declined screen access.

[PR #3](https://github.com/hzrd149/rustic-applesauce/pull/3) is open from `example/outbox-social-feed`, stacked on [PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) at `7c8e79742a653fe7d20e3edf1aa5c56779b6d0b6`. The [Applesauce social feed](https://github.com/hzrd149/applesauce/blob/40060f5bc374c90fc6cba60fed01029f4f24b78a/apps/examples/src/examples/outbox/social-feed.tsx) was the reference. The PR pins the [live screenshots](https://github.com/hzrd149/rustic-applesauce/tree/assets/outbox-feed-261222) by commit. Use the normal public reader for captures and keep the reader’s npub and pairing data private. Library bug fixes belong in separate worktrees and PRs. This example changes no library code.

Run `cargo run --locked --example outbox_feed` and open the printed loopback address. Sign in with a NIP-46 signer or read a public npub. Start at `examples/outbox_feed/web/login.js` for Sigport, `auth.rs` for the one-use proof and `feed.rs` for the relay and store code. Two fallback relays cover missing or unavailable outboxes. The same reader serves every tab. Only `--test-relays` and `--check` use the signed local sample.

[Quick task 261222-35t](./quick/261222-35t-sigport-login-and-live-outbox-data/261222-35t-SUMMARY.md) records the live verification, login tests, screenshots and coverage. [Quick task 261222-0qb](./quick/261222-0qb-outbox-social-feed-example/261222-0qb-SUMMARY.md) describes the original example. Run `gh pr checks 3` for current CI status. The port evidence below describes the base branch.

## Applesauce port

Updated 2026-12-21 21:47 UTC. [PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) is open against `master` for all 13 packages. The feature branch includes the port `24922a6`, conformance tools `8d35c87` and signed profile integration `fd884d5`.

## What to resume

Work on `feat/applesauce-parity` in `rustic-applesauce`. The branch started clean at `origin/master` commit `f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9`. Upstream is [hzrd149/applesauce at 40060f5b](https://github.com/hzrd149/applesauce/tree/40060f5bc374c90fc6cba60fed01029f4f24b78a). Keep that pin. The adjacent TypeScript checkout may be on another branch.

The user asked for the complete Rust port, one Rx implementation, recognizable TypeScript APIs, 100% first-party test coverage, and a PR with a concise human summary, problem summary, solution philosophy, parity and test table, and useful JS vs Rust benchmarks. They explicitly authorized parallel work with at most four active agents and requested this handoff. Leave public docs untouched. Do not merge the PR.

Follow `AGENTS.md`. The GSD quick task is recorded under `.planning/quick/261221-q6e-applesauce-parity-and-coverage/`. The parent owns integration, commits, GSD state, push, and PR. Use the codebase-memory skill for structural exploration. The local `codebase-memory-mcp cli --quiet` CLI works if MCP disconnects. Check index coverage and read changed sources directly. Inspect `git status -sb` before editing, preserve all work, and do not reset or clean the tree.

## Evidence so far

| Area | Measured result |
|---|---|
| Upstream | 4,828 distinct library cases in 406 files passed on Node, Bun and browsers. The total including examples and scripts is 4,850. Pin 40060f5b adds 11 upstream commits since the first pass. |
| API inventory | All 5,103 runtime entries and 891 types have a public Rust target and a passing test link. 4,085 executable test declarations link to Rust, 10 have explicit differences. One empty and one compiler-only site are separate. 2,588 runtime entries also link directly to TypeScript tests. The table counts 1,711 distinct Rust tests linked to runtime entries. |
| Rust coverage | The clean Rust 1.100.1 run in `r100-final-coverage.json` recorded 2,358 passes, 101,189/101,189 lines, 15,152/15,152 functions and 113,650/113,650 regions. The benchmark separately covered 190/190 lines, 42/42 functions and 249/249 regions. Four doctests passed. Rust 1.99.1 also reached 100% in all three metrics, with different LLVM totals. |
| Typed API | The external compiler checks passed 10 positive controls and 31 expected rejections. Three core and seven wallet kinds, 69 named common templates, five Wallet Connect templates, wallet envelopes and DNS results have checked projections. |
| Kehto | Playwright runs the JavaScript @kehto/shell 0.38.0 in Chromium. A sandboxed frame and MessageChannel bridge exercise nine Applesauce services and an injected intent handler. The test exchanged 54 inbound and 63 outbound messages without external requests. Repeats covered publish permission changes, NIP-19, live events, EOSE, close, Blob and ArrayBuffer uploads, and reload revocation. |
| Quality | Strict Clippy and formatting passed. All 23 JS tool tests passed with 100% of lines, functions and branches in 13 first-party modules. Cargo and npm audit reported zero vulnerabilities. Cargo warns about two transitive packages marked unmaintained, chrono and instant. |
| Interop | Compared 1,387,201 filter cases, 2,400 generated store operations, 4,000 query sets and 12,000 ordered projections. Rust and JS clients exchanged 16 signed NDR events locally against 0.0.190. Also tested 0.0.185 group delivery. The loopback relay trace passed 100 repeats alongside the signed profile test. Updated fixtures also exercise impossible filters. |
| Benchmarks | All eight paired workloads have checksum comparisons. The PR includes release medians for the matched workloads. The scratch JSON includes each sample and quartiles. |

Count case declarations separately from expanded Vitest runs. Report platform and safety differences from `tests/parity/inventory/cases/*.tsv`. A mapped entry alone does not establish behavioral equality.

## Delivery

Check [PR #2](https://github.com/hzrd149/rustic-applesauce/pull/2) with `gh pr view 2` and `gh pr checks 2` for live review and Linux results. Use the same feature branch for follow-up fixes. The local verification results are in the quick-task summary. The PR table separates upstream test cases from Rust API links.

The first Linux run used Rust 1.100.1. Cargo can now give each dependency a separate artifact directory. The type checker and Kehto harness read the full Cargo artifact list. The benchmark check searches the debug tree. The defining path of `nostr::event::kind::Kind` keeps the public re-export visible to rustdoc JSON. The external profile test imports it. Three new coverage assertions exercise sorted tag summaries, a key extractor for empty and populated streams, and an invalid URL with a pinned mint. All coverage thresholds stay at zero misses.

## Decisions that matter

- Use `rx-rust` 4.0.0 with Tokio. Its scheduler, replay, ref-counting, switching, errors and cancellation cover the key operators. Alternatives evaluated were `rxrust` and `rxr`. `src/rx` adjusts switch teardown, silent notifier completion, replay, hot subscription timing, and bounded delivery for RxJS compatibility. Native transport operations stay lazy with explicit drivers and observable lag.
- All 13 packages have Rust modules. Browser-only features use native provider, frame, signer, persistence or rendering adapters. No live payments, public relay writes or real wallet credentials are needed. Local fixtures and loopback endpoints cover interoperability.
- Preserve first-removal behavior of the pinned EventModel. `current_event` is the opt-in projection for every removal and older retained versions. Rust clears relocked contacts, checks uncached signatures, and guards authorization. Empty SQLite selectors now match the updated TS behavior.
- The source of truth for CI is `.github/workflows/ci.yml`. The scripts in `tools/parity` compile a digest-checked TS source snapshot and compare real traces. Use these gates even if other repository notes predate the tooling.

## Verification commands

Use the repository root, stable Rust with rustfmt, Clippy and llvm-tools-preview, cargo-llvm-cov 0.9.1, and Node 26.14.0. Locally the scratch directory is `/tmp/rustic-261221`. Its contents are disposable, and CI includes the exact model URL, revision and SHA-256 if the directory is lost.

```sh
export WORK=/tmp/rustic-261221
mkdir -p "$WORK"
export CARGO_TARGET_DIR="$WORK/target" CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=4 CARGO_TERM_COLOR=never
export NSPAM_MODEL_DIR="$WORK/vitest-check/nspam"
export NSPAM_VECTORS="$WORK/upstream-v2/packages/extra/src/nspam/__tests__/fixtures/nspam-v2.4.json"
set -o pipefail
cargo fmt --all
cargo fmt --all -- --check
rustfmt --edition 2024 --check tests/parity/types/contracts.rs tools/parity/kehto/host.rs
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features --lib --bins --tests | tee "$WORK/verified-tests.log"
cargo test --locked --workspace --all-features --doc
npm ci --ignore-scripts --prefix tools/parity
npm run types --prefix tools/parity
node tools/parity/inventory/check.mjs --test-log "$WORK/verified-tests.log" \
  --deny-unmapped --deny-unmapped-types --deny-untested --deny-untested-types \
  --deny-unlinked-sites --types --json "$WORK/verified-parity.json"
env -u APPLESAUCE_ROOT npm run test:coverage --prefix tools/parity
tools/parity/node_modules/.bin/playwright install --only-shell chromium
npm run test:kehto --prefix tools/parity
export CARGO_LLVM_COV_TARGET_DIR="$WORK/final-coverage"
cargo llvm-cov --locked --workspace --all-features --all-targets \
  --fail-uncovered-lines 0 --fail-uncovered-functions 0 --fail-uncovered-regions 0
cargo llvm-cov report --json --output-path "$WORK/verified-coverage.json"
bench=$(find "$CARGO_LLVM_COV_TARGET_DIR/debug" -name 'applesauce-*' -type f ! -name '*.*' -print -quit)
"$(rustc --print target-libdir)/../bin/llvm-cov" report \
  -instr-profile="$CARGO_LLVM_COV_TARGET_DIR/rustic-applesauce.profdata" "$bench" benches/applesauce.rs
node tools/parity/bench/run.mjs --json > "$WORK/bench-results.json"
```

The report uses `tests/parity/inventory/{upstream.json,mappings,cases,surfaces}`. For an interim gap list run `node tools/parity/inventory/check.mjs --inventory-only --types`. The upstream scratch clone at `$WORK/upstream-v2` can be passed via `APPLESAUCE_ROOT` to avoid fetching for local fixture work. Leave it unset for full Node tool coverage.

## Local resources and delivery

Disk space recovered to 68 GiB free after earlier link failures. Check `df -h .` before full builds and avoid overlapping benchmark measurements with builds. The scratch `run.py` and `fast.py` serialize worker jobs. `prune_own.py` only removes stale task binaries. `compress_scratch.py` verifies APFS compression on immutable scratch dependencies. Never clean unrelated user caches. Earlier `full2.json` includes duplicate paths from probe crates. Only use a fresh workspace-only report for the PR. The scratch Vitest evidence is under `$WORK/vitest-v2`, with Node, browser and Bun results and counting scripts. Verify those reports against the committed evidence with `node tools/parity/baseline.mjs --reports "$WORK/vitest-v2"`. CI checks all 58 Nspam bundles and the pinned model by SHA-256.

The remote is `hzrd149/rustic-applesauce` and the base is `master`. Keep follow-up work on `feat/applesauce-parity`.
