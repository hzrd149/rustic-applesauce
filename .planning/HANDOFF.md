# Applesauce port handoff

Updated 2026-12-21 20:10 UTC. The PR is still pending. The last estimate was roughly 95% of the coding, with workspace verification and shipping still ahead.

## What to resume

Work on `feat/applesauce-parity` in `rustic-applesauce`. The branch started clean at `origin/master` commit `f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9`. Upstream is [hzrd149/applesauce at 040025bb](https://github.com/hzrd149/applesauce/tree/040025bb4ade4d3abb05519b0ce53bb267acd3ac). Keep that pin. The adjacent TypeScript checkout may be on another branch.

The user asked for the complete Rust port, one Rx implementation, recognizable TypeScript APIs, 100% first-party test coverage, and a PR with a concise human summary, problem summary, solution philosophy, parity and test table, and useful JS vs Rust benchmarks. They explicitly authorized parallel work and requested this handoff. Leave public docs untouched. Do not merge the PR.

Follow `AGENTS.md`. This is an active GSD quick task under `.planning/quick/261221-q6e-applesauce-parity-and-coverage/`. The parent owns integration, commits, GSD state, push, and PR. Use the codebase-memory skill for structural exploration. The local `codebase-memory-mcp cli --quiet` CLI works if MCP disconnects. Check index coverage and read changed sources directly. The shared worktree contains substantial uncommitted changes. Inspect `git status -sb` before editing, preserve all work, and do not reset or clean the tree.

## Evidence so far

| Area | Measured result |
|---|---|
| Upstream | All 4,763 distinct library cases in 405 test files passed across Node, Bun and browsers. The total including examples and scripts is 4,785. |
| API inventory | All 5,102 runtime entries, all 891 type entries and all 4,062 executable test declarations mapped at 20:03 UTC. Inventory-only counts do not verify behavior. |
| Last integrated Rust coverage run | 2,127 of 2,131 library tests and all 57 other tests passed. Workspace-only report `workspace-cov1.json` shows 100,606/100,729 lines, 14,509/14,531 functions, 158,377/158,921 regions. The relay client was added during the build so it needs a fresh run. |
| Failures in that run | Kehto borrowed signer replacement, legacy failed decryption state, NDR invalid invites and NDR group membership. Reproduced independently in `cases4.log`. Strict workspace Clippy passed in `ws-clippy5.log`. |
| Interop | Compared 2,400 generated store operations, 4,000 query sets and 12,000 ordered projections. Rust and JS clients exchanged 16 signed NDR events in a local run against protocol library 0.0.190. A further group-delivery timing issue is under investigation. |
| Benchmarks | The original seven paired workloads agreed on checksums. A new eighth workload measures 4,096 inserts with 1,024 subscribed event IDs. Verify all eight and measure release builds after the machine is quiet. |

The inventory counts test declarations separately from expanded Vitest runs. There are 4,064 declarations, including one empty test and one compiler-only site. Use the checker to count reviewed differences separately. Never describe a static API mapping as a passing behavior test. Check `tests/parity/inventory/cases/*.tsv` for platform and safety differences.

## Current priorities

1. Seven agents resumed after the earlier quota stop. Kehto, extra and streams own the four failures and coverage in Kehto and messages. Wallet, common_factory, pool and loaders own their remaining coverage and parity checks. The parent owns the relay client, protocol, store, Rx, integration and shipping. No other agent is writing. Check their outcomes before staging.
2. The new timed model cache in `src/store/models.rs` passed focused and integrated tests, including the wallet cases that previously hung. Add coverage for expiry races, store loader runtime errors, Rx event projections, and active relay observer fallback. The new pointer trace in `tests/parity_models.rs` passed. Link it to store evidence.
3. Exercise the new `relay::client` entry point from Rust callers. It provides Rx observables for streaming operations and futures for publish/auth, sharing the native protocol and explicit driver. Validate options, frames, cancellation, overloads and consumer types.
4. Run all gates below. Fix every failing test and uncovered region using real behavior. Do not suppress lints, filter production files, or count dependency code. Keep the final coverage target separate from temporary harnesses. Re-run the parity report against a complete successful test log. Check Linux CI after opening.
5. Update the quick-task plan to reflect actual commands, write its summary and record the result in `.planning/STATE.md`. Keep the PR body concise, report real differences, and use the exact verification results. Check the branch diff for generated artifacts, private paths, unrelated files and secrets before pushing.

## Decisions that matter

- Use `rx-rust` 4.0.0 with Tokio. Its scheduler, replay, ref-counting, switching, errors and cancellation cover the key operators. Alternatives evaluated were `rxrust` and `rxr`. `src/rx` adjusts switch teardown, silent notifier completion, replay, hot subscription timing, and bounded delivery for RxJS compatibility. Native transport operations stay lazy with explicit drivers and observable lag.
- All 13 packages have Rust modules. Browser-only features use native provider, frame, signer, persistence or rendering adapters. No live payments, public relay writes or real wallet credentials are needed. Local fixtures and loopback endpoints cover interoperability.
- Preserve first-removal behavior of the pinned EventModel. `current_event` is the opt-in projection for every removal and older retained versions. Rust clears relocked contacts, checks uncached signatures, guards authorization, and treats empty SQLite selectors as matching nothing. State these differences honestly.
- The source of truth for CI is `.github/workflows/ci.yml`. The scripts in `tools/parity` compile a digest-checked TS source snapshot and compare real traces. The old plan predates this tooling.

## Verification commands

Use the repository root, stable Rust with rustfmt, Clippy and llvm-tools-preview, cargo-llvm-cov 0.9.1, and Node 26.14.0. Locally the scratch directory is `/tmp/rustic-261221`. Its contents are disposable, and CI includes the exact model URL, revision and SHA-256 if the directory is lost.

```sh
export WORK=/tmp/rustic-261221
mkdir -p "$WORK"
export CARGO_TARGET_DIR="$WORK/target" CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_BUILD_JOBS=2 RUST_TEST_THREADS=4 CARGO_TERM_COLOR=never
export NSPAM_MODEL_DIR="$WORK/vitest-check/nspam"
set -o pipefail
cargo fmt --all
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace --all-features --lib --bins --tests | tee "$WORK/verified-tests.log"
cargo test --locked --workspace --all-features --doc
npm ci --ignore-scripts --prefix tools/parity
npm run types --prefix tools/parity
node tools/parity/inventory/check.mjs --test-log "$WORK/verified-tests.log" \
  --deny-unmapped --deny-unmapped-types --deny-untested --deny-untested-types \
  --deny-unlinked-sites --types --json "$WORK/verified-parity.json"
env -u APPLESAUCE_ROOT npm run test:coverage --prefix tools/parity
export CARGO_LLVM_COV_TARGET_DIR="$WORK/final-coverage"
cargo llvm-cov --locked --workspace --all-features --all-targets \
  --fail-uncovered-lines 0 --fail-uncovered-functions 0 --fail-uncovered-regions 0
cargo llvm-cov report --json --output-path "$WORK/verified-coverage.json"
node tools/parity/bench/run.mjs --json > "$WORK/bench-results.json"
```

The report uses `tests/parity/inventory/{upstream.json,mappings,cases,surfaces}`. For an interim gap list run `node tools/parity/inventory/check.mjs --inventory-only --types`. The upstream scratch clone at `$WORK/upstream` can be passed via `APPLESAUCE_ROOT` to avoid fetching for local fixture work. Leave it unset for full Node tool coverage.

## Local resources and delivery

Disk space recovered to 62 GiB free after earlier link failures. Check `df -h .` before full builds and run major jobs sequentially. The scratch `run.py` and `fast.py` serialize worker jobs. `prune_own.py` only removes stale task binaries. `compress_scratch.py` verifies APFS compression on immutable scratch dependencies. Never clean unrelated user caches. Earlier `full2.json` includes duplicate paths from probe crates. Only use a fresh workspace-only report for the PR. The scratch Vitest evidence is under `$WORK/vitest-check`, with Node, browser and Bun results and counting scripts.

Check `gh auth status` and `git remote -v`. The remote is `hzrd149/rustic-applesauce` and base is `master`. Push only the feature branch with `git push -u origin HEAD:refs/heads/feat/applesauce-parity`. Use `gh pr list --head feat/applesauce-parity` to avoid duplicates. Create the requested PR with `gh pr create --repo hzrd149/rustic-applesauce --head feat/applesauce-parity --base master --title "Port Applesauce to Rust with Rx streams and parity checks" --body-file "$WORK/pr.md"`. Verify the URL, head, body, test tables, and checks. Update this handoff with the new results.
