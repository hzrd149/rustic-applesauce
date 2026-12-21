# Applesauce port handoff

Updated 2026-12-21 21:04 UTC. The PR is still pending. All 13 modules are in place. The immediate work is integration, coverage, final review and shipping.

## What to resume

Work on `feat/applesauce-parity` in `rustic-applesauce`. The branch started clean at `origin/master` commit `f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9`. Upstream is [hzrd149/applesauce at 40060f5b](https://github.com/hzrd149/applesauce/tree/40060f5bc374c90fc6cba60fed01029f4f24b78a). Keep that pin. The adjacent TypeScript checkout may be on another branch.

The user asked for the complete Rust port, one Rx implementation, recognizable TypeScript APIs, 100% first-party test coverage, and a PR with a concise human summary, problem summary, solution philosophy, parity and test table, and useful JS vs Rust benchmarks. They explicitly authorized parallel work with at most four active agents and requested this handoff. Leave public docs untouched. Do not merge the PR.

Follow `AGENTS.md`. This is an active GSD quick task under `.planning/quick/261221-q6e-applesauce-parity-and-coverage/`. The parent owns integration, commits, GSD state, push, and PR. Use the codebase-memory skill for structural exploration. The local `codebase-memory-mcp cli --quiet` CLI works if MCP disconnects. Check index coverage and read changed sources directly. The shared worktree contains substantial uncommitted changes. Inspect `git status -sb` before editing, preserve all work, and do not reset or clean the tree.

## Evidence so far

| Area | Measured result |
|---|---|
| Upstream | 4,828 distinct library cases in 406 files passed on Node, Bun and browsers. The total including examples and scripts is 4,850. Pin 40060f5b adds 11 upstream commits since the first pass. |
| API inventory | The strict checker passed with `workspace-v2f.log` and `inventory-v2f.json`. All 5,103 runtime entries and 891 types have a public Rust target and a passing test link. 4,085 executable test declarations link to Rust, 10 have explicit differences. One empty and one compiler-only site are separate. 2,589 runtime entries also link to TypeScript tests. |
| Rust coverage | `workspace-cov8.json` reached 100% of lines, functions and regions with 2,330 passes. After typed additions, `workspace-cov9.json` has 2,338 passes, 103,752/103,752 lines, 14,920/14,920 functions and 163,540/163,542 regions. The two regions were in the typed factories. Their new shared implementation and tests need a fresh report. |
| Typed API | The external compiler checks passed 10 positive controls and 31 expected rejections. Three core and seven wallet kinds now have checked templates, and the 69 named common templates are being integrated. |
| Kehto | Kehto stays in JavaScript. Playwright runs the real @kehto/shell 0.38.0 in Chromium, using a sandboxed frame and MessageChannel with Rust host services. The ten-service check passed ten repeats including denied and allowed publishing, bytes, live events, EOSE, close and reload revocation. Test again after adding common NIP-19 operations. |
| Interop | Compared 1,387,201 filter cases, 2,400 generated store operations, 4,000 query sets and 12,000 ordered projections. Rust and JS clients exchanged 16 signed NDR events locally against 0.0.190. Also tested 0.0.185 group delivery. The original loopback relay trace passed 100 repeats. Updated fixtures now exercise impossible filters. |
| Benchmarks | All eight paired workloads have checksum comparisons. Measure release builds after the machine is quiet. |

Count case declarations separately from expanded Vitest runs. Report platform and safety differences from `tests/parity/inventory/cases/*.tsv`. A mapped entry alone does not establish behavioral equality.

## Current priorities

1. All 36 new or replaced cases and the new helper are merged. The four JSON traces match 40060f5b. Finish common typed aliases under `src/common/factories`, update `tests/parity/types/contracts.rs` and the TSV links from `$WORK/common-typed-*`. Check the Kehto JS SDK wire additions. The parent owns all TSV edits.
2. Review the two independent audits on API evidence and relay client integration. Re-run the Rust tests and coverage after the typed helper consolidation in `src/factory/typed.rs`. Confirm the three-store regression, handle lifecycle, and Kehto browser harness.
3. Run all gates below. Keep the final coverage target separate from temporary harnesses. Do not suppress lints, filter production files or count dependency code. Run the parity report against a complete successful test log. Check Linux CI after opening.
4. Commit integrated Rust sources, tests, license and lockfile, then the parity tools, inventory and CI. Write the quick-task summary and record the result in `.planning/STATE.md`. Check the diff for generated artifacts, private paths, unrelated files and secrets. Keep the PR concise and use exact results.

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
node tools/parity/bench/run.mjs --json > "$WORK/bench-results.json"
```

The report uses `tests/parity/inventory/{upstream.json,mappings,cases,surfaces}`. For an interim gap list run `node tools/parity/inventory/check.mjs --inventory-only --types`. The upstream scratch clone at `$WORK/upstream-v2` can be passed via `APPLESAUCE_ROOT` to avoid fetching for local fixture work. Leave it unset for full Node tool coverage.

## Local resources and delivery

Disk space recovered to 68 GiB free after earlier link failures. Check `df -h .` before full builds and avoid overlapping benchmark measurements with builds. The scratch `run.py` and `fast.py` serialize worker jobs. `prune_own.py` only removes stale task binaries. `compress_scratch.py` verifies APFS compression on immutable scratch dependencies. Never clean unrelated user caches. Earlier `full2.json` includes duplicate paths from probe crates. Only use a fresh workspace-only report for the PR. The scratch Vitest evidence is under `$WORK/vitest-v2`, with Node, browser and Bun results and counting scripts. Verify those reports against the committed evidence with `node tools/parity/baseline.mjs --reports "$WORK/vitest-v2"`. CI checks all 58 Nspam bundles and the pinned model by SHA-256.

Check `gh auth status` and `git remote -v`. The remote is `hzrd149/rustic-applesauce` and base is `master`. Push only the feature branch with `git push -u origin HEAD:refs/heads/feat/applesauce-parity`. Use `gh pr list --head feat/applesauce-parity` to avoid duplicates. Create the requested PR with `gh pr create --repo hzrd149/rustic-applesauce --head feat/applesauce-parity --base master --title "Port Applesauce to Rust with Rx streams and parity checks" --body-file "$WORK/pr.md"`. Verify the URL, head, body, test tables, and checks. Update this handoff with the new results.
