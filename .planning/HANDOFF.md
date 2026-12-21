# Applesauce port handoff

Updated 2026-12-21 21:20 UTC. The PR is pending. The port, conformance tools and integration tests are committed as `24922a6`, `8d35c87` and `fd884d5`. All 13 modules are in place and the independent review fixes are merged.

## What to resume

Work on `feat/applesauce-parity` in `rustic-applesauce`. The branch started clean at `origin/master` commit `f026dca246b8f3b8cba4ba7c9bcf0fafdc877af9`. Upstream is [hzrd149/applesauce at 40060f5b](https://github.com/hzrd149/applesauce/tree/40060f5bc374c90fc6cba60fed01029f4f24b78a). Keep that pin. The adjacent TypeScript checkout may be on another branch.

The user asked for the complete Rust port, one Rx implementation, recognizable TypeScript APIs, 100% first-party test coverage, and a PR with a concise human summary, problem summary, solution philosophy, parity and test table, and useful JS vs Rust benchmarks. They explicitly authorized parallel work with at most four active agents and requested this handoff. Leave public docs untouched. Do not merge the PR.

Follow `AGENTS.md`. This is an active GSD quick task under `.planning/quick/261221-q6e-applesauce-parity-and-coverage/`. The parent owns integration, commits, GSD state, push, and PR. Use the codebase-memory skill for structural exploration. The local `codebase-memory-mcp cli --quiet` CLI works if MCP disconnects. Check index coverage and read changed sources directly. Inspect `git status -sb` before editing, preserve all work, and do not reset or clean the tree.

## Evidence so far

| Area | Measured result |
|---|---|
| Upstream | 4,828 distinct library cases in 406 files passed on Node, Bun and browsers. The total including examples and scripts is 4,850. Pin 40060f5b adds 11 upstream commits since the first pass. |
| API inventory | All 5,103 runtime entries and 891 types have a public Rust target and a passing test link. 4,085 executable test declarations link to Rust, 10 have explicit differences. One empty and one compiler-only site are separate. 2,588 runtime entries also link directly to TypeScript tests. The final pass updates the Kehto, relay and profile evidence. |
| Rust coverage | The clean `verified-coverage.json` recorded 2,358 passes, 104,112/104,112 lines, 14,942/14,942 functions and 164,221/164,221 regions. The benchmark separately covered 200/200 lines, 42/42 functions and 369/369 regions. Four doctests passed. Repeating as `final-coverage.json` with the expanded signed-publish test. |
| Typed API | The external compiler checks passed 10 positive controls and 31 expected rejections. Three core and seven wallet kinds, 69 named common templates, five Wallet Connect templates, wallet envelopes and DNS results have checked projections. |
| Kehto | Kehto stays in JavaScript. Playwright runs @kehto/shell 0.38.0 in Chromium, using a sandboxed frame and MessageChannel with Rust host services. The ten-service check exchanged 54 inbound and 63 outbound messages with no external requests. It passed ten repeats including denied and allowed publishing, NIP-19, bytes, live events, EOSE, close, Blob and ArrayBuffer uploads, and reload revocation. |
| Quality | Strict Clippy and formatting passed. All 22 JS tool tests passed with 100% of lines, functions and branches in 12 first-party modules. Cargo and npm audit reported zero vulnerabilities. Cargo warns about two transitive packages marked unmaintained, chrono and instant. |
| Interop | Compared 1,387,201 filter cases, 2,400 generated store operations, 4,000 query sets and 12,000 ordered projections. Rust and JS clients exchanged 16 signed NDR events locally against 0.0.190. Also tested 0.0.185 group delivery. The loopback relay trace passed 100 repeats alongside the signed profile test. Updated fixtures also exercise impossible filters. |
| Benchmarks | All eight paired workloads have checksum comparisons. Measure release builds after the machine is quiet. |

Count case declarations separately from expanded Vitest runs. Report platform and safety differences from `tests/parity/inventory/cases/*.tsv`. A mapped entry alone does not establish behavioral equality.

## Current priorities

1. Finish `$WORK/final-{clippy,tests,coverage,parity}.log`. The round trip now publishes a signed profile on the live pool and receives the echo before the acknowledgement. Both loopback tests passed 100 consecutive runs.
2. Run the eight paired release benchmarks with no other builds active. `$WORK/make-pr.py` reads `final-parity.json`, `final-coverage.json`, `bench-results.json`, `verified-doc.log` and `vitest-v2/packages.tsv`. Supply the code commit as the first positional argument. Review `$WORK/pr.md` before posting.
3. Check the diff, push the branch, open the PR and follow Linux CI through completion. Write the quick-task summary and record the result in `.planning/STATE.md`. Use the same feature branch for any fixes and verify the final remote head.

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
