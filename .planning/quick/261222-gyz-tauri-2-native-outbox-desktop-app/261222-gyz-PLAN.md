---
phase: quick-261222-gyz
plan: 01
type: execute
wave: 1
depends_on: []
files_modified:
  - examples/outbox_feed/shared.rs
  - examples/outbox_feed/reader.rs
  - examples/outbox_feed/http.rs
  - examples/outbox_feed/main.rs
  - examples/outbox_feed/web.rs
  - examples/outbox_feed/web/app.js
  - examples/outbox_feed/web/login.js
  - examples/outbox_feed/web/reader.js
  - examples/outbox_tauri/Cargo.toml
  - examples/outbox_tauri/Cargo.lock
  - examples/outbox_tauri/build.rs
  - examples/outbox_tauri/tauri.conf.json
  - examples/outbox_tauri/src/main.rs
  - examples/outbox_tauri/reader.js
  - tools/parity/outbox
  - .github/workflows/ci.yml
autonomous: true
requirements: [QUICK-OUTBOX-TAURI]
must_haves:
  truths:
    - "The native desktop window shares the browser UI and Rust reader. It opens without a separate browser or HTTP listener."
    - "Read-only npub and Sigport remote sign-in are the only account choices. Sign-out and closing the window release demand."
    - "The PR starts at #3 and shows native windows with real public data. Library issues and fixes are tracked separately."
  artifacts:
    - path: "examples/outbox_tauri/src/main.rs"
      provides: "Tauri desktop app lifecycle"
    - path: "examples/outbox_feed/reader.rs"
      provides: "One Rust reader for browser and desktop"
    - path: "examples/outbox_tauri/reader.js"
      provides: "Desktop transport"
  key_links:
    - from: "examples/outbox_tauri/reader.js"
      to: "examples/outbox_tauri/src/main.rs"
      via: "Narrow native commands and a bounded snapshot consumer"
    - from: "examples/outbox_feed/reader.rs"
      to: "examples/outbox_feed/feed.rs"
      via: "Live watch channels with demand tied to a reader"
---

<objective>
Build the approved Tauri route on top of PR #3. Use a separate worktree and PR from the Iced implementation. Keep the existing browser example usable and application dependencies outside the library.
</objective>

<context>
@AGENTS.md
@.planning/quick/261222-35t-sigport-login-and-live-outbox-data/261222-35t-SUMMARY.md
@examples/outbox_feed/http.rs
@examples/outbox_feed/web/login.js
@.github/workflows/ci.yml
</context>

<tasks>
<task type="auto" tdd="true">
  <name>Task 1 — Share the reader with the native runtime</name>
  <files>examples/outbox_feed/reader.rs, examples/outbox_feed/shared.rs, examples/outbox_feed/http.rs, examples/outbox_feed/main.rs</files>
  <action>Separate reader lifecycle, challenge verification, settings, and coalesced snapshots from HTTP routing. Keep all existing browser protections and relay teardown behavior.</action>
  <verify><automated>cargo test --locked --example outbox_feed</automated></verify>
  <done>The existing browser suite and offline check exercise the common reader.</done>
</task>
<task type="auto" tdd="true">
  <name>Task 2 — Ship the desktop window and adapter</name>
  <files>examples/outbox_feed/web.rs, examples/outbox_feed/web, examples/outbox_tauri, tools/parity/outbox</files>
  <action>Embed the shared UI at one stable app origin. Isolate the browser and desktop transports. Expose purpose-specific Rust commands and bounded demand. Restrict navigation and give desktop users a useful menu, native shortcuts, clipboard writes and system links.</action>
  <verify><automated>cargo test --locked --manifest-path examples/outbox_tauri/Cargo.toml &amp;&amp; OUTBOX_COVERAGE=1 node --test tools/parity/outbox/browser.test.mjs</automated></verify>
  <done>The reader starts signed out, connects using an npub or a verified signer, and releases relay work on exit.</done>
</task>
<task type="auto">
  <name>Task 3 — Test native windows and publish the Tauri PR</name>
  <files>.github/workflows/ci.yml, .planning/HANDOFF.md, .planning/STATE.md, examples/outbox_tauri</files>
  <action>Verify the packaged window, deterministic offline flow, public notes, persistence, logout and appearance. Add repeatable checks. Publish inline native screenshots with no user identifiers or login credentials. Open a PR onto example/outbox-social-feed. Report confirmed defects in #2 through separate issues and PRs.</action>
  <verify><automated>cargo fmt --all -- --check &amp;&amp; cargo clippy --locked --manifest-path examples/outbox_tauri/Cargo.toml --all-targets -- -D warnings</automated></verify>
  <done>The PR contains verified screenshots and a concise account of what was tested.</done>
</task>
</tasks>

<verification>
Run browser, Rust and native checks, including first-party coverage. Verify the app against the supplied public key read-only and check the PR base and image URLs on GitHub.
</verification>

<success_criteria>
A standalone desktop app shares both UI and feed implementation with #3. The app and its public-data screenshots are reviewable in a dedicated stacked PR.
</success_criteria>

<output>
Record results in 261222-gyz-SUMMARY.md and update the handoff.
</output>
