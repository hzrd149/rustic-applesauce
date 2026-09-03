---
phase: 02
slug: demand-driven-websocket-lifecycle
status: validated
nyquist_compliant: true
wave_0_complete: true
created: 2026-09-03
---

# Phase 02 — Validation Strategy

> Reconstructed validation contract for the completed demand-driven WebSocket lifecycle phase.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | Rust built-in test harness with Tokio `test-util` |
| **Config file** | `Cargo.toml`, `rustfmt.toml` |
| **Quick run command** | `cargo test --lib transport::connection` |
| **Full suite command** | `cargo test --lib && cargo test --doc && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` |
| **Estimated runtime** | ~4 seconds |

---

## Sampling Rate

- **After every task commit:** Run the task's focused `cargo test --lib <module-or-test>` command.
- **After every plan wave:** Run `cargo test --lib`.
- **Before `$gsd-verify-work`:** Run the full suite command above.
- **Max feedback latency:** 5 seconds on the audited local toolchain.

---

## Requirement Coverage

| Requirement | Observable behavior | Primary automated evidence | Status |
|-------------|---------------------|----------------------------|--------|
| CONN-01 | Validated `ws://`/`wss://` managed construction is inert until demand and preserves validation causes | `transport::websocket::tests::invalid_endpoints_fail_before_connector_or_transport_allocation`; `transport::connection::tests::connection_config_rejects_each_invalid_field`; `transport::connection::runtime_tests::websocket_validation_preserves_causal_error` | ✅ green |
| CONN-02 | First demand opens one shared transport and final demand starts keep-alive | `streams::share::tests::concurrent_first_demand_opens_one_cold_session`; `transport::connection::tests::exported_managed_shared_factory_owns_finite_session`; `transport::connection::tests::last_demand_starts_keepalive_and_new_demand_cancels_it` | ✅ green |
| CONN-03 | Demand returning during keep-alive reuses the live transport | `streams::share::tests::demand_before_keep_alive_deadline_reuses_session`; `transport::connection::tests::last_demand_starts_keepalive_and_new_demand_cancels_it` | ✅ green |
| CONN-04 | Reconstruction is fresh-demand-driven, passively backoff-gated, and cancellable | `transport::connection::tests::terminal_session_requires_retry_resubscription`; `transport::connection::tests::cancelled_cooldown_never_constructs`; `transport::connection::tests::cooldown_wait_is_cancelled_when_all_demand_drops` | ✅ green |
| CONN-05 | Terminal trees dispose atomically; stale commands, timers, operations, and cleanup cannot affect replacements or unrelated work | `transport::connection::runtime_tests::dying_session_command_cannot_cross_into_replacement`; `transport::connection::tests::finite_session_schedule_backstop_never_reaches_replacement`; `relay::protocol::tests::retry_rebuilds_disposed_session_tree_without_generation_ids`; `relay::protocol::tests::saturated_request_cleanup_never_shuts_down_shared_socket` | ✅ green |
| CONN-06 | State observation reports current and changing status without creating demand | `transport::connection::epoch_free_tests::passive_observation_does_not_create_demand`; `transport::connection::tests::state_observation_is_passive_during_idle_and_cooldown` | ✅ green |
| CONN-07 | Ping/pong, clean-close, abnormal EOF, and bounded close timeout are handled correctly | `transport::websocket::tests::managed_peer_control_and_close_handshake`; `transport::websocket::tests::only_normal_close_completes_without_error`; `transport::websocket::tests::silent_peer_is_released_at_close_timeout`; `transport::connection::runtime_tests::managed_peer_drop_without_close_is_abnormal` | ✅ green |

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 02-01-01 | 01 | 1 | CONN-01, CONN-02, CONN-05 | T-02-01, T-02-02 | Bounded cold sharing and pre-allocation URL validation | integration | `cargo test --lib streams::share && cargo test --lib transport::websocket` | ✅ | ✅ green |
| 02-01-02 | 01 | 1 | CONN-05 | T-02-01 | Terminal/reset policies cannot retain stale generations | unit | `cargo test --lib streams::share` | ✅ | ✅ green |
| 02-01-03 | 01 | 1 | CONN-02, CONN-03 | T-02-01 | Keep-alive deadlines are cancellable and generation-safe | unit | `cargo test --lib streams::share` | ✅ | ✅ green |
| 02-02-01 | 02 | 2 | CONN-04 | T-02-04 | Backoff waits are passive, bounded, and cancellation-safe | unit | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-02-02 | 02 | 2 | CONN-06 | T-02-05 | Observation cannot initiate network work | unit | `cargo test --lib streams::operators && cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-02-03 | 02 | 2 | CONN-02, CONN-04, CONN-05 | T-02-04 | Shutdown disposes pending work without supervisor epochs | integration | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-03-01 | 03 | 3 | CONN-07 | T-02-06 | Control traffic stays internal and close is bounded | integration | `cargo test --lib transport::websocket` | ✅ | ✅ green |
| 02-03-02 | 03 | 3 | CONN-04, CONN-05 | T-02-01 | Relay operations terminate with their finite session | integration | `cargo test --lib relay::protocol && cargo test --doc` | ✅ | ✅ green |
| 02-03-03 | 03 | 3 | CONN-01–CONN-07 | — | Requirements and source remain epoch-free and internally consistent | audit | `cargo test --lib && cargo test --doc && cargo fmt --all -- --check && cargo clippy --all-targets -- -D warnings` | ✅ | ✅ green |
| 02-04-01 | 04 | 4 | CONN-01, CONN-02 | T-02-02 | Exported path validates before constructing one bounded session | integration | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-04-02 | 04 | 4 | CONN-04 | T-02-04 | Retry demand alone may reconstruct after cooldown | integration | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-04-03 | 04 | 4 | CONN-07 | T-02-06 | Managed adapter flushes controls and bounds shutdown | integration | `cargo test --lib transport::websocket` | ✅ | ✅ green |
| 02-05-01 | 05 | 5 | CONN-04, CONN-05 | T-02-01 | Replacement operations own a new finite tree | integration | `cargo test --lib relay::protocol` | ✅ | ✅ green |
| 02-05-02 | 05 | 5 | CONN-05 | T-02-01 | Public lifecycle contracts contain no correlation identifiers | audit | `cargo test --lib relay::protocol && cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-06-01 | 06 | 6 | CONN-05 | T-02-01 | Dying-session commands cannot cross into replacements | integration | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-06-02 | 06 | 6 | CONN-07 | T-02-06 | Premature EOF is abnormal and normal close remains clean | integration | `cargo test --lib transport::websocket && cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-06-03 | 06 | 6 | CONN-01 | T-02-02 | Configuration failures retain their originating cause | unit | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-07-01 | 07 | 7 | CONN-01–CONN-07 | T-02-01, T-02-06 | Managed lifecycle acceptance tests compile continuously | integration | `cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-07-02 | 07 | 7 | CONN-04, CONN-05 | T-02-01 | Relay regressions exercise finite-session ownership | integration | `cargo test --lib relay::protocol` | ✅ | ✅ green |
| 02-08-01 | 08 | 8 | CONN-01–CONN-07 | T-02-01 | Shared owns each real finite WebSocket resource tree | integration | `cargo test --lib streams::share && cargo test --lib transport::connection` | ✅ | ✅ green |
| 02-08-02 | 08 | 8 | CONN-05 | T-02-01 | Deterministic schedule classes exclude stale work | integration | `cargo test --lib transport::connection::tests::finite_session_schedule_backstop_never_reaches_replacement -- --exact` | ✅ | ✅ green |
| 02-09-01 | 09 | 9 | CONN-05 | T-02-01 | Finite request cleanup emits at most one matching CLOSE | unit | `cargo test --lib relay::protocol` | ✅ | ✅ green |
| 02-09-02 | 09 | 9 | CONN-05 | T-02-01 | Cleanup saturation remains operation-local | unit | `cargo test --lib relay::protocol` | ✅ | ✅ green |

---

## Wave 0 Requirements

Existing Rust test infrastructure covers all phase requirements. No Wave 0 additions are required.

---

## Manual-Only Verifications

All phase behaviors have automated verification.

---

## Validation Audit 2026-09-03

| Metric | Count |
|--------|-------|
| Gaps found | 0 |
| Resolved | 0 |
| Escalated | 0 |

Evidence from the audit run:

- `cargo test --lib`: 87 passed, 0 failed, 0 ignored.
- `cargo test --doc`: 2 passed, 0 failed.
- `cargo fmt --all -- --check`: passed.
- `cargo clippy --all-targets -- -D warnings`: passed.

---

## Validation Sign-Off

- [x] All tasks have automated verification.
- [x] Sampling continuity: no three consecutive tasks lack automated verification.
- [x] Existing infrastructure covers every requirement; no Wave 0 references are missing.
- [x] No watch-mode flags are used.
- [x] Feedback latency is below 5 seconds on the audited local toolchain.
- [x] `nyquist_compliant: true` is set in frontmatter.

**Approval:** approved 2026-09-03
