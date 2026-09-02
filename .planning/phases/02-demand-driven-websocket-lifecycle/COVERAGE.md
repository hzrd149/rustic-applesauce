# Phase 02 Coverage Audit

## External API Detector

**Decision: no external API application surface is integrated.** Phase 02 uses
`tokio-tungstenite` internally to implement RFC 6455 WebSocket transport. It
does not add a third-party application API, hosted service capability, SDK
resource model, or endpoint matrix. The dependency is therefore covered by
Rust compilation, protocol tests, and the threat register rather than an API
coverage table.

## Goal and Requirement Coverage

| Source | Coverage | Owner |
|---|---|---|
| Phase goal: demand-driven finite WebSocket lifecycle | Cold construction, configurable sharing, passive backoff, control handling, and finite teardown | Plans 01-03 |
| CONN-01 | Validated inert `ws://` and `wss://` construction | Plans 01, 03 |
| CONN-02 | First-demand construction and delayed final-demand reset | Plan 01 |
| CONN-03 | Demand returning during keep-alive cancels reset and reuses the shared session | Plan 01 |
| CONN-04 | Operation-scoped reconstruction passes through a passive cancellable backoff gate | Plans 02, 03 |
| CONN-05 | Shared state resets atomically before a later subscription constructs a new tree | Plans 01-03 |
| CONN-06 | Focused latest-value state and tap-fed diagnostics are passive | Plan 02 |
| CONN-07 | Control frames remain internal; close and EOF outcomes are typed | Plan 03 |

## Context Decision Audit

| Decision | Disposition | Plan |
|---|---|---|
| D-01 cold finite physical session | Implemented | 01, 03 |
| D-02 generation-free public lifecycle | Implemented at the public transport boundary | 03 |
| D-03 configurable generic share | Implemented | 01 |
| D-04 terminal delivery then reset | Implemented | 01 |
| D-05 ref-counted shared demand | Implemented | 01 |
| D-06 keep-alive as delayed share reset | Implemented | 01 |
| D-07 60-second default and immediate zero reset | Implemented | 01 |
| D-08 renewed demand cancels pending reset | Implemented | 01 |
| D-09 ergonomic helper and extra observables | Explicitly deferred; neither is required for Phase 02 correctness | Future ergonomic work |
| D-10 operation-scoped retry downstream of share | Implemented as explicit retry factory composition; NIP-01 policy remains Phase 03 | 01, 03 |
| D-11 deterministic configurable retry timing | Implemented | 02 |
| D-12 stateful passive construction backoff gate | Implemented | 02 |
| D-13 cancellable cooldown waiting | Implemented | 02 |
| D-14 only classified failures advance backoff | Implemented | 02, 03 |
| D-15 stable interval resets accumulated backoff | Implemented | 02 |
| D-16 generic transparent tap | Implemented | 02 |
| D-17 passive observation creates no socket demand | Implemented | 02 |
| D-18 focused typed observables | Implemented | 02 |
| D-19 latest-value connection state | Implemented | 02 |
| D-20 structural public state | Implemented | 02, 03 |
| D-21 internal Ping/Pong handling and flush | Implemented | 03 |
| D-22 explicit close classification | Implemented | 03 |
| D-23 bounded local close handshake | Implemented by configurable close timeout at the transport boundary | 03 |
| D-24 composable cold typed WebSocket primitive | Implemented | 01, 03 |

## Research and Threat Coverage

- The research-assigned cold-source/share architecture is implemented by Plan
  01; passive gate/tap/state composition is implemented by Plan 02; the frame
  adapter, close table, bounded tungstenite configuration, and retained codec
  migration are implemented by Plan 03.
- T-02-07 is mitigated by validated message, frame, and write-buffer limits.
- T-02-08 is mitigated by tungstenite framing and typed close code/reason
  preservation.
- T-02-09 is mitigated by the consumer-configurable five-second close deadline.
- T-02-SC remains satisfied: Phase 02 installs no package and retains the locked
  dependency graph.
