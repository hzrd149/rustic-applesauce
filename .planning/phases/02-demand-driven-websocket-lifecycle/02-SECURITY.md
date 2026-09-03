---
phase: 02
slug: demand-driven-websocket-lifecycle
status: verified
threats_open: 0
asvs_level: 1
block_on: high
created: 2026-09-03
verified: 2026-09-03
register_authored_at_plan_time: true
---

# Phase 02 — Security

> ASVS L1 verification of the threat registers authored across Plans 02-01 through 02-09.

## Trust Boundaries

| Boundary | Description | Data Crossing |
|----------|-------------|---------------|
| Consumer demand → shared lifecycle | Concurrent demand, cancellation, and keep-alive timing control allocation and teardown. | Operation state and timing |
| Relay URL → connector | Caller-selected endpoints reach WebSocket and TLS construction. | URL, DNS, TLS peer identity |
| Remote relay → WebSocket adapter | Peer-controlled frames, close metadata, sizes, and timing enter bounded processing. | Untrusted WebSocket frames |
| Session generation → command queue | Commands must remain scoped to the finite transport generation that admitted them. | Nostr frames and terminal errors |
| Transport events → relay operations | Terminal events drive operation completion and request cleanup. | Typed lifecycle and protocol events |

## Threat Register

| Threat ID | Category | Severity | Disposition | Mitigation / Evidence | Status |
|-----------|----------|----------|-------------|-----------------------|--------|
| 02-01/T-02-01 | Denial of Service | high | mitigate | Bounded shared broadcast and token-checked resets (`src/streams/share.rs`). | closed |
| 02-01/T-02-02 | Tampering | medium | mitigate | Pre-allocation `ws`/`wss` validation (`src/transport/websocket.rs`). | closed |
| 02-01/T-02-03 | Information Disclosure | low | accept | Intentional shared-source visibility; routing and authorization belong to later protocol/application layers. | closed |
| 02-01/T-02-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-02/T-02-04 | Denial of Service | high | mitigate | Passive bounded backoff, cancellation, and stability reset tests (`src/transport/connection.rs`). | closed |
| 02-02/T-02-05 | Tampering | high | mitigate | Session-local terminal state, pointer-checked clearing, and command draining. | closed |
| 02-02/T-02-06 | Information Disclosure | low | accept | Typed diagnostics intentionally exclude secrets; protocol payload inspection is outside this state surface. | closed |
| 02-02/T-02-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-03/T-02-07 | Denial of Service | high | mitigate | Validated frame/message/write bounds and bounded event/command channels. | closed |
| 02-03/T-02-08 | Tampering | medium | mitigate | Explicit close classifier preserves factual close codes and reasons. | closed |
| 02-03/T-02-09 | Denial of Service | high | mitigate | Close teardown is bounded by configured timeout. | closed |
| 02-03/T-02-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-04/T-02-04 | Spoofing | high | mitigate | Rustls/WebPKI validation retained; unsupported schemes rejected. | closed |
| 02-04/T-02-05 | Denial of Service | high | mitigate | Adapter resource limits and forced close deadline. | closed |
| 02-04/T-02-06 | Denial of Service | high | mitigate | One synchronized shared generation and demand-cancellation tests. | closed |
| 02-04/T-02-07 | Information Disclosure | medium | accept | Arbitrary relay selection is a library feature; embedding applications own host/network allowlisting. | closed |
| 02-04/T-02-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-05/T-02-08 | Tampering | high | mitigate | Terminal state precedes queue closure/draining; stale handles cannot reach replacements. | closed |
| 02-05/T-02-09 | Repudiation | medium | mitigate | Typed terminal errors are retained and tested across replacement. | closed |
| 02-05/T-02-10 | Denial of Service | high | mitigate | Only fresh retry demand constructs after passive backoff. | closed |
| 02-05/T-02-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-06/T-02-06-01 | Tampering | high | mitigate | Bounded session command queues close/drain at terminal transition; stale-send test active. | closed |
| 02-06/T-02-06-02 | Denial of Service | high | mitigate | One native bounded adapter and close deadline. | closed |
| 02-06/T-02-06-03 | Repudiation | high | mitigate | Premature EOF and abnormal close remain typed and affect backoff. | closed |
| 02-06/T-02-06-04 | Elevation of Privilege | medium | mitigate | Generation correlation remains private; public state carries no authority token. | closed |
| 02-06/T-02-06-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-07/T-02-07-01 | Tampering | high | mitigate | Critical regressions compile under `cfg(test)` with structural enforcement against false core gates. | closed |
| 02-07/T-02-07-02 | Repudiation | high | mitigate | Typed terminal and replacement behavior is actively tested. | closed |
| 02-07/T-02-07-03 | Denial of Service | medium | mitigate | Bounded best-effort cleanup, saturation, and stopped-driver tests. | closed |
| 02-07/T-02-07-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-08/T-02-08-01 | Tampering | high | mitigate | Atomic live-session state/sender snapshot and terminal queue draining. | closed |
| 02-08/T-02-08-02 | Denial of Service | high | mitigate | Bounded channels, passive backoff, and Shared-owned delayed reset. | closed |
| 02-08/T-02-08-03 | Repudiation | medium | mitigate | Deterministic terminal schedule asserts provenance and write counts. | closed |
| 02-08/T-02-08-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |
| 02-09/T-02-09-01 | Denial of Service | high | mitigate | Failed CLOSE cleanup cannot shut down the shared socket; unrelated traffic remains live. | closed |
| 02-09/T-02-09-02 | Tampering | medium | mitigate | Centralized, armed, request-ID-scoped cleanup provides exactly-once behavior. | closed |
| 02-09/T-02-09-03 | Repudiation | medium | mitigate | Deterministic fake socket records close IDs and shutdown calls. | closed |
| 02-09/T-02-09-SC | Tampering | high | mitigate | Existing locked Cargo dependency graph retained. | closed |

## Accepted Risks Log

| Risk ID | Threat Ref | Rationale | Accepted By | Date |
|---------|------------|-----------|-------------|------|
| AR-02-01 | 02-01/T-02-03 | Shared views intentionally observe one source; authorization is not a stream-sharing responsibility. | Project threat model | 2026-09-03 |
| AR-02-02 | 02-02/T-02-06 | Lifecycle diagnostics are typed and contain no secrets; payload policy belongs above this layer. | Project threat model | 2026-09-03 |
| AR-02-03 | 02-04/T-02-07 | A reusable relay library permits arbitrary relay URLs; deployments must impose their own allowlist policy. | Project threat model | 2026-09-03 |

## Security Audit Trail

| Audit Date | Threats Total | Closed | Open | Run By |
|------------|---------------|--------|------|--------|
| 2026-09-03 | 38 | 38 | 0 | gsd-security-auditor + orchestrator |

## Sign-Off

- [x] All threats have a disposition.
- [x] Accepted risks are documented.
- [x] `threats_open: 0` confirmed at the configured `high` threshold.
- [x] `status: verified` set in frontmatter.

**Approval:** verified 2026-09-03
