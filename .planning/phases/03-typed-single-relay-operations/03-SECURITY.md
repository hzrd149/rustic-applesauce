---
phase: 03
slug: typed-single-relay-operations
status: verified
threats_open: 0
asvs_level: 1
created: 2026-09-05
---

# Phase 03 — Security

> Per-phase security contract for typed single-relay operations. Verification is ASVS L1 and blocks on unresolved high- or critical-severity threats.

---

## Trust Boundaries

| Boundary | Description | Data Crossing |
|----------|-------------|---------------|
| Relay transport → NIP-01 decoder | Remote frames, identifiers, event payloads, acknowledgement text, and message sizes are untrusted. | JSON text and typed relay messages |
| Consumer input → REQ encoder/admission | Public filters become wire messages and may allocate routing and transport demand. | Nostr filters and subscription IDs |
| Shared relay source → operation router | Relay-selected identifiers and terminal signals must remain scoped to the correct activation. | `EVENT`, `EOSE`, `CLOSED`, `OK`, and parent signals |
| Operation lifecycle → shared transport | Activation, timeout, retry, cancellation, and cleanup affect bounded shared resources. | Demand leases, reply views, timers, and `CLOSE` commands |
| Local EVENT admission → remote persistence | Failure after admission cannot prove whether the remote relay stored the event. | Event IDs, acknowledgements, and transport failures |
| User decisions → verification contracts | A stale or broad override could conceal a runtime requirement gap. | Roadmap wording and verification provenance |

---

## Threat Register

| Threat ID | Category | Component | Severity | Disposition | Mitigation | Status |
|-----------|----------|-----------|----------|-------------|------------|--------|
| T-03-01 | Denial of Service | NIP-01 decoder | high | mitigate | Structural decoding, subscription-ID length validation, typed nonfatal diagnostics, and malformed-input regression table (`src/relay/protocol.rs:150`, `src/relay/protocol.rs:2164`). | closed |
| T-03-02 | Spoofing | Activation-local routing | high | mitigate | Fresh activation IDs and exact-ID routing are exercised under concurrent interleaving (`src/relay/protocol.rs:1525`, `src/relay/protocol.rs:1563`). | closed |
| T-03-03 | Denial of Service | Cleanup and fan-out | high | mitigate | Bounded views expose lag; cleanup uses nonblocking operation-local `CLOSE` without socket shutdown (`src/relay/protocol.rs:942`, `src/relay/protocol.rs:1344`, `src/relay/protocol.rs:2012`). | closed |
| T-03-SC | Tampering | Cargo dependencies | high | mitigate | Phase execution made no dependency changes; the existing `Cargo.toml` and `Cargo.lock` graph was retained. | closed |
| T-03-02-01 | Denial of Service | Finite request timeout | high | mitigate | An activation-scoped whole-operation timeout is applied, with traffic-not-resetting-deadline coverage (`src/relay/protocol.rs:983`, `src/relay/protocol.rs:1643`). | closed |
| T-03-02-02 | Tampering | Retry attempt state | medium | mitigate | Retry reconstructs fresh operation state after dropping the prior child; regressions cover distinct attempts and retained values (`src/streams/operators.rs:67`, `src/streams/operators.rs:795`, `src/relay/protocol.rs:1677`). | closed |
| T-03-02-03 | Denial of Service | Nested factory cancellation | high | mitigate | Factory timeout/share ownership drops the active child tree when the outer execution or final view is dropped (`src/streams/operators.rs:833`, `src/streams/operators.rs:853`). | closed |
| T-03-02-SC | Tampering | Cargo dependencies | high | mitigate | Tokio/futures came from the retained lockfile; no package-manager install or manifest/lockfile change was introduced. | closed |
| T-03-03-01 | Tampering | Convenience publish replay | high | mitigate | Convenience publish performs one attempt; only explicit generic retry may replay and is documented as duplicate-capable (`src/relay/protocol.rs:1181`, `src/relay/protocol.rs:1852`, `README.md:218`). | closed |
| T-03-03-02 | Spoofing | `OK` correlation | high | mitigate | Immutable event IDs are exact-matched and unrelated acknowledgements are ignored under concurrent interleaving (`src/relay/protocol.rs:1731`, `src/relay/protocol.rs:2095`). | closed |
| T-03-03-03 | Information Disclosure | Relay acknowledgement/diagnostic text | medium | mitigate | Untrusted text stays typed and reusable library modules do not log it; application presentation responsibility is documented (`README.md:128`, `README.md:169`). | closed |
| T-03-03-SC | Tampering | Cargo dependencies | high | mitigate | No dependency was installed or changed; the locked Cargo graph was preserved. | closed |
| T-03-04-01 | Tampering | ROADMAP/NIP1-03 lifecycle contract | medium | mitigate | Canonical wording records one REQ per fresh activation, typed terminal loss, and explicit reconstruction (`.planning/ROADMAP.md:149`, `.planning/REQUIREMENTS.md:32`). | closed |
| T-03-04-02 | Repudiation | Verification override provenance | medium | mitigate | The override records the exact historical truth, D-06/D-09 rationale, accepting party, and timestamp (`03-VERIFICATION.md:9`). | closed |
| T-03-04-SC | Tampering | Cargo dependencies | low | accept | Documentation-only closure changed no production code or dependency files. | closed |
| T-03-05-01 | Tampering | `ClientMessage::Req` and public REQ factories | high | mitigate | Shared zero-filter validation preserves typed invalid-input errors before view, ID, demand, or send activation (`src/relay/protocol.rs:150`, `src/relay/protocol.rs:685`, `src/relay/protocol.rs:2250`). | closed |
| T-03-05-02 | Denial of Service | Finite request EOSE lifecycle | high | mitigate | Once-only `CLOSE` is attempted and the demand-owning reply view is dropped before EOSE becomes observable (`src/relay/protocol.rs:1062`, `src/relay/protocol.rs:2326`). | closed |
| T-03-05-03 | Repudiation | Subscribe/request reply-view exhaustion | high | mitigate | Admitted source exhaustion maps to concrete `ReplyViewExhausted` terminal errors with subscribe/request regressions (`src/relay/protocol.rs:967`, `src/relay/protocol.rs:1075`, `src/relay/protocol.rs:2343`). | closed |
| T-03-05-04 | Tampering | Publish post-admission outcome | high | mitigate | Admitted reply exhaustion is classified as an indeterminate cause and convenience publishing retains no implicit replay (`src/relay/protocol.rs:1258`, `src/relay/protocol.rs:2374`). | closed |
| T-03-05-05 | Information Disclosure | Relay acknowledgement/reason text | low | accept | Verbatim relay text is required by the public contract; the library adds no logging or presentation channel. | closed |
| T-03-05-SC | Tampering | Cargo dependency supply chain | low | accept | The gap closure reused the locked graph and made no package-manager, manifest, or lockfile change. | closed |

*Status: open · closed · open — below high threshold (non-blocking)*

---

## Accepted Risks Log

| Risk ID | Threat Ref | Rationale | Accepted By | Date |
|---------|------------|-----------|-------------|------|
| AR-03-01 | T-03-04-SC | Documentation-only reconciliation introduced no dependency or runtime supply-chain exposure. | Phase 03 plan approval | 2026-09-04 |
| AR-03-02 | T-03-05-05 | Relay-provided acknowledgement and reason text must remain verbatim; safe rendering belongs to consuming applications and the library does not log it. | Phase 03 plan approval | 2026-09-05 |
| AR-03-03 | T-03-05-SC | Gap closure introduced no dependency changes and reused the committed Cargo lockfile. | Phase 03 plan approval | 2026-09-05 |

---

## Security Audit Trail

| Audit Date | Threats Total | Closed | Open | Run By |
|------------|---------------|--------|------|--------|
| 2026-09-05 | 21 | 21 | 0 | Codex secure-phase orchestrator (ASVS L1) |

### Security Audit 2026-09-05

| Metric | Count |
|--------|-------|
| Threats found | 21 |
| Closed | 21 |
| Open | 0 |

Summary threat reviews introduced no unmapped attack surface: they restate the registered controls for bounded decoding/routing, finite deadlines and cleanup, exact publish correlation, replay safety, decision provenance, invalid-input admission, and typed source exhaustion.

---

## Sign-Off

- [x] All threats have a disposition (mitigate / accept / transfer)
- [x] Accepted risks documented in Accepted Risks Log
- [x] `threats_open: 0` confirmed
- [x] `status: verified` set in frontmatter

**Approval:** verified 2026-09-05
