---
phase: "04"
slug: "pool-and-multi-relay-composition"
status: verified
threats_open: 0
asvs_level: 1
created: "2026-09-06"
---

# Phase 04 — Security

> ASVS L1 verification of the Phase 04 threat register and its implementation evidence.

## Trust Boundaries

| Boundary | Description | Data Crossing |
|----------|-------------|---------------|
| Caller inputs → relay identity and configuration | Untrusted URLs, membership, capacities, and callbacks enter bounded relay primitives. | Relay endpoints and resource policy |
| Concurrent callers → pool and operation state | Multiple tasks create, remove, configure, and activate shared identities. | Lifecycle demand and generation state |
| Child relays → group consumer | Independent relay values and failures cross merge and deduplication boundaries. | Tagged protocol results and events |
| Terminal signals → owned operation tree | Completion, timeout, cancellation, and membership changes tear down active children. | Lifecycle and cleanup state |

## Threat Register

| Threat ID | Category | Component | Severity | Disposition | Mitigation | Status |
|-----------|----------|-----------|----------|-------------|------------|--------|
| T-04-01 | Spoofing / Tampering | RelayIdentity parser and formatter | high | mitigate | WebSocket-only canonical parsing, credential/fragment rejection, identity-preserving serde/hash tests | closed |
| T-04-02 | Denial of Service | concurrent get-or-create | high | mitigate | Mutex-linearized installation with barrier-raced one-factory/one-driver proof | closed |
| T-04-03 | Elevation of Privilege / Tampering | stale pooled handles | high | mitigate | Generation guard on every activation with typed removal/shutdown outcomes | closed |
| T-04-04 | Denial of Service | removal and aggregate shutdown | high | mitigate | Out-of-band termination, no await under map lock, aggregate driver drains all children | closed |
| T-04-05 | Information Disclosure | arbitrary caller-selected relay host | medium | accept | Parsing performs no DNS/network work; endpoint policy remains with the embedding application | closed |
| T-04-SC | Tampering | Cargo package installation | high | mitigate | Approved exact direct versions and lockfile checksums | closed |
| T-04-06 | Denial of Service | replay-latest sharing and dedup LRU | high | mitigate | Validated bounded capacity, observable lag, and generation reset coverage | closed |
| T-04-07 | Tampering | complete_when shared activation | high | mitigate | One activation-local shared owner with structural teardown on first completion | closed |
| T-04-08 | Repudiation / Tampering | tagged readiness merge | medium | mitigate | Key attached before readiness merge; tag, value, and internal order preserved | closed |
| T-04-09 | Denial of Service | keyed child churn | high | mitigate | Synchronous replacement/removal, idempotent removal, and owned map teardown | closed |
| T-04-10 | Information Disclosure | generic extractor callback | low | accept | Only caller-selected keys are retained in a bounded activation-local in-memory LRU | closed |
| T-04-11 | Denial of Service | dynamic membership churn | high | mitigate | Normalized set diffs and behavioral proof of no restart, exact add, and exact removal | closed |
| T-04-12 | Repudiation | partial relay and publish outcomes | high | mitigate | Results tagged before merge; mixed success/failure provenance tested | closed |
| T-04-13 | Tampering | event dedup provenance | medium | mitigate | Event-ID-only dedup retains first provenance, passes non-events, and permits eviction re-emission | closed |
| T-04-14 | Denial of Service | silent relay request | high | mitigate | Separate EOSE grace and whole timeout with paused-time active-child teardown proof | closed |
| T-04-15 | Tampering / Denial of Service | terminal races | high | mitigate | Fused operation state and deterministic race matrix prove one terminal and at-most-once cleanup | closed |
| T-04-16 | Information Disclosure / Spoofing | caller-selected relay destinations | medium | accept | Structural WebSocket validity is enforced; destination policy remains application-owned | closed |
| T-04-G01 | Denial of Service | pooled operation delivery | high | mitigate | Every pooled operation crosses a bounded shared guard; overflow is a typed lag error and burst behavior is tested | closed |
| T-04-G02 | Denial of Service | complete_when arbitration | high | mitigate | Fair completion arbitration prevents a continuously ready downstream from starving teardown | closed |
| T-04-G03 | Tampering | composite request conditions | medium | mitigate | Immutable condition descriptions construct activation-local nested latch state | closed |
| T-04-G04 | Denial of Service | group completion and timeout ordering | high | mitigate | Fixed and dynamic requests compose bounded dedup, complete_when, then one fused outer timeout | closed |
| T-04-G05 | Repudiation | relay-tagged request outcomes | medium | mitigate | Relay provenance remains attached through deduplication and completion observation | closed |

## Accepted Risks Log

| Risk ID | Threat Ref | Rationale | Accepted By | Date |
|---------|------------|-----------|-------------|------|
| AR-04-01 | T-04-05 | Arbitrary public Nostr endpoints are required; parsing performs no DNS/network work and host allowlisting is an embedding policy. | Phase plan | 2026-09-06 |
| AR-04-02 | T-04-10 | Extractor-selected keys remain bounded, activation-local, in memory, and are neither logged nor persisted. | Phase plan | 2026-09-06 |
| AR-04-03 | T-04-16 | Arbitrary structurally valid WebSocket relays are an intended capability; destination policy belongs to the embedding application. | Phase plan | 2026-09-06 |

## Security Audit Trail

| Audit Date | Threats Total | Closed | Open | Run By |
|------------|---------------|--------|------|--------|
| 2026-09-06 | 17 | 17 | 0 | gsd-security-auditor |
| 2026-09-06 | 22 | 22 | 0 | gsd-security-auditor (post-gap re-audit) |

## Sign-Off

- [x] All threats have a disposition
- [x] Accepted risks documented in Accepted Risks Log
- [x] `threats_open: 0` confirmed
- [x] `status: verified` set in frontmatter

**Approval:** verified 2026-09-06
