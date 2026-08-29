# Rustic Applesauce

## What This Is

Rustic Applesauce is an idiomatic Rust reimplementation of the stream-oriented foundations behind the Applesauce TypeScript libraries for Nostr application developers. It takes architectural inspiration from `applesauce-relay` without translating its RxJS API directly, using cleaner Rust primitives and stronger lifecycle, cancellation, backpressure, and performance semantics.

The first release, v0.1, focuses narrowly on reusable stream primitives and a fully stream-based, demand-driven connection pool for Nostr WebSocket relays. Later semantic-version milestones will build higher-level layers, beginning with a central reactive in-memory event store no earlier than v0.2.

## Core Value

Rust developers can compose reliable Nostr relay operations as lazy streams whose demand, connection lifetime, reconnection, cancellation, and backpressure behavior are explicit and predictable.

## Requirements

### Validated

- ✓ Core Nostr event and filter value types with matching and ordering semantics exist — existing code
- ✓ A Tokio-based managed WebSocket connection can expose lifecycle and frame events through bounded streams — existing prototype
- ✓ Explicit handle/driver separation is viable for keeping I/O ownership visible — existing prototype
- ✓ Typed NIP-01 request and publish streams are viable over the transport abstraction — existing prototype

### Active

- [ ] Define a small, coherent set of reusable Rust stream primitives for the relay layer and future library layers
- [ ] Provide demand-driven Nostr WebSocket connections that open when operation streams are consumed and become idle after demand disappears
- [ ] Provide a relay pool that reuses normalized relay connections and exposes individual relays and dynamic relay groups
- [ ] Support merged, deduplicated multi-relay subscriptions, finite EOSE-aware requests, and publishing
- [ ] Make reconnection, resubscription, cancellation, keep-alive, lag, and backpressure behavior explicit and testable
- [ ] Remove experimental event-store, model, relay-server, Unix-socket, JSONL, and `nak` code from the v0.1 surface
- [ ] Prepare v0.1 as a publishable release with stable public exports, documentation, examples, metadata, changelog, license, and automated quality checks

### Out of Scope

- Reactive event store, in-memory indexes, and model projections — deferred to v0.2 or a later semver milestone so v0.1 can stabilize the primitives they will consume
- Relay-server implementation and admission policies — the existing code was exploratory and will be rebuilt in a future milestone
- JSONL and `nak` relay backends — experimental implementations are not part of the v0.1 client library
- Unix-domain socket transport — v0.1 supports Nostr WebSocket relays only
- Direct API compatibility with TypeScript Applesauce or RxJS — this project favors idiomatic Rust APIs and may deliberately diverge for clarity and performance
- Production relay hosting, authentication policy, durable persistence, and server hardening — future library layers

## Context

Applesauce is a TypeScript/RxJS library family for reactive Nostr applications. Its relay package caches normalized relay instances, lazily establishes relay I/O from observable demand, retains idle connections for a configurable keep-alive period, composes dynamic relay groups, merges and deduplicates events, and supports request, subscription, publish, reconnect, and resubscribe flows.

This repository already contains substantial experiments across stream contracts, managed connections, typed NIP-01 operations, relay servers, persistence backends, stores, memory indexes, and models. The experiments established useful patterns—explicit driver ownership, bounded channels, lower-layer signal preservation, demand leases, and subscribe-before-snapshot projections—but the breadth now creates compile and maintenance pressure. v0.1 intentionally removes layers that are not required for the client relay pool and rebuilds outward from a smaller foundation.

The intended users are Rust developers building Nostr clients and libraries who want reactive composition without hidden background work or ambiguous resource ownership. The library should feel native to Rust and Tokio rather than like a mechanical port of RxJS types.

GSD milestones map directly to semantic versions. Completing a milestone means the corresponding version is tested, documented, packaged, and ready to publish, not merely that an internal implementation phase ended.

## Constraints

- **Runtime**: Tokio-based asynchronous execution — established by the current implementation and appropriate for WebSocket I/O
- **Transport**: Nostr WebSockets only for v0.1 — Unix sockets and non-network backends are deferred
- **Lifecycle**: Connections are demand-driven — consuming operation streams creates demand; loss of demand permits idle shutdown after configurable keep-alive
- **Resource use**: Internal queues and fan-out are bounded — lag and backpressure must be observable rather than hidden behind unbounded buffering
- **API design**: Idiomatic Rust over TypeScript compatibility — Applesauce is a behavioral reference, not an API specification
- **Release discipline**: Each milestone maps to a semantic version and ends release-ready — public docs, examples, metadata, changelog, license, CI, and tests are part of milestone scope
- **Scope control**: Deferred experimental layers may be removed during v0.1 — avoiding compile fixes and churn for code that will be redesigned later

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Make v0.1 the first GSD milestone and first library release | Planning milestones should map cleanly to semantic releases | — Pending |
| Focus v0.1 on stream primitives and the client relay pool | These are the foundation required by every later reactive layer | — Pending |
| Use demand-driven connections with configurable idle keep-alive | Matches the desired Applesauce behavior while keeping resource ownership predictable | — Pending |
| Use Applesauce as inspiration rather than copying its API | Rust permits cleaner primitives, stronger types, and lower-overhead implementations | — Pending |
| Defer the event store to v0.2 or later | Stabilizing stream and relay semantics first avoids maintaining dependent experimental code | — Pending |
| Remove relay servers, stores/models, Unix transport, JSONL, and `nak` experiments from v0.1 | They were exploratory and currently increase compile and change overhead without serving the release goal | — Pending |
| Treat release engineering as milestone work | A completed version must be publishable and consumable, not just implemented | — Pending |

## Evolution

This document evolves at phase transitions and milestone boundaries.

**After each phase transition** (via `$gsd-transition`):
1. Requirements invalidated? → Move to Out of Scope with reason
2. Requirements validated? → Move to Validated with phase reference
3. New requirements emerged? → Add to Active
4. Decisions to log? → Add to Key Decisions
5. "What This Is" still accurate? → Update if drifted

**After each milestone** (via `$gsd-complete-milestone`):
1. Full review of all sections
2. Core Value check — still the right priority?
3. Audit Out of Scope — reasons still valid?
4. Update Context with current state

---
*Last updated: 2026-08-29 after initialization*
