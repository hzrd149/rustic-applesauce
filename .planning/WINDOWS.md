---
schema_version: 1
open_count: 6
waived_count: 0
fixed_count: 0
total_count: 6
last_updated: 2026-09-02T20:54:57.128Z
---

# Broken Windows Ledger

> Cross-phase defect register. With `workflow.windows_enforce` enabled, `/gsd-ship` blocks while `open_count > 0`.
> Waive with `gsd-tools windows waive <id> "<reason>"` (reason required).
> Mark fixed with `gsd-tools windows fixed <id>`.

| id | phase | kind | file | line | description | status | reason | recorded_at | resolved_at |
|----|-------|------|------|------|-------------|--------|--------|-------------|-------------|
| 1 | 01 | unrun-verify | src/main.rs |  | Unscoped driver test command is blocked by pre-existing unrelated demo facade migration errors | open |  | 2026-08-31T17:02:20.395Z |  |
| 2 | 01 | unrun-verify | Cargo.toml |  | cargo check --lib blocked because the removed event_memory benchmark remains registered until its later manifest-cleanup plan | open |  | 2026-08-31T17:18:25.016Z |  |
| 3 | 01 | deviation | src/streams/multicast.rs |  | Completed fallible Replay construction promised by Plan 02 | open |  | 2026-08-31T17:29:15.066Z |  |
| 4 | 01 | deviation | Cargo.toml |  | Removed stale build registrations left by deferred source removal | open |  | 2026-08-31T17:29:15.162Z |  |
| 5 | 01 | deviation | src/demos/relay_common.rs |  | Migrated retained imports outside the plan incomplete declared file list | open |  | 2026-08-31T17:39:41.946Z |  |
| 6 | 02 | deviation | src/transport/connection.rs |  | Preserved clean completion and stable-interval backoff reset | open |  | 2026-09-02T20:54:57.128Z |  |

````json
[
  {
    "id": 1,
    "kind": "unrun-verify",
    "phase": "01",
    "file": "src/main.rs",
    "line": null,
    "description": "Unscoped driver test command is blocked by pre-existing unrelated demo facade migration errors",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-08-31T17:02:20.395Z",
    "resolved_at": null
  },
  {
    "id": 2,
    "kind": "unrun-verify",
    "phase": "01",
    "file": "Cargo.toml",
    "line": null,
    "description": "cargo check --lib blocked because the removed event_memory benchmark remains registered until its later manifest-cleanup plan",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-08-31T17:18:25.016Z",
    "resolved_at": null
  },
  {
    "id": 3,
    "kind": "deviation",
    "phase": "01",
    "file": "src/streams/multicast.rs",
    "line": null,
    "description": "Completed fallible Replay construction promised by Plan 02",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-08-31T17:29:15.066Z",
    "resolved_at": null
  },
  {
    "id": 4,
    "kind": "deviation",
    "phase": "01",
    "file": "Cargo.toml",
    "line": null,
    "description": "Removed stale build registrations left by deferred source removal",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-08-31T17:29:15.162Z",
    "resolved_at": null
  },
  {
    "id": 5,
    "kind": "deviation",
    "phase": "01",
    "file": "src/demos/relay_common.rs",
    "line": null,
    "description": "Migrated retained imports outside the plan incomplete declared file list",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-08-31T17:39:41.946Z",
    "resolved_at": null
  },
  {
    "id": 6,
    "kind": "deviation",
    "phase": "02",
    "file": "src/transport/connection.rs",
    "line": null,
    "description": "Preserved clean completion and stable-interval backoff reset",
    "status": "open",
    "reason": "",
    "recorded_at": "2026-09-02T20:54:57.128Z",
    "resolved_at": null
  }
]
````
