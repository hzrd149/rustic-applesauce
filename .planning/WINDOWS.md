---
schema_version: 1
open_count: 1
waived_count: 0
fixed_count: 0
total_count: 1
last_updated: 2026-08-31T17:02:20.395Z
---

# Broken Windows Ledger

> Cross-phase defect register. With `workflow.windows_enforce` enabled, `/gsd-ship` blocks while `open_count > 0`.
> Waive with `gsd-tools windows waive <id> "<reason>"` (reason required).
> Mark fixed with `gsd-tools windows fixed <id>`.

| id | phase | kind | file | line | description | status | reason | recorded_at | resolved_at |
|----|-------|------|------|------|-------------|--------|--------|-------------|-------------|
| 1 | 01 | unrun-verify | src/main.rs |  | Unscoped driver test command is blocked by pre-existing unrelated demo facade migration errors | open |  | 2026-08-31T17:02:20.395Z |  |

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
  }
]
````
