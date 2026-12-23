---
phase: quick-261223-gai
plan: 01
autonomous: true
---

# Rust slop gates

1. Configure a pinned Rust-aware scanner with one checked-in minimum of 100. Provide one read-only local entry point and verify the Rust files and engines it actually checks. Keep source cleanup out of this task.
2. Exercise clean and failing Rust examples, test how the shared minimum changes the result, and document the command and scope. Run it in an independent CI job so a score failure leaves parity and coverage visible.
3. Open a ready-for-review PR from the latest default branch, confirm its checks and mergeability, and record any score failures without lowering the threshold. GitHub uses `master` for the mainline.
