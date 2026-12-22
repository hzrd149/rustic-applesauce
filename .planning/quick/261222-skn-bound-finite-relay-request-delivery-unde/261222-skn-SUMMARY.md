The two loopback sync tests reproduced #8 at default capacities. Negentropy lost 113 replies, the paginated path lost 245, and both runs ended with empty stores. The managed socket now routes replies to bounded per-operation inboxes before broadcast. A stalled finite receiver can delay reads for up to five seconds. Live subscriptions retain observable lag. Custom sockets opt in through an inert routing callback.

Both paths now complete with 2,500 distinct events in the store. A separate local test delivers a 1,000-event request beside a live subscription with the pool broadcast capacity set to one.

| Local check | Result |
| --- | --- |
| Locked workspace tests with all features and targets | 2,424 passed |
| Documentation | 4 tests passed |
| Formatting and workspace Clippy with all targets, all features and warnings denied | Passed |
