# External API Coverage Decision

No external application API surface is integrated in Phase 02.

The phase composes WebSocket protocol transport using the existing `tokio-tungstenite` dependency. Relay endpoints are user-selected protocol peers, not a vendor API/SDK whose capability catalog must be enumerated. Therefore an external endpoint coverage matrix is not applicable; WebSocket handshake, frame, control, close, size-bound, failure, and cancellation behavior are covered directly by the Phase 02 plans and deterministic fake-transport tests.
