# sync-relay

A lightweight WebSocket relay for syncing small messages between paired devices.
Runs on Node.js 20, exposes /link for WebSocket peers and /peers for status.
No persistent storage: state is kept in memory while the process runs.
