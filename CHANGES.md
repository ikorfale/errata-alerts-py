# Changes

## 0.1.0

- Added the synchronous `errata_alerts.AlertStream` client for Python 3.9+
  with region filters, callbacks, an event iterator, blocking `watch()` and
  current state lookups.
- Implemented SSE parsing, idle detection, resumption with `Last-Event-ID`,
  server-directed reconnect delays and jittered backoff. Added conditional
  polling during outages and region lookups for incomplete corrections.
- Added `python -m errata_alerts` and the `errata-alerts` command with text
  and JSON Lines output, plus examples for printing and forwarding changes.
- Added MIT licensing, packaging metadata, installation and usage instructions,
  offline tests, a GitHub Actions workflow and a separate live smoke check.
