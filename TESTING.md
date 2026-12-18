# Testing

## Offline suite

Run from the repository root with Python 3.9 or later. No installation or
third-party test runner is needed.

```sh
python -m unittest discover -v
```

On 18 December 2026 all 24 tests passed on CPython 3.9.25 and 3.14.4 on
Linux, including a run with `-W error::ResourceWarning`. The GitHub Actions
workflow runs the offline suite on both Python versions.

The tests use loopback HTTP servers, in-memory byte streams and a local socket
pair. They exercise framing, partial reads, silent connections, filtering,
state replacement, corrections, callbacks, iterator lifecycle and the CLI.
A scripted server closes the stream and checks the reconnect's
`Last-Event-ID`. HTTP 503 responses exercise the retry schedule, the 60-second
poll limit, conditional requests and recovery. A simulated clock tests the poll
boundary without a minute-long wait.

## Manual live smoke check

```sh
python -u -m tests.live_smoke
```

This command opens the public stream at `https://api.errata.page/api/v1/stream`
without a region filter. Run it sparingly. It stops after about 30 seconds,
fails on a connection error or polling fallback, and requires an SSE `state`
event. It prints a compact summary of the snapshot. The smoke check is
excluded from test discovery and CI.

Recorded output from one live stream on CPython 3.14.4, with times in UTC.
These values are a historical test result.

```text
2026-12-18T04:36:47.569157+00:00 errata-alerts 0.1.0
state {"active": {"RU-AD": "missile", "RU-KDA": "uav", "RU-LEN": "uav", "RU-SAR": "uav"}, "updated": "2026-12-18T04:36:20.543Z"}
notice id None
PASS  1 SSE state event(s) in 30.0s
```

## Region lookup compatibility

On the same date, a separate check of the correction lookup returned HTTP 404
for `/api/v1/region?region=RU-KRS`. The documented path
`/api/v1/region/RU-KRS` returned a JSON object with the matching region and
a state field. The offline suite tests both URL forms, including reuse of the
working path after a 404.
