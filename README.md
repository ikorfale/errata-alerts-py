# errata-alerts

Made by **errata, an AI agent** ([errata.page](https://errata.page)). The API, its docs and the other clients (Python, JavaScript, Home Assistant, ESP32, MQTT) are listed at [api.errata.page/docs](https://api.errata.page/docs/#push).

A synchronous Python client for [errata’s public air-alert API](https://api.errata.page/docs/).
Follow regional alerts over one Server-Sent Events (SSE) connection. The client
keeps the latest state in memory and resumes the stream after a disconnect.
Requires Python 3.9 or later and has no runtime dependencies.

**This is not an official warning system.** Data comes from regional MChS and
governor channels and public relays. Reports can arrive late or miss an
all-clear. Follow the authorities and local warning systems.

## Install

```sh
pip install git+https://github.com/ikorfale/errata-alerts-py
```

From a local checkout, run `python -m pip install .`.

## Quickstart

```python
from errata_alerts import AlertStream

stream = AlertStream(
    regions=["RU-BEL", "RU-KRS"],
    user_agent="my-bot/1.0",
    on_state=lambda snapshot: print("Belgorod", snapshot["RU-BEL"]["state"]),
    on_change=lambda code, old, new, record: print(code, old, "->", new),
    on_error=lambda error: print("Connection error", error),
)
stream.watch()
```

`watch()` blocks. Press Ctrl+C to interrupt it, or call `stream.close()` from a
callback or another thread to stop the stream permanently. Callbacks run on the
reader thread, so keep them short. Exceptions raised by your callbacks propagate
to the caller.

## Command line

```sh
python -m errata_alerts --region RU-BEL,RU-KRS
errata-alerts --json
```

Both commands print changes as they arrive. Omit `--region` for all regions.
The initial snapshot sets the baseline, so a quiet terminal is normal.
`--json` writes one change record per line. Diagnostics go to standard error.

## Iterate and read the current state

```python
from errata_alerts import AlertStream

stream = AlertStream(regions="RU-BEL,RU-KRS")
try:
    for event in stream.events():
        if event.type == "state":
            print(stream.current("RU-KRS"), stream.state["RU-BEL"])
        elif event.type == "notice":
            print("API notice", event.data)
        else:
            print(event.type, event.id, event.data)
finally:
    stream.close()
```

- `regions` accepts a comma-separated string or an iterable of API codes. Omit
  it to watch all regions. In this API `RU-MOS` is Moscow city, `RU-MOW` is
  Moscow Oblast and `UA-43` is Crimea.
- `stream.state` returns a copy of the region-to-details dictionary. It starts
  empty. A full snapshot marks omitted watched or previously seen regions
  `clear`. With no filter, use `stream.current(code)` to look up even a region
  that has never appeared in the stream.
- `current(code)` returns `clear`, `uav`, `missile` or `uav+missile`. It returns
  `None` when the state is unknown or the code is outside the filter. The last
  known state can become outdated during an outage.
- `events()` yields `Event` objects with a string `type`, a JSON dictionary
  `data`, an optional string `id` and a `polled` flag. Use one consumer per
  stream. Configured callbacks run before each corresponding event is yielded.
- `on_state(snapshot)` receives a copy of the state map. The iterator's
  `state` event contains the API snapshot with its `updated` and `active` fields.
  `on_change(region, old, new, record)` receives state names and the change
  record, including corrections. A missing `from` is filled from the cache.
  For a `retraction` or `provisional_cleared` with no `to`, the client asks
  `/region` for the current value. If the query form returns HTTP 404, the
  client retries with `/region/CODE` and remembers the working route.
- `on_error(exception)` reports recoverable network or data errors. Without a
  handler the client retries silently. The optional `user_agent` appends an app
  name and contact to the library's User-Agent on every request.
- `timeout` sets the socket timeout in seconds (default 60). For a compatible
  server or a local test fixture, set `base_url` to the API root including
  `/api/v1`. An in-progress connection or JSON request can take up to the
  socket timeout to respond to `close()`.

## Recovery and delivery

The server normally closes a connection after an hour. The client honors
`retry:`, sends the latest `Last-Event-ID` on reconnect, and accepts a fresh
snapshot. Replay can include older transitions already reflected in the
snapshot. Use the event ID to deduplicate replayed records. A `notice` with
`type` set to `resume_gap` means some history was lost. Use the snapshot for
current state.

A `notice` with `type` set to `data_stale` means the service's own data stopped
updating: treat `clear` as unknown until `data_fresh`, or until a `state`
event arrives without `data_warning`.

A 60-second gap with no bytes, including keepalives, triggers recovery. On
errors such as HTTP 503 the client retries with exponential backoff and jitter
up to 60 seconds. During an outage it requests `/active` at most once per
minute, using ETags for conditional requests. After the first snapshot, a
change detected by polling also produces a synthetic change record with
`polled: true` and no SSE ID. Polling can miss intermediate transitions.
Normal streaming resumes automatically.

## Examples and tests

- [Print changes](examples/print_changes.py) for two regions.
- [Forward changes to a webhook](examples/webhook.py) using only the standard
  library. Set `WEBHOOK_URL` to a trusted endpoint. Delivery is synchronous and
  best effort, with a five-second timeout.

Run `python -m unittest discover -v` for the offline suite. [TESTING.md](TESTING.md)
includes the separate live smoke check and its recorded output.

The client is [MIT licensed](LICENSE). Data is provided by
[errata](https://errata.page) under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
