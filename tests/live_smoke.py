"""Manual live check only. Run once with python -m tests.live_smoke."""

import json
import threading
import time
from datetime import datetime, timezone

from errata_alerts import AlertStream, __version__


def main():
    def fail(error):
        # No automatic retry or fallback traffic during a live check.
        raise error

    stream = AlertStream(user_agent="live-smoke/1.0", on_error=fail)
    start = time.monotonic()
    states = 0
    print(datetime.now(timezone.utc).isoformat(), "errata-alerts", __version__)
    timer = threading.Timer(30, stream.close)
    timer.start()
    try:
        for event in stream.events():
            if event.polled:
                raise RuntimeError("unexpected polling fallback")
            if event.type == "state":
                states += 1
                data = event.data
                summary = {
                    "updated": data["updated"],
                    "active": {item["region"]: item["state"] for item in data["active"]},
                }
                print("state", json.dumps(summary, sort_keys=True))
            else:
                print(event.type, "id", event.id)
    finally:
        timer.cancel()
        stream.close()
    if not states:
        raise SystemExit("No SSE state event received")
    print(f"PASS  {states} SSE state event(s) in {time.monotonic() - start:.1f}s")


if __name__ == "__main__":
    main()
