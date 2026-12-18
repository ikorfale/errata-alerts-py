"""Set WEBHOOK_URL to a trusted endpoint that accepts JSON POST requests."""

import json
import os
import sys
from http.client import HTTPException
from urllib.request import Request, urlopen

from errata_alerts import AlertStream


def forward(region, old, new, record):
    request = Request(
        os.environ["WEBHOOK_URL"],
        data=json.dumps(record).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    # Delivery is synchronous and best effort. Keep the receiving handler fast.
    try:
        with urlopen(request, timeout=5):
            pass
    except (OSError, HTTPException) as error:
        print(f"Failed to forward change for {region}: {error}", file=sys.stderr)


if __name__ == "__main__":
    if not os.environ.get("WEBHOOK_URL"):
        sys.exit("Set WEBHOOK_URL to your webhook endpoint.")
    stream = AlertStream(
        user_agent="webhook-forwarder/1.0",
        on_change=forward,
        on_error=lambda error: print(error, file=sys.stderr),
    )
    try:
        stream.watch()
    except KeyboardInterrupt:
        pass
