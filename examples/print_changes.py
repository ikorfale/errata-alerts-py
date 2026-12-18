"""Print changes for two regions. Stop with Ctrl+C."""

import sys

from errata_alerts import AlertStream


def print_change(region, old, new, record):
    print(f"{region}: {old} -> {new}", flush=True)


if __name__ == "__main__":
    stream = AlertStream(
        regions=["RU-BEL", "RU-KRS"],
        user_agent="print-changes/1.0",
        on_change=print_change,
        on_error=lambda error: print(error, file=sys.stderr),
    )
    try:
        stream.watch()
    except KeyboardInterrupt:
        pass
