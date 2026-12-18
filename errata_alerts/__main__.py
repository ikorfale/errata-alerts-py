"""Print air-alert changes as they arrive."""

import argparse
import json
import sys

from . import AlertStream


def main(argv=None):
    parser = argparse.ArgumentParser(prog="errata-alerts", description=__doc__)
    parser.add_argument(
        "--region",
        metavar="CODE[,CODE...]",
        help="watch only these regions, e.g. RU-BEL,RU-KRS (default: all)",
    )
    parser.add_argument(
        "--json", action="store_true", help="write one change record per line as JSON"
    )
    args = parser.parse_args(argv)

    def on_change(region, old, new, record):
        if args.json:
            line = json.dumps(record)
        else:
            at = record.get("at")
            prefix = f"{at} " if at else ""
            line = f"{prefix}{region}: {old} -> {new}"
        print(line, flush=True)

    first = [True]

    def on_state(snapshot):
        # print the current picture once at start, so the user sees the stream is alive
        if not first[0]:
            return
        first[0] = False
        if args.json:
            print(json.dumps({"type": "state", "snapshot": snapshot}), flush=True)
            return
        codes = [c.strip().upper() for c in args.region.split(",")] if args.region else None
        active = {c: (r.get("state") if isinstance(r, dict) else r) for c, r in snapshot.items()}
        if codes:
            print("now: " + ", ".join(f"{c} {active.get(c, 'clear')}" for c in codes), flush=True)
        else:
            print("now: " + (", ".join(f"{c} {s}" for c, s in sorted(active.items()) if s != "clear") or "all clear"), flush=True)

    def on_error(error):
        print(f"{parser.prog}: {error}", file=sys.stderr, flush=True)

    try:
        stream = AlertStream(
            regions=args.region, on_state=on_state, on_change=on_change, on_error=on_error
        )
    except ValueError as error:
        parser.error(str(error))

    try:
        stream.watch()
    except KeyboardInterrupt:
        return 130
    finally:
        stream.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
