"""Exercise AlertStream through real HTTP connections to a loopback server."""

import json
import socket
import threading
import unittest
from contextlib import closing
from itertools import islice
from unittest.mock import call, patch
from urllib.parse import parse_qs, urlsplit

from errata_alerts import AlertStream, __version__
from tests.fake_server import FakeServer


def snapshot(*items):
    return {
        "updated": "2026-01-01T00:00:00Z",
        "active": [{"region": region, "state": state} for region, state in items],
    }


def event(kind, data, event_id=None):
    prefix = "" if event_id is None else f"id: {event_id}\n"
    return f"{prefix}event: {kind}\ndata: {json.dumps(data)}\n\n"


@patch("errata_alerts._client._DEFAULT_RETRY", 0.01)
class AlertStreamTests(unittest.TestCase):
    def setUp(self):
        self.server = FakeServer()
        self.server.start()
        self.addCleanup(self.server.close)
        self.errors = []

    def make_client(self, **options):
        stream = AlertStream(
            base_url=self.server.base_url, on_error=self.errors.append, **options
        )
        # Bound a failing test even when the client keeps trying to reconnect.
        watchdog = threading.Timer(5, stream.close)
        watchdog.daemon = True
        watchdog.start()
        self.addCleanup(watchdog.cancel)
        self.addCleanup(stream.close)
        return stream

    def take(self, stream, count):
        with closing(stream.events()) as events:
            received = list(islice(events, count))
        self.assertEqual(len(received), count, self.errors)
        return received

    def endpoints(self):
        return [urlsplit(path).path.split("/")[-1] for path, _ in self.server.requests]

    def test_resume_after_clean_close_and_replace_snapshot(self):
        initial = snapshot(("RU-BEL", "uav"))
        change = {"region": "RU-BEL", "from": "uav", "to": "missile", "n": 73}
        notice = {"type": "resume_gap"}
        self.server.queue(
            "stream",
            "retry: 5\n\n"
            + event("state", initial)
            + ": keepalive\n\n"
            + event("change", change, 73)
            + event("notice", notice),
        )
        self.server.queue("stream", event("state", snapshot(("RU-KRS", "uav"))))
        snapshots, changes = [], []
        # The server's retry field must override this much longer default.
        with patch("errata_alerts._client._DEFAULT_RETRY", 120):
            stream = self.make_client(
                regions=["RU-BEL", "RU-KRS"],
                user_agent="test-app/1",
                on_state=snapshots.append,
                on_change=lambda *args: changes.append(args),
            )
            events = self.take(stream, 4)

        self.assertEqual([e.type for e in events], ["state", "change", "notice", "state"])
        self.assertEqual(events[1].id, "73")
        self.assertEqual(events[2].data, notice)
        self.assertEqual(changes, [("RU-BEL", "uav", "missile", change)])
        self.assertEqual(snapshots[0]["RU-BEL"]["state"], "uav")
        self.assertEqual(snapshots[0]["RU-KRS"]["state"], "clear")
        self.assertEqual(stream.state["RU-BEL"]["state"], "clear")
        self.assertEqual(stream.state["RU-KRS"]["state"], "uav")
        self.assertEqual(snapshots[1], stream.state)
        self.assertEqual(self.endpoints(), ["stream", "stream"])
        first, second = self.server.requests
        self.assertNotIn("Last-Event-ID", first[1])
        self.assertEqual(second[1]["Last-Event-ID"], "73")
        for path, headers in self.server.requests:
            self.assertEqual(parse_qs(urlsplit(path).query), {"region": ["RU-BEL,RU-KRS"]})
            self.assertIn("text/event-stream", headers["Accept"])
            ua = headers["User-Agent"]
            self.assertIn("/" + __version__, ua)
            self.assertIn("https://github.com/ikorfale/errata-alerts-py", ua)
            self.assertIn("test-app/1", ua)
        self.assertEqual(self.errors, [])

    def test_watch_filters_regions_and_can_close_in_callback(self):
        self.server.queue(
            "stream",
            event("state", snapshot(("RU-LIP", "uav")))
            + event("change", {"region": "RU-LIP", "to": "clear"}, 17)
            + event("change", {"region": "RU-KRS", "to": "missile"}, 18)
            + event("change", {"region": "RU-BEL", "to": "uav"}, 19),
        )
        changes = []

        def stop(region, old, new, record):
            changes.append((region, old, new))
            stream.close()

        stream = self.make_client(regions="RU-BEL,RU-KRS", on_change=stop)
        self.assertIsNone(stream.current("RU-BEL"))
        stream.watch()
        self.assertEqual(changes, [("RU-KRS", "clear", "missile")])
        self.assertEqual(set(stream.state), {"RU-BEL", "RU-KRS"})
        self.assertEqual(stream.state["RU-KRS"]["state"], "missile")
        self.assertEqual(stream.state["RU-BEL"]["state"], "clear")
        self.assertIsNone(stream.current("RU-LIP"))
        self.assertEqual(self.errors, [])

    def test_replay_delivers_history_without_rewinding_current_state(self):
        self.server.queue(
            "stream",
            event("state", snapshot())
            + event("change", {"region": "RU-BEL", "to": "uav"}, 100),
        )
        replay = {
            "region": "RU-BEL", "from": "uav", "to": "clear",
            "at": "2025-12-31T23:59:59Z",
        }
        live = {"region": "RU-BEL", "to": "uav+missile", "at": "2026-01-01T00:00:01Z"}
        self.server.queue(
            "stream",
            event("state", snapshot(("RU-BEL", "missile")))
            + event("change", replay, 101)
            + event("change", live, 102),
        )
        seen = []

        def observe(region, old, new, record):
            seen.append((old, new, stream.current(region)))

        stream = self.make_client(on_change=observe)
        self.take(stream, 5)
        self.assertEqual(seen, [
            ("clear", "uav", "uav"),
            ("uav", "clear", "missile"),
            ("missile", "uav+missile", "uav+missile"),
        ])
        self.assertEqual(self.errors, [])

    def test_invalid_snapshots_preserve_the_previous_alert(self):
        self.server.queue(
            "stream",
            event("state", snapshot(("RU-BEL", "missile")))
            + event("state", snapshot(("RU-BEL", "uav"), ("RU-KRS", "invalid"))),
        )
        self.server.queue("active", {"error": "missing data"})
        self.server.queue("stream", event("state", snapshot()))
        stream = self.make_client()
        stream.on_error = lambda exc: self.errors.append((exc, stream.current("RU-BEL")))
        self.take(stream, 2)
        self.assertEqual([state for _, state in self.errors], ["missile", "missile"])
        self.assertEqual(stream.current("RU-BEL"), "clear")

    def test_callback_error_propagates_without_reconnecting(self):
        def fail(snapshot):
            raise ValueError("application failure")

        self.server.queue("stream", event("state", snapshot()))
        stream = self.make_client(on_state=fail)
        with self.assertRaisesRegex(ValueError, "application failure"):
            stream.watch()
        self.assertEqual(self.endpoints(), ["stream"])
        self.assertEqual(self.errors, [])

    def test_detached_state_and_single_consumer(self):
        initial = snapshot(("UA-43", "uav"))
        initial["active"][0]["by"] = ["relay"]
        self.server.queue("stream", event("state", initial), hold=True)
        stream = self.make_client()
        with closing(stream.events()) as events:
            state = next(events)
            state.data["active"][0]["by"].clear()
            stream.state["UA-43"]["by"].append("another")
            self.assertEqual(stream.state["UA-43"]["by"], ["relay"])
            self.assertEqual(stream.current("ru-krs"), "clear")
            with self.assertRaisesRegex(RuntimeError, "consumer"):
                next(stream.events())
        stream.close()
        self.assertEqual(list(stream.events()), [])
        self.assertEqual(self.endpoints(), ["stream"])

    def test_replayed_correction_uses_fresh_region_lookup(self):
        self.server.queue(
            "stream",
            event("state", snapshot())
            + event("change", {"region": "RU-BEL", "to": "uav"}, 12),
        )
        correction = {"region": "RU-BEL", "at": "2025-12-31T23:59:59Z"}
        self.server.queue(
            "stream",
            event("state", snapshot())
            + event("provisional_cleared", correction, 13),
        )
        self.server.queue("region", {"region": "RU-BEL", "state": "missile"})
        stream = self.make_client()
        events = self.take(stream, 4)
        self.assertEqual(events[-1].data["to"], "missile")
        self.assertEqual(stream.current("RU-BEL"), "missile")
        self.assertEqual(self.errors, [])

    def test_corrections_only_refetch_when_target_state_is_missing(self):
        self.server.queue(
            "stream",
            event("state", snapshot(("RU-KRS", "missile")))
            + event("retraction", {"region": "RU-KRS"}, 52)
            + event("provisional_cleared", {"region": "RU-KRS", "to": "clear"}, 53),
        )
        self.server.queue("region", {"region": "RU-KRS", "state": "uav"})
        changes = []
        stream = self.make_client(
            regions="RU-KRS", on_change=lambda *args: changes.append(args[:3])
        )
        events = self.take(stream, 3)
        self.assertEqual([e.type for e in events], ["state", "retraction", "provisional_cleared"])
        self.assertEqual(
            changes, [("RU-KRS", "missile", "uav"), ("RU-KRS", "uav", "clear")]
        )
        self.assertEqual(stream.state["RU-KRS"]["state"], "clear")
        self.assertEqual(self.endpoints(), ["stream", "region"])
        self.assertEqual(self.server.requests[1][0], "/api/v1/region?region=RU-KRS")
        self.assertEqual(self.errors, [])

    def test_corrections_remember_path_form_if_query_route_is_missing(self):
        self.server.queue(
            "stream",
            event("state", snapshot())
            + event("retraction", {"region": "RU-KRS"}, 15)
            + event("provisional_cleared", {"region": "RU-BEL"}, 16),
        )
        self.server.queue("region", status=404)
        self.server.queue("region/RU-KRS", {"region": "RU-KRS", "state": "uav"})
        self.server.queue("region/RU-BEL", {"region": "RU-BEL", "state": "missile"})
        stream = self.make_client(user_agent="correction-test/1")
        self.take(stream, 3)
        self.assertEqual(stream.current("RU-KRS"), "uav")
        self.assertEqual(stream.current("RU-BEL"), "missile")
        self.assertEqual(
            [path for path, _ in self.server.requests],
            [
                "/api/v1/stream",
                "/api/v1/region?region=RU-KRS",
                "/api/v1/region/RU-KRS",
                "/api/v1/region/RU-BEL",
            ],
        )
        for _, headers in self.server.requests:
            self.assertIn("correction-test/1", headers["User-Agent"])
        self.assertEqual(self.errors, [])

    def test_idle_peer_triggers_poll_and_reconnect(self):
        current = snapshot(("RU-BEL", "uav"))
        self.server.queue(
            "stream",
            event("state", snapshot())
            + event("change", {"region": "RU-BEL", "to": "uav"}, 96)
            + ": keepalive\n\n",
            hold=True,
        )
        self.server.queue("active", current)
        self.server.queue("stream", event("state", current))
        stream = self.make_client(timeout=0.2)
        self.take(stream, 4)
        self.assertEqual(self.endpoints(), ["stream", "active", "stream"])
        self.assertEqual(self.server.requests[-1][1]["Last-Event-ID"], "96")
        self.assertEqual(stream.state["RU-BEL"]["state"], "uav")
        self.assertEqual(len(self.errors), 1)
        self.assertIsInstance(self.errors[0], (socket.timeout, TimeoutError))

    @patch("errata_alerts._client.time")
    @patch("errata_alerts._client.random.uniform", return_value=0)
    def test_503_uses_bounded_backoff_and_throttles_polls(self, jitter, clock):
        # Check the 60-second boundary without a real wait.
        clock.monotonic.side_effect = [0.0, 59.0, 60.0, 119.0]
        for _ in range(4):
            self.server.queue("stream", status=503)
        self.server.queue(
            "active", snapshot(("RU-KRS", "missile"), ("RU-LIP", "uav")), etag='"v1"'
        )
        self.server.queue("active", status=304)
        self.server.queue("stream", event("state", snapshot()))
        snapshots = []
        with patch("errata_alerts._client._DEFAULT_RETRY", 10):
            stream = self.make_client(
                regions="RU-KRS", user_agent="test-app/1", on_state=snapshots.append
            )
            self.take(stream, 2)
        self.assertEqual(
            jitter.call_args_list, [call(10, 20), call(20, 40), call(30, 60), call(30, 60)]
        )
        self.assertEqual(
            self.endpoints(),
            ["stream", "active", "stream", "stream", "active", "stream", "stream"],
        )
        self.assertEqual(self.server.requests[1][0], "/api/v1/active")
        self.assertIn("test-app/1", self.server.requests[1][1]["User-Agent"])
        self.assertEqual(set(snapshots[0]), {"RU-KRS"})
        self.assertEqual(snapshots[0]["RU-KRS"]["state"], "missile")
        self.assertEqual(snapshots[1]["RU-KRS"]["state"], "clear")
        self.assertEqual([error.code for error in self.errors], [503] * 4)

    @patch("errata_alerts._client._POLL_INTERVAL", 0)
    def test_poll_revalidates_etag_and_only_reports_actual_changes(self):
        for _ in range(3):
            self.server.queue("stream", status=503)
        self.server.queue("active", snapshot(("RU-BEL", "uav")), etag='"v1"')
        self.server.queue("active", status=304)
        self.server.queue("active", snapshot(), etag='"v2"')
        self.server.queue("stream", event("state", snapshot()))
        changes = []
        stream = self.make_client(on_change=lambda *args: changes.append(args[:3]))
        events = self.take(stream, 4)
        self.assertEqual(
            self.endpoints(),
            ["stream", "active", "stream", "active", "stream", "active", "stream"],
        )
        polls = [headers for path, headers in self.server.requests if path.endswith("/active")]
        self.assertNotIn("If-None-Match", polls[0])
        self.assertEqual(polls[1]["If-None-Match"], '"v1"')
        self.assertEqual(polls[2]["If-None-Match"], '"v1"')
        self.assertEqual(
            [(e.type, e.polled) for e in events],
            [("state", True), ("state", True), ("change", True), ("state", False)],
        )
        self.assertEqual(changes, [("RU-BEL", "uav", "clear")])
        self.assertEqual(len(self.errors), 3)
