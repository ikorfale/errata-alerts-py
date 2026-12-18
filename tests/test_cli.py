"""Offline checks for the command-line entry point."""

import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest.mock import patch

from errata_alerts.__main__ import main


class CliTests(unittest.TestCase):
    def setUp(self):
        self.out = io.StringIO()
        self.err = io.StringIO()

    def run_cli(self, *args):
        with redirect_stdout(self.out), redirect_stderr(self.err):
            return main(list(args))

    @patch("errata_alerts.__main__.AlertStream")
    def test_print_changes_and_stop_on_interrupt(self, client):
        def watch():
            change = client.call_args.kwargs["on_change"]
            change("RU-BEL", "clear", "uav", {"at": "2026-01-01T00:00:00Z"})
            change("RU-KRS", "missile", "clear", {})
            raise KeyboardInterrupt

        client.return_value.watch.side_effect = watch
        self.assertEqual(self.run_cli("--region", "RU-BEL,RU-KRS"), 130)
        self.assertEqual(client.call_args.kwargs["regions"], "RU-BEL,RU-KRS")
        client.return_value.close.assert_called_once_with()
        self.assertEqual(
            self.out.getvalue(),
            "2026-01-01T00:00:00Z RU-BEL: clear -> uav\nRU-KRS: missile -> clear\n",
        )
        self.assertEqual(self.err.getvalue(), "")

    @patch("errata_alerts.__main__.AlertStream")
    def test_json_lines_and_diagnostics(self, client):
        records = [
            {"region": "RU-LIP", "from": "uav", "to": "clear", "n": 1371},
            {"region": "RU-LIP", "from": "clear", "to": "uav", "by": ["a\nb"]},
        ]

        def watch():
            callbacks = client.call_args.kwargs
            callbacks["on_error"](OSError("stream unavailable"))
            for record in records:
                callbacks["on_change"](
                    record["region"], record["from"], record["to"], record
                )

        client.return_value.watch.side_effect = watch
        self.assertEqual(self.run_cli("--json"), 0)
        self.assertIsNone(client.call_args.kwargs["regions"])
        lines = self.out.getvalue().splitlines()
        self.assertEqual([json.loads(line) for line in lines], records)
        self.assertIn("stream unavailable", self.err.getvalue())

    def test_invalid_region_is_a_usage_error(self):
        with patch("errata_alerts.__main__.AlertStream.watch") as watch:
            with self.assertRaises(SystemExit) as stopped:
                self.run_cli("--region", "RU-BEL,")
        watch.assert_not_called()
        self.assertEqual(stopped.exception.code, 2)
        self.assertIn("error:", self.err.getvalue())
        self.assertNotIn("Traceback", self.err.getvalue())
        self.assertEqual(self.out.getvalue(), "")
