"""SSE framing, byte-idle timeout, and HTTP behavior on loopback."""

import io
import socket
import threading
import time
import unittest
from http.client import HTTPResponse, IncompleteRead
from urllib.error import HTTPError

from errata_alerts._transport import (
    SSEFrame,
    fetch_json,
    interrupt,
    iter_sse,
    open_stream,
)
from tests.fake_server import FakeServer


class ParserTests(unittest.TestCase):
    def test_split_utf8_newlines_and_multiline_data(self):
        class ByteAtATime(io.BytesIO):
            def read1(self, size):
                return self.read(1)

        response = ByteAtATime(
            "\ufeffevent: notice\r\n: keepalive\r\nid: 19\r\n"
            "data: Київ\rdata:  second: line\r\r"
            "unknown: field\ndata\n\n".encode()
        )
        self.assertEqual(
            list(iter_sse(response)),
            [SSEFrame("notice", "Київ\n second: line", "19"), SSEFrame("message", "")],
        )

    def test_control_fields_and_truncated_event(self):
        response = io.BytesIO(
            b": keepalive\n\nretry: 10000\n\nid: 42\n\n"
            b"event: change\nid: bad\x00id\ndata: {}\n\nid:\n\n"
            b"retry: 0\nid: 43\ndata: incomplete\n"
        )
        self.assertEqual(
            list(iter_sse(response)),
            [
                SSEFrame(retry=10),
                SSEFrame(id="42"),
                SSEFrame("change", "{}"),
                SSEFrame(id=""),
                SSEFrame(retry=0),
            ],
        )

    def test_retry_accepts_only_ascii_digits(self):
        response = io.BytesIO(
            "retry: -1\nretry: 0.5\nretry: ١٢\nretry:  2\nretry: 250\n".encode()
        )
        self.assertEqual(list(iter_sse(response)), [SSEFrame(retry=0.25)])

    def test_complete_event_survives_truncated_http_chunk(self):
        reader, writer = socket.socketpair()
        with reader, writer, HTTPResponse(reader) as response:
            writer.sendall(
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
                b"20\r\ndata: ready\n\ndata: partial"
            )
            writer.shutdown(socket.SHUT_WR)
            response.begin()
            frames = iter_sse(response)
            self.assertEqual(next(frames), SSEFrame(data="ready"))
            with self.assertRaises(IncompleteRead):
                next(frames)


class TransportTests(unittest.TestCase):
    def setUp(self):
        self.server = FakeServer()
        self.server.start()
        self.addCleanup(self.server.close)
        self.url = self.server.base_url + "/stream"

    def test_slow_partial_line_resets_idle_timeout(self):
        def slow_body():
            yield b"data:"
            for _ in range(8):
                time.sleep(0.04)
                yield b"x"
            yield b"\n\n"

        self.server.queue(
            "stream", slow_body(), content_type="text/event-stream; charset=utf-8"
        )
        with open_stream(self.url, "test", "73", 0.2) as response:
            self.assertEqual(list(iter_sse(response)), [SSEFrame(data="xxxxxxxx")])
        _, headers = self.server.requests[0]
        self.assertEqual(headers["Accept"], "text/event-stream")
        self.assertEqual(headers["Last-Event-ID"], "73")
        self.assertEqual(headers["User-Agent"], "test")

    def test_silence_mid_comment_times_out(self):
        self.server.queue("stream", ": keepalive\n\n: keep", hold=True)
        with open_stream(self.url, "test", None, 0.2) as response:
            with self.assertRaises(socket.timeout):
                next(iter_sse(response))

    def test_interrupt_wakes_blocked_read(self):
        self.server.queue("stream", "data: ready\n\n", hold=True)
        with open_stream(self.url, "test", None, 2) as response:
            frames = iter_sse(response)
            self.assertEqual(next(frames).data, "ready")
            timer = threading.Timer(0.05, interrupt, args=(response,))
            timer.start()
            self.addCleanup(timer.join)
            self.assertEqual(list(frames), [])
        interrupt(response)  # Closing concurrently with EOF is safe.

    def test_wrong_content_type_and_http_failure(self):
        self.server.queue("stream", "<html>", content_type="text/html")
        with self.assertRaises(ValueError):
            open_stream(self.url, "test", None, 2)
        self.server.queue("stream", status=503)
        with self.assertRaises(HTTPError) as raised:
            open_stream(self.url, "test", None, 2)
        self.assertEqual(raised.exception.code, 503)
        self.assertTrue(raised.exception.closed)

    def test_conditional_json_and_304_without_etag(self):
        url = self.server.base_url + "/active"
        self.server.queue("active", {"active": []}, etag='"v1"')
        self.server.queue("active", status=304)
        data, etag = fetch_json(url, "test", None, 2)
        self.assertEqual((data, etag), ({"active": []}, '"v1"'))
        self.assertEqual(fetch_json(url, "test", etag, 2), (None, etag))
        _, headers = self.server.requests[-1]
        self.assertEqual(headers["If-None-Match"], etag)
        self.assertEqual(headers["User-Agent"], "test")
