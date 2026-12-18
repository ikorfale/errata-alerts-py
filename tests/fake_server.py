"""Scripted loopback HTTP server shared by the offline tests."""

import json
import threading
from collections import defaultdict, deque
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


class _Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.requests.append((self.path, self.headers))
        path = urlsplit(self.path).path
        try:
            status, headers, body, hold = self.server.responses[path].popleft()
        except IndexError:
            self.send_error(404, "No response queued for this request")
            return
        try:
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.end_headers()
            for chunk in body:
                self.wfile.write(chunk)
            if hold:
                # An idle upstream keeps the response open without sending bytes.
                self.server.stopped.wait()
        except (BrokenPipeError, ConnectionResetError):
            # A client may close a stream before the server has finished writing.
            pass


class FakeServer(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), _Handler)
        self.base_url = "http://127.0.0.1:%d/api/v1" % self.server_port
        self.requests = []
        self.responses = defaultdict(deque)
        self.stopped = threading.Event()
        self.thread = threading.Thread(
            target=self.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
        )

    def queue(
        self, endpoint, body="", *, status=200, etag=None, hold=False, content_type=None
    ):
        if not isinstance(body, Iterator):
            if not isinstance(body, (str, bytes)):
                body = json.dumps(body)
            body = iter([body.encode() if isinstance(body, str) else body])
        default_type = "text/event-stream" if endpoint == "stream" else "application/json"
        headers = {"Content-Type": content_type or default_type}
        if etag is not None:
            headers["ETag"] = etag
        self.responses["/api/v1/" + endpoint].append((status, headers, body, hold))

    def start(self):
        self.thread.start()

    def close(self):
        self.stopped.set()
        self.shutdown()
        self.thread.join()
        self.server_close()
