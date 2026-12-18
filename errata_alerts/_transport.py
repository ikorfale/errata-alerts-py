"""Standard-library HTTP requests and Server-Sent Events decoding."""

import json
import socket
from dataclasses import dataclass
from http.client import HTTPResponse
from io import BufferedIOBase
from typing import Iterator, Optional, Tuple
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def _open(url: str, headers: dict, timeout: float) -> HTTPResponse:
    try:
        return urlopen(Request(url, headers=headers), timeout=timeout)
    except HTTPError as error:
        # urllib gives the exception ownership of the response body.
        error.close()
        raise


def open_stream(
    url: str, user_agent: str, last_event_id: Optional[str], timeout: float
) -> HTTPResponse:
    headers = {
        "Accept": "text/event-stream",
        "Cache-Control": "no-cache",
        "User-Agent": user_agent,
    }
    if last_event_id:
        headers["Last-Event-ID"] = last_event_id
    response = _open(url, headers, timeout)
    media_type = response.headers.get_content_type()
    if response.status != 200 or media_type != "text/event-stream":
        response.close()
        raise ValueError("expected an HTTP 200 text/event-stream response")
    return response


def interrupt(response: HTTPResponse) -> None:
    """Wake a blocked reader so it can close its own response."""
    try:
        # HTTPResponse.close() itself waits for the buffered reader's lock.
        response.fp.raw._sock.shutdown(socket.SHUT_RDWR)
    except (AttributeError, OSError):
        pass  # The reader may already have reached EOF or closed the socket.


def fetch_json(
    url: str, user_agent: str, etag: Optional[str], timeout: float
) -> Tuple[Optional[dict], Optional[str]]:
    headers = {"Accept": "application/json", "User-Agent": user_agent}
    if etag:
        headers["If-None-Match"] = etag
    try:
        response = _open(url, headers, timeout)
    except HTTPError as error:
        if error.code == 304:
            return None, error.headers.get("ETag", etag)
        raise
    with response:
        data = json.load(response)
        if not isinstance(data, dict):
            raise ValueError("expected a JSON object")
        return data, response.headers.get("ETag")


@dataclass(frozen=True)
class SSEFrame:
    """A data event or a control update. Retry values are in seconds."""

    event: str = "message"
    data: Optional[str] = None
    id: Optional[str] = None
    retry: Optional[float] = None


def _lines(response: BufferedIOBase) -> Iterator[str]:
    # The socket timeout applies to each receive, including within a line.
    # read1 returns available bytes without waiting for a full buffer.
    line = bytearray()
    encoding = "utf-8-sig"
    after_cr = False
    while chunk := response.read1(8192):
        for byte in chunk:
            if byte == 10 and after_cr:
                after_cr = False
                continue
            after_cr = byte == 13
            if byte in (10, 13):
                yield line.decode(encoding, errors="replace")
                encoding = "utf-8"
                line.clear()
            else:
                line.append(byte)


def iter_sse(response: BufferedIOBase) -> Iterator[SSEFrame]:
    """Read complete SSE events, leaving JSON interpretation to the caller."""
    event = ""
    event_id = None
    data = []
    for line in _lines(response):
        if not line:
            if data or event_id is not None:
                payload = "\n".join(data) if data else None
                yield SSEFrame(event or "message", payload, event_id)
            event = ""
            event_id = None
            data = []
            continue
        if line.startswith(":"):
            continue
        field, _, value = line.partition(":")
        value = value.removeprefix(" ")
        if field == "data":
            data.append(value)
        elif field == "event":
            event = value
        elif field == "id" and "\0" not in value:
            event_id = value
        elif field == "retry" and value.isascii() and value.isdigit():
            # Retry takes effect immediately, even without a following event.
            try:
                seconds = int(value) / 1000
            except (ValueError, OverflowError):
                continue
            yield SSEFrame(retry=seconds)
