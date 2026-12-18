"""State tracking, stream resumption and conditional polling."""

import json
import math
import random
import re
import threading
import time
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from http.client import HTTPException
from typing import Callable, Iterable, Iterator, Optional, Union
from urllib.error import HTTPError
from urllib.parse import urlencode

from . import _transport

__version__ = "0.1.0"
_USER_AGENT = f"errata-alerts-py/{__version__} (+https://github.com/ikorfale/errata-alerts-py)"
_DEFAULT_RETRY = 10.0
_POLL_INTERVAL = 60.0
_CHANGE_TYPES = ("change", "retraction", "provisional_cleared")
_RECOVERABLE = (OSError, HTTPException, ValueError)


@dataclass(frozen=True)
class Event:
    """A decoded stream event. Only events with an explicit SSE id have an id."""

    type: str
    data: dict
    id: Optional[str] = None
    polled: bool = False


def _code(region: str) -> str:
    code = region.strip().upper() if isinstance(region, str) else ""
    if not re.fullmatch(r"[A-Z]{2}-[A-Z0-9]{1,4}", code):
        raise ValueError(f"invalid region code: {region!r}")
    return code


def _state_name(value: str) -> str:
    if value not in ("clear", "uav", "missile", "uav+missile"):
        raise ValueError(f"invalid alert state: {value!r}")
    return value


def _timestamp(value: Optional[str]) -> Optional[datetime]:
    if isinstance(value, str):
        try:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
            if stamp.tzinfo is not None:
                return stamp
        except ValueError:
            pass
    return None


class AlertStream:
    """Follow one set of regions using events() or the blocking watch() method.

    Callbacks run on the consuming thread, after the state has been updated.
    A stream has one consumer. Call close() to stop it permanently.
    """

    def __init__(
        self,
        regions: Optional[Union[str, Iterable[str]]] = None,
        user_agent: Optional[str] = None,
        *,
        on_state: Optional[Callable[[dict], None]] = None,
        on_change: Optional[Callable[[str, str, str, dict], None]] = None,
        on_error: Optional[Callable[[Exception], None]] = None,
        base_url: str = "https://api.errata.page/api/v1",
        timeout: float = 60.0,
    ):
        if isinstance(regions, str):
            regions = regions.split(",")
        self._regions = ()
        if regions is not None:
            self._regions = tuple(dict.fromkeys(_code(r) for r in regions))
            if not self._regions:
                raise ValueError("specify at least one region or omit regions")
        if user_agent and not (user_agent.isascii() and user_agent.isprintable()):
            raise ValueError("user_agent must contain only printable ASCII characters")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be positive and finite")

        self.on_state = on_state
        self.on_change = on_change
        self.on_error = on_error
        self._user_agent = _USER_AGENT + (f" {user_agent}" if user_agent else "")
        self._base = base_url.rstrip("/")
        self._url = self._base + "/stream"
        self._region_prefix = "/region?region="
        if self._regions:
            self._url += "?" + urlencode({"region": ",".join(self._regions)}, safe=",")
        self._timeout = timeout
        self._closed = threading.Event()
        self._running = threading.Lock()
        self._response = None
        self._state = {}
        self._have_snapshot = False
        self._replay_until = None
        self._last_id = None
        self._retry = _DEFAULT_RETRY
        self._next_poll = 0.0
        self._etag = None

    @property
    def state(self) -> dict:
        """A detached map of watched or previously seen regions and their details."""
        return deepcopy(self._state)

    def current(self, region: str) -> Optional[str]:
        """Return the state name, or None before a snapshot or outside the filter."""
        code = _code(region)
        if self._regions and code not in self._regions:
            return None
        default = "clear" if self._have_snapshot else None
        return self._state.get(code, {}).get("state", default)

    def close(self) -> None:
        """Stop the reader, including an idle stream or a reconnect wait."""
        self._closed.set()
        response = self._response
        if response is not None:
            _transport.interrupt(response)

    def watch(self) -> None:
        """Block and run callbacks until closed or interrupted."""
        for _ in self.events():
            pass

    def events(self) -> Iterator[Event]:
        """Yield each update after dispatching callbacks. Callback errors propagate."""
        if not self._running.acquire(blocking=False):
            raise RuntimeError("this stream already has a consumer")
        try:
            # Keep application exceptions outside the network retry loop.
            with closing(self._updates()) as updates:
                for event in updates:
                    if event.type == "state" and self.on_state:
                        self.on_state(self.state)
                    elif event.type in _CHANGE_TYPES and self.on_change:
                        data = event.data
                        self.on_change(data["region"], data["from"], data["to"], data)
                    yield event
                    if self._closed.is_set():
                        return
        finally:
            self._running.release()

    def _snapshot(self, data: dict, polled: bool = False) -> Event:
        if not isinstance(data.get("active"), list):
            raise ValueError("snapshot is missing an active list")
        # Publish the entire replacement at once. A bad snapshot must never
        # turn an earlier alert into an apparent all-clear.
        snapshot = {
            r: {"region": r, "state": "clear"} for r in self._regions or self._state
        }
        active = []
        for item in data["active"]:
            if not isinstance(item, dict):
                raise ValueError("invalid active region")
            region = _code(item.get("region"))
            if self._regions and region not in self._regions:
                continue
            _state_name(item.get("state"))
            item["region"] = region
            snapshot[region] = deepcopy(item)
            active.append(item)

        self._state = snapshot
        self._have_snapshot = True
        self._replay_until = _timestamp(data.get("updated")) if self._last_id else None
        data["active"] = active
        if "count" in data:
            data["count"] = len(active)
        return Event("state", data, polled=polled)

    def _fetch_region(self, region: str) -> dict:
        # Region codes have already been validated as URL-safe. Some servers
        # only support /region/CODE. Remember that form after a successful retry.
        url = self._base + self._region_prefix + region
        try:
            info, _ = _transport.fetch_json(url, self._user_agent, None, self._timeout)
        except HTTPError as error:
            if error.code != 404 or self._region_prefix == "/region/":
                raise
            url = self._base + "/region/" + region
            info, _ = _transport.fetch_json(url, self._user_agent, None, self._timeout)
            self._region_prefix = "/region/"
        if info is None or info.get("region", region) != region:
            raise ValueError(f"missing region details for {region}")
        info["region"] = region
        return info

    def _change(self, kind: str, data: dict, event_id: Optional[str]) -> Optional[Event]:
        region = _code(data.get("region"))
        if self._regions and region not in self._regions:
            return None

        previous = self._state.get(region, {})
        old = data.get("from") or previous.get("state", "clear")
        new = data.get("to")
        data["region"] = region
        refetch = new is None and kind != "change"
        if refetch:
            info = self._fetch_region(region)
            new = info.get("state")
        else:
            info = dict(data, state=new, region=region)
        data["from"] = _state_name(old)
        data["to"] = _state_name(new)

        # Replayed records arrive after the current snapshot. Deliver their
        # transitions, but don't rewind the live map to an earlier moment.
        at = _timestamp(data.get("at"))
        if refetch or self._replay_until is None or at is None or at > self._replay_until:
            self._state = {**self._state, region: deepcopy(info)}
        return Event(kind, data, event_id)

    def _read_stream(self) -> Iterator[Event]:
        with _transport.open_stream(
            self._url, self._user_agent, self._last_id, self._timeout
        ) as response:
            self._response = response
            try:
                if self._closed.is_set():
                    return
                for frame in _transport.iter_sse(response):
                    if self._closed.is_set():
                        return
                    if frame.retry is not None:
                        self._retry = min(frame.retry, threading.TIMEOUT_MAX)
                    if frame.id is not None:
                        self._last_id = frame.id or None
                    if frame.data is None:
                        continue
                    data = json.loads(frame.data)
                    if not isinstance(data, dict):
                        raise ValueError("expected a JSON object in the stream")
                    if frame.event == "state":
                        yield self._snapshot(data)
                    elif frame.event in _CHANGE_TYPES:
                        event = self._change(frame.event, data, frame.id)
                        if event is not None:
                            yield event
                    else:
                        yield Event(frame.event, data, frame.id)
            finally:
                self._response = None

    def _poll(self) -> Iterator[Event]:
        now = time.monotonic()
        if now < self._next_poll:
            return
        self._next_poll = now + _POLL_INTERVAL
        data, etag = _transport.fetch_json(
            self._base + "/active", self._user_agent, self._etag, self._timeout
        )
        if data is None:
            self._etag = etag
            return
        if self._closed.is_set():
            return
        before = self._state if self._have_snapshot else None
        snapshot = self._snapshot(data, polled=True)
        self._etag = etag
        yield snapshot
        if before is None:
            return
        for region, info in self._state.items():
            old = before.get(region, {}).get("state", "clear")
            if old != info["state"]:
                record = dict(info, to=info["state"], at=data.get("updated"), polled=True)
                record["from"] = old
                yield Event("change", record, polled=True)

    def _updates(self) -> Iterator[Event]:
        failures = 0
        while not self._closed.is_set():
            received = False
            try:
                with closing(self._read_stream()) as events:
                    for event in events:
                        if self._closed.is_set():
                            return
                        received = True
                        failures = 0
                        self._etag = None  # the map may now differ from the last poll
                        yield event
                if not received:
                    raise ConnectionError("stream closed before sending any events")
                delay = self._retry
            except _RECOVERABLE as error:
                if self._closed.is_set():
                    return
                if self.on_error:
                    self.on_error(error)
                if self._closed.is_set():
                    return
                try:
                    yield from self._poll()
                except _RECOVERABLE as poll_error:
                    if self.on_error and not self._closed.is_set():
                        self.on_error(poll_error)
                failures = min(failures + 1, 16)
                ceiling = min(60.0, max(self._retry, 0.01) * 2**failures)
                delay = random.uniform(ceiling / 2, ceiling)
            self._closed.wait(delay)
