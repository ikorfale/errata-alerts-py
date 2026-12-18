"""Synchronous, standard-library client for errata's air-alert stream."""

from ._client import AlertStream, Event, __version__

__all__ = ["AlertStream", "Event", "__version__"]
