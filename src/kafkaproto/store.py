"""Thread-safe, bounded store of decoded messages for one topic, and waiting for a matching message."""

import json
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from functools import cached_property
from types import MappingProxyType
from typing import Any

__all__ = ["Matcher", "MessageStore", "Received", "SearchResult"]


@dataclass(eq=False)
class Received:
    """One received message. ``json`` is the compact JSON of the decoded protobuf message."""

    seq: int
    topic: str
    partition: int
    offset: int
    key: str | None
    json: str
    timestamp: int
    """Kafka record timestamp, epoch milliseconds."""
    headers: Mapping[str, str] = field(default_factory=dict)
    """Record headers as UTF-8 text; a repeated header keeps its last value."""
    consumed: bool = False

    def __post_init__(self) -> None:
        self.headers = MappingProxyType(dict(self.headers or {}))

    @cached_property
    def value(self) -> Any:
        """The message parsed from :attr:`json` (``None`` if it is not valid JSON)."""
        try:
            return json.loads(self.json)
        except ValueError:
            return None

    def describe(self) -> str:
        """``partition/offset key=...``"""
        return f"{self.partition}/{self.offset} key={self.key}"


type Matcher = Callable[[Received], bool]


@dataclass(frozen=True, slots=True)
class SearchResult:
    """Outcome of :meth:`MessageStore.wait_for`."""

    found: Received | None
    """The matching message; ``None`` on timeout, cancel or reader failure."""
    checked: list[str]
    """Messages examined that did not match (capped at 100)."""
    failure: str | None = None
    """The reader failure (e.g. authentication lost), or ``None``."""
    cancelled: bool = False
    waited_ms: int = 0

    @property
    def code(self) -> str:
        """``FOUND``, ``READER_FAILED``, ``CANCELLED`` or ``TIMEOUT``."""
        if self.found is not None:
            return "FOUND"
        return "READER_FAILED" if self.failure else "CANCELLED" if self.cancelled else "TIMEOUT"


_MAX_CHECKED_REPORTED = 100
_POLL_SECONDS = 0.2


class MessageStore:
    """Keeps the newest ``max_stored`` messages of one topic. A reader thread adds; callers wait for a match."""

    def __init__(self, max_stored: int = 10_000) -> None:
        self._items: deque[Received] = deque(maxlen=max(1, max_stored))
        self._cond = threading.Condition()
        self._next_seq = 0
        self._total = 0
        self._failure: str | None = None

    def add(
        self,
        topic: str,
        partition: int,
        offset: int,
        key: str | None,
        json_text: str,
        timestamp: int,
        headers: Mapping[str, str] | None = None,
    ) -> Received:
        with self._cond:
            r = Received(self._next_seq, topic, partition, offset, key, json_text, timestamp, headers or {})
            self._next_seq += 1
            self._total += 1
            self._items.append(r)
            self._cond.notify_all()
            return r

    def fail(self, message: str) -> None:
        """Marks the reader as failed; waiting callers return at once with this failure."""
        with self._cond:
            self._failure = message
            self._cond.notify_all()

    @property
    def failure(self) -> str | None:
        with self._cond:
            return self._failure

    def __len__(self) -> int:
        with self._cond:
            return len(self._items)

    @property
    def total_received(self) -> int:
        """Messages received since the start, including dropped and consumed ones."""
        with self._cond:
            return self._total

    def snapshot(self) -> list[Received]:
        """The stored messages, oldest first."""
        with self._cond:
            return list(self._items)

    def clear(self) -> None:
        """Forgets the stored messages (e.g. just before sending, so only new ones are searched)."""
        with self._cond:
            self._items.clear()

    def wait_for(
        self,
        matcher: Matcher,
        timeout: float,
        *,
        consume: bool = True,
        cancelled: Callable[[], bool] | threading.Event | None = None,
    ) -> SearchResult:
        """Waits until an unconsumed message matches.

        Stored messages are examined first (oldest to newest), then new arrivals. The matcher runs without holding
        the store lock, so it may be slow.

        :param timeout: seconds
        :param consume: mark the match consumed, so later searches skip it
        :param cancelled: checked every 200 ms; true aborts the wait
        """
        is_cancelled: Callable[[], bool] = (
            cancelled.is_set if isinstance(cancelled, threading.Event) else cancelled or (lambda: False)
        )
        start = time.monotonic()
        deadline = start + max(0.0, timeout)
        last_seq = -1
        checked: list[str] = []

        def waited() -> int:
            return int((time.monotonic() - start) * 1000)

        while True:
            with self._cond:
                candidates = [r for r in self._items if r.seq > last_seq and not r.consumed]
                failure = self._failure
            for r in candidates:
                last_seq = max(last_seq, r.seq)
                if matcher(r):
                    with self._cond:
                        if not r.consumed:
                            if consume:
                                r.consumed = True
                            return SearchResult(r, checked, waited_ms=waited())
                elif len(checked) < _MAX_CHECKED_REPORTED:
                    checked.append(r.describe())
            if failure is not None and not candidates:
                return SearchResult(None, checked, failure=failure, waited_ms=waited())
            if is_cancelled():
                return SearchResult(None, checked, cancelled=True, waited_ms=waited())
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return SearchResult(None, checked, waited_ms=waited())
            with self._cond:
                new_data = any(r.seq > last_seq and not r.consumed for r in self._items)
                if not new_data and self._failure is None:
                    self._cond.wait(min(remaining, _POLL_SECONDS))
