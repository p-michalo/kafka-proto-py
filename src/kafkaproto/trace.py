"""Trace context in the formats used by Jaeger and OpenTelemetry.

A test can start a trace and later find the messages that continue it (same 128-bit trace-id, new span-id):

* Jaeger ``uber-trace-id``: ``{trace-id}:{span-id}:{parent-span-id}:{flags}``,
  e.g. ``4bf92f3577b34da6a3ce929d0e0e4736:00f067aa0ba902b7:0:1``
* W3C ``traceparent``: ``{version}-{trace-id}-{parent-id}-{trace-flags}``,
  e.g. ``00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01``
"""

import re
import secrets
from collections.abc import Mapping
from dataclasses import dataclass

__all__ = [
    "UBER_HEADER",
    "W3C_HEADER",
    "TraceParts",
    "describe",
    "is_context",
    "new_span_id",
    "new_trace_id",
    "parent_span_id_of",
    "parse",
    "same_trace",
    "span_id_of",
    "trace_headers",
    "trace_id_of",
    "traceparent",
    "uber",
]

UBER_HEADER = "uber-trace-id"
W3C_HEADER = "traceparent"

_W3C = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$", re.IGNORECASE)
_UBER = re.compile(r"^([0-9a-f]{1,32}):([0-9a-f]{1,16}):([0-9a-f]{1,16}):([0-9a-f]{1,2})$", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class TraceParts:
    """A parsed context. ``parent_id`` is ``""`` for W3C (it has no parent field)."""

    trace_id: str
    span_id: str
    parent_id: str


def _random_hex(nbytes: int) -> str:
    while True:
        value = secrets.token_hex(nbytes)
        if value.strip("0"):
            return value


def new_trace_id() -> str:
    """Random 128-bit trace-id: 32 lower-case hex characters, never all zeros."""
    return _random_hex(16)


def new_span_id() -> str:
    """Random 64-bit span-id: 16 lower-case hex characters, never all zeros."""
    return _random_hex(8)


def uber(trace_id: str, span_id: str) -> str:
    """Jaeger value ``trace:span:0:1`` (root span, sampled)."""
    return f"{trace_id}:{span_id}:0:1"


def traceparent(trace_id: str, span_id: str) -> str:
    """W3C value ``00-trace-span-01`` (sampled)."""
    return f"00-{trace_id}-{span_id}-01"


def parse(value: str | None) -> TraceParts | None:
    """Parses a Jaeger or W3C value (``%3A`` is accepted for ``:``); ``None`` for anything else."""
    if value is None:
        return None
    v = value.strip().replace("%3A", ":").replace("%3a", ":")
    if m := _W3C.match(v):
        return TraceParts(m.group(2).lower(), m.group(3).lower(), "")
    if m := _UBER.match(v):
        return TraceParts(m.group(1).lower().rjust(32, "0"), m.group(2).lower(), m.group(3).lower())
    return None


def trace_id_of(value: str | None) -> str:
    """The trace-id of a Jaeger or W3C value (lower case, Jaeger ids padded to 32 characters).

    Any other value is returned trimmed, so plain ids (e.g. a timestamp) are compared as they are.
    """
    p = parse(value)
    if p is not None:
        return p.trace_id
    return "" if value is None else value.strip()


def span_id_of(value: str | None) -> str:
    """The span-id of a Jaeger or W3C value, or ``""``."""
    p = parse(value)
    return "" if p is None else p.span_id


def parent_span_id_of(value: str | None) -> str:
    """The parent-span-id of a Jaeger value (``"0"`` = root span), or ``""`` for W3C and other values."""
    p = parse(value)
    return "" if p is None else p.parent_id


def is_context(value: str | None) -> bool:
    """True if the value is a Jaeger or W3C trace context."""
    return parse(value) is not None


def same_trace(expected: str | None, value: str | None, headers: Mapping[str, str] | None = None) -> bool:
    """True if ``value``, or the ``uber-trace-id``/``traceparent`` header, carries the expected trace-id.

    ``expected`` is a trace-id or a whole Jaeger/W3C value; a blank one never matches.
    """
    want = trace_id_of(expected).lower()
    if not want:
        return False
    if want == trace_id_of(value).lower():
        return True
    for name in (UBER_HEADER, W3C_HEADER):
        h = (headers or {}).get(name)
        if h is not None and want == trace_id_of(h).lower():
            return True
    return False


def describe(value: str | None) -> str:
    """E.g. ``trace=4bf9... span=00f0... parent=0``, or a note for a non-context value."""
    p = parse(value)
    if p is None:
        return f"not a Jaeger/W3C context: {value!r}"
    return f"trace={p.trace_id} span={p.span_id}" + (f" parent={p.parent_id}" if p.parent_id else "")


def trace_headers(trace_id: str, span_id: str) -> dict[str, str]:
    """Both record headers for one context: ``uber-trace-id`` and ``traceparent``."""
    return {UBER_HEADER: uber(trace_id, span_id), W3C_HEADER: traceparent(trace_id, span_id)}
