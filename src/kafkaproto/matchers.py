"""Match types for waiting on a message, the same set as the JMeter plugin's Wait For Message sampler."""

import json
import re
from enum import StrEnum

from . import jsontools, trace
from .store import Matcher, Received

__all__ = ["MatchType", "create_matcher"]


class MatchType(StrEnum):
    ANY = "any"
    """The first message not yet consumed."""
    CONTAINS = "contains"
    """The message JSON contains the text."""
    KEY_EQUALS = "key_equals"
    KEY_CONTAINS = "key_contains"
    REGEX = "regex"
    """The message JSON matches the regex (search, not full match)."""
    JSON_PATH = "json_path"
    """The JSONPath exists; with ``expected``: one of its values equals it (as text)."""
    JSON_EQUALS = "json_equals"
    """``expression`` is the expected JSON; compared semantically (see :func:`kafkaproto.jsontools.differences`)."""
    TRACE_ID = "trace_id"
    """``expected`` is a trace-id or a Jaeger/W3C value; ``expression`` the JSONPath of the trace field (default
    ``$.traceId``). Also matches on the ``uber-trace-id``/``traceparent`` headers, so a message that continues the
    trace with a new span-id is found."""


def _require(t: MatchType, expression: str) -> None:
    if not expression:
        raise ValueError(f"Match expression is empty (match type: {t})")


def create_matcher(match: MatchType | str, expression: str = "", expected: str = "") -> Matcher:
    """A predicate for :meth:`kafkaproto.store.MessageStore.wait_for`.

    :raises ValueError: unknown type, missing expression, invalid regex/JSONPath/JSON
    """
    try:
        t = MatchType(match)
    except ValueError:
        raise ValueError(f"Unknown match type '{match}' (use one of {[m.value for m in MatchType]})") from None
    expr = expression or ""
    exp = (expected or "").strip()
    match t:
        case MatchType.ANY:
            return lambda r: True
        case MatchType.CONTAINS:
            _require(t, expr)
            return lambda r: expr in r.json
        case MatchType.KEY_EQUALS:
            _require(t, expr)
            return lambda r: r.key == expr
        case MatchType.KEY_CONTAINS:
            _require(t, expr)
            return lambda r: r.key is not None and expr in r.key
        case MatchType.REGEX:
            _require(t, expr)
            try:
                pattern = re.compile(expr)
            except re.error as e:
                raise ValueError(f"Invalid regex '{expr}': {e}") from e
            return lambda r: pattern.search(r.json) is not None
        case MatchType.JSON_PATH:
            _require(t, expr)
            path = jsontools.compile_path(expr)

            def by_path(r: Received) -> bool:
                values = jsontools.read_path(path, r.value)
                if not values:
                    return False
                return not exp or any(_text(v) == exp for v in values)

            return by_path
        case MatchType.TRACE_ID:
            if not exp:
                raise ValueError(f"Expected trace-id is empty (match type: {t})")
            trace_path = jsontools.compile_path(expr.strip() or "$.traceId")

            def by_trace(r: Received) -> bool:
                values = [v for v in jsontools.read_path(trace_path, r.value) if isinstance(v, str)]
                return trace.same_trace(exp, values[0] if values else None, r.headers)

            return by_trace
        case MatchType.JSON_EQUALS:
            _require(t, expr)
            try:
                wanted = json.loads(expr)
            except ValueError as e:
                raise ValueError(f"Expected JSON is not valid: {e}") from e
            return lambda r: r.value is not None and jsontools.equal(wanted, r.value)


def _text(v: object) -> str:
    """A JSON value as text, as JSONPath implementations print it (``true``, ``5``, ``abc``)."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (dict, list)):
        return jsontools.compact(v)
    return str(v)
