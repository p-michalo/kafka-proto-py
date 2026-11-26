"""Test steps with a full result record, the equivalents of the JMeter plugin samplers.

Each step never raises for a test failure: it returns a :class:`StepResult` with a code, a readable request
(which topic, alias, Kafka) and response, and the values a framework stores as variables. Programming errors in
the arguments (e.g. an invalid match type) are reported the same way, with code ``ERROR``.
"""

import datetime as dt
import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from . import jsontools
from .consumer import ProtoConsumer
from .matchers import MatchType, create_matcher
from .producer import ProtoProducer, parse_headers
from .proto import pretty
from .store import Matcher, Received
from .topics import TopicSpec

__all__ = [
    "RECEIVE",
    "SEND",
    "StepResult",
    "last_messages",
    "send_message",
    "topic_block",
    "unresolved_block",
    "wait_for_message",
]

log = logging.getLogger(__name__)

SEND = "SEND TO"
RECEIVE = "RECEIVE FROM"
_LINE = "=" * 50


def _header(direction: str) -> str:
    return f"== {direction} ".ljust(len(_LINE), "=") + "\n"


def topic_block(direction: str, spec: TopicSpec, config: str, bootstrap: str | None) -> str:
    """The block that names the topic, at the top of every step request::

    == SEND TO =======================================
    Topic : dev.orders.TransactionLog
    Alias : txlog
    Type  : com.example.events.TransactionLog
    Kafka : default (broker:443)
    ==================================================
    """
    kafka = config + (f" ({bootstrap})" if bootstrap else "")
    return (
        f"{_header(direction)}Topic : {spec.topic}\nAlias : {spec.alias}\nType  : {spec.type}\n"
        f"Kafka : {kafka}\n{_LINE}\n\n"
    )


def unresolved_block(direction: str, alias: str, config: str, reason: str) -> str:
    """Like :func:`topic_block` when the alias or the config cannot be resolved."""
    return f"{_header(direction)}Topic : ? (not resolved: {reason})\nAlias : {alias}\nKafka : {config}\n{_LINE}\n\n"


@dataclass(slots=True)
class StepResult:
    """Outcome of one step."""

    label: str
    success: bool = False
    code: str = "ERROR"
    message: str = ""
    request: str = ""
    response: str = ""
    response_headers: dict[str, str] = field(default_factory=dict)
    variables: dict[str, str] = field(default_factory=dict)
    """Values to keep for later steps (e.g. ``<var>``, ``<var>_key``, ``<var>_headers``)."""
    elapsed_ms: int = 0
    found: Received | None = None
    error: BaseException | None = None

    def __bool__(self) -> bool:
        return self.success

    def headers_text(self) -> str:
        return "\n".join(f"{k}: {v}" for k, v in self.response_headers.items())


class _Timer:
    def __init__(self) -> None:
        self._start = time.monotonic()

    def ms(self) -> int:
        return int((time.monotonic() - self._start) * 1000)


def _failed(res: StepResult, code: str, e: BaseException, timer: _Timer) -> StepResult:
    res.success, res.code, res.message = False, code, str(e)
    res.response, res.error, res.elapsed_ms = f"{type(e).__name__}: {e}", e, timer.ms()
    return res


def _show_expression(expr: str) -> str:
    return expr if len(expr) <= 500 else f"{expr[:500]}...({len(expr)} chars)"


def send_message(
    producer: ProtoProducer,
    alias: str,
    message: str | Mapping[str, Any],
    *,
    key: str | None = None,
    headers: Mapping[str, str] | str | None = None,
    timeout: float = 30,
    label: str = "send",
) -> StepResult:
    """Sends one message. ``headers`` may be a mapping or ``name: value`` lines.

    Codes: ``OK``, ``BAD_HEADERS``, ``INVALID_JSON``, ``ERROR``.
    """
    res = StepResult(label)
    timer = _Timer()
    try:
        block = topic_block(SEND, producer.spec(alias), producer.name, producer.bootstrap)
    except KeyError as e:
        res.request = unresolved_block(SEND, alias, producer.name, str(e.args[0]))
        return _failed(res, "ERROR", e, timer)
    try:
        hdrs = parse_headers(headers) if isinstance(headers, str) or headers is None else dict(headers)
    except ValueError as e:
        res.request = f"{block}Headers: {headers}"
        return _failed(res, "BAD_HEADERS", e, timer)
    body = message if isinstance(message, str) else jsontools.compact(dict(message))
    shown = "".join(f"\n  {k}: {v}" for k, v in hdrs.items())
    res.request = (
        f"{block}Key   : {key or '<none>'}\n"
        + (f"Headers:{shown}" if hdrs else "Headers: <none>")
        + f"\n\nMessage:\n{pretty(body)}"
    )
    try:
        r = producer.send(alias, message, key=key, headers=hdrs or None, timeout=timeout)
    except ValueError as e:
        return _failed(res, "INVALID_JSON", e, timer)
    except Exception as e:
        return _failed(res, "ERROR", e, timer)
    res.elapsed_ms = timer.ms()
    res.success, res.code = True, "OK"
    res.message = f"Sent to {r.topic} partition {r.partition} offset {r.offset}"
    res.response = pretty(r.sent_json) or ""
    res.response_headers = {
        "topic": r.topic,
        "partition": str(r.partition),
        "offset": str(r.offset),
        "bytes": str(r.bytes),
    } | {f"header {k}": v for k, v in hdrs.items()}
    return res


def wait_for_message(
    consumer: ProtoConsumer,
    alias: str,
    match: MatchType | str | Matcher = MatchType.ANY,
    expression: str = "",
    expected: str = "",
    *,
    timeout: float = 30,
    consume: bool = True,
    extract: str = "",
    var: str = "",
    cancelled: Callable[[], bool] | threading.Event | None = None,
    label: str = "wait",
) -> StepResult:
    """Waits for a matching message.

    On success the response is the message (or the ``extract`` part, e.g. ``$.payload``) and, with ``var``, the
    variables ``<var>`` = ``{"key": ..., "message": ...}``, ``<var>_key``, ``<var>_full``, ``<var>_headers``.

    Codes: ``OK``, ``TIMEOUT``, ``READER_FAILED``, ``CANCELLED``, ``EXTRACT_FAILED``, ``ERROR``.
    """
    res = StepResult(label)
    timer = _Timer()
    match_name = getattr(match, "__name__", "custom") if callable(match) and not isinstance(match, str) else str(match)
    details = (
        f"Match      : {match_name}\nExpression : {_show_expression(expression)}\nExpected   : {expected}\n"
        f"Timeout    : {timeout:g} s" + (f"\nExtract    : {extract}" if extract else "")
    )
    try:
        spec = consumer.spec(alias)
        res.request = topic_block(RECEIVE, spec, consumer.name, consumer.bootstrap) + details
        matcher = (
            match if callable(match) and not isinstance(match, str) else create_matcher(match, expression, expected)
        )
        store = consumer.store(alias)
    except (KeyError, ValueError) as e:
        if not res.request:
            res.request = unresolved_block(RECEIVE, alias, consumer.name, str(e.args[0] if e.args else e)) + details
        return _failed(res, "ERROR", e, timer)
    sr = store.wait_for(matcher, timeout, consume=consume, cancelled=cancelled)
    res.elapsed_ms = timer.ms()
    if (m := sr.found) is None:
        lines = [f"Reader failure: {sr.failure}"] if sr.failure else []
        lines.append(f"Checked {len(sr.checked)} non-matching message(s):")
        lines += sr.checked
        if match == MatchType.JSON_EQUALS and (latest := store.snapshot()):
            lines.append(f"\nDifferences: expected vs latest message {latest[-1].describe()}:")
            lines += [f"  {d}" for d in jsontools.differences(expression, latest[-1].json, 30)]
        res.code = sr.code
        res.response = "\n".join(lines) + "\n"
        res.message = f"No matching message on '{alias}' ({sr.code})"
        return res
    res.found = m
    res.response_headers = {
        "topic": m.topic,
        "partition": str(m.partition),
        "offset": str(m.offset),
        "key": m.key or "",
        "timestamp": str(m.timestamp),
        "checked-before-match": str(len(sr.checked)),
    } | {f"header {k}": v for k, v in m.headers.items()}
    if var:
        res.variables |= {
            f"{var}_key": m.key or "",
            f"{var}_full": m.json,
            f"{var}_headers": jsontools.headers_json(m.headers),
        }
    body = m.json
    if extract:
        try:
            part = jsontools.extract(m.json, extract)
        except ValueError as e:
            # the message is already consumed: return it whole so it is not lost
            res.code, res.message = "EXTRACT_FAILED", str(e)
            res.response = f"{e}\n\nWhole message:\n{pretty(m.json)}"
            res.error = e
            return res
        body = part.extracted
        log.info("%s: kept %s from %s %s; cut off: %s", label, extract, m.topic, m.describe(), part.remainder)
    res.response = (pretty(body) if jsontools.is_json_container(body) else body) or ""
    res.success, res.code = True, "OK"
    res.message = f"Message found after {sr.waited_ms} ms"
    if var:
        res.variables[var] = jsontools.key_and_message(m.key, body)
    return res


def last_messages(
    consumer: ProtoConsumer,
    alias: str,
    count: int = 5,
    *,
    timeout: float = 30,
    max_string_chars: int = 200,
    compare_to: str | None = None,
    compare_name: str = "expected",
    var: str = "last",
    label: str = "last messages",
) -> StepResult:
    """The last ``count`` messages of the topic (like ``kcat -o-N -cN -e``), each optionally compared with JSON.

    Variables: ``<var>_count``, ``<var>_1``..``<var>_N`` (N = newest) and, with ``compare_to``,
    ``<var>_N_equals``. Codes: ``OK``, ``ERROR``.
    """
    res = StepResult(label)
    timer = _Timer()
    details = f"Last N     : {count}" + (f"\nCompare to : {compare_name}" if compare_to is not None else "")
    try:
        spec = consumer.spec(alias)
        res.request = topic_block(RECEIVE, spec, consumer.name, consumer.bootstrap) + details
        last = consumer.last_messages(alias, count, timeout)
    except Exception as e:
        if not res.request:
            res.request = unresolved_block(RECEIVE, alias, consumer.name, str(e)) + details
        return _failed(res, "ERROR", e, timer)
    res.elapsed_ms = timer.ms()
    out = [f"Topic {spec.topic} - last {len(last)} of requested {count} (oldest first)\n"]
    latest_equals = ""
    for i, m in enumerate(last, start=1):
        when = dt.datetime.fromtimestamp(m.timestamp / 1000, dt.UTC).isoformat(timespec="milliseconds")
        out.append(f"[{i}/{len(last)}] partition {m.partition} offset {m.offset} timestamp {when}")
        out.append(f"Key: {m.key if m.key is not None else '<null>'}")
        if m.headers:
            out.append(f"Headers: {dict(m.headers)}")
        out.append(f"Value ({len(m.json)} JSON chars):\n{jsontools.shorten(m.json, max_string_chars)}")
        if compare_to is not None:
            diff = jsontools.differences(compare_to, m.json, 20)
            out.append(f"==> EQUALS {compare_name}" if not diff else f"==> DIFFERS from {compare_name}:")
            out += [f"    {d}" for d in diff]
            res.variables[f"{var}_{i}_equals"] = "true" if not diff else "false"
            if i == len(last):
                latest_equals = f"; latest equals expected: {'true' if not diff else 'false'}"
        out.append("--")
        res.variables[f"{var}_{i}"] = jsontools.key_and_message(m.key, m.json)
    res.variables[f"{var}_count"] = str(len(last))
    res.response = "\n".join(out) + "\n"
    res.success, res.code = True, "OK"
    res.message = f"{len(last)} message(s){latest_equals}"
    return res
