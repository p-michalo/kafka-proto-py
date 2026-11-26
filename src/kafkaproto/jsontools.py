"""JSON helpers for decoded messages: semantic compare, JSONPath, extracting a part, shortening for display."""

import copy
import json
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from typing import Any

from jsonpath_ng import JSONPath
from jsonpath_ng import jsonpath as jp
from jsonpath_ng.exceptions import JsonPathParserError
from jsonpath_ng.ext.parser import parse as _parse_path

from .proto import compact

__all__ = [
    "ExtractResult",
    "compact",
    "compile_path",
    "differences",
    "equal",
    "extract",
    "headers_json",
    "is_json_container",
    "key_and_message",
    "read_path",
    "shorten",
    "unwrap_json_string",
]

_MAX_VALUE_CHARS = 120
_MISSING = object()


# ---------------------------------------------------------------- compare


def _normalize_name(name: str) -> str:
    """Field name without style differences: ``proto_name``, ``protoName`` and ``proto_Name`` are the same."""
    return name.replace("_", "").lower()


def _number(x: Any) -> Decimal | None:
    if isinstance(x, bool):
        return None
    if isinstance(x, (int, float)):
        return Decimal(str(x))
    if isinstance(x, str):
        try:
            return Decimal(x.strip())
        except InvalidOperation:
            return None
    return None


def _is_default(x: Any) -> bool:
    """Missing, null and proto3 default values (0, false, "", [], {}) all mean "not set"."""
    if x is _MISSING or x is None:
        return True
    if isinstance(x, bool):
        return not x
    if isinstance(x, (int, float)):
        return x == 0
    if isinstance(x, (str, list, dict)):
        return len(x) == 0
    return False


def _same_primitive(e: Any, a: Any) -> bool:
    if isinstance(e, bool) or isinstance(a, bool):
        return str(e).lower() == str(a).lower()
    en, an = _number(e), _number(a)
    if en is not None and an is not None and (isinstance(e, (int, float)) or isinstance(a, (int, float))):
        return en == an
    return isinstance(e, (str, int, float)) and isinstance(a, (str, int, float)) and str(e) == str(a)


def _show(x: Any) -> str:
    if x is _MISSING:
        return "<missing>"
    s = compact(x)
    return s if len(s) <= _MAX_VALUE_CHARS else f"{s[:_MAX_VALUE_CHARS]}...({len(s)} chars)"


def _compare(path: str, e: Any, a: Any, out: list[str], limit: int) -> None:
    if len(out) >= limit:
        return
    if _is_default(e) and _is_default(a):
        return
    if isinstance(e, dict) and isinstance(a, dict):
        en = {_normalize_name(k): (k, v) for k, v in e.items()}
        an = {_normalize_name(k): (k, v) for k, v in a.items()}
        for nk, (k, v) in en.items():
            _compare(f"{path}.{k}", v, an[nk][1] if nk in an else _MISSING, out, limit)
        for nk, (k, v) in an.items():
            if nk not in en:
                _compare(f"{path}.{k}", _MISSING, v, out, limit)
        return
    if isinstance(e, list) and isinstance(a, list):
        if len(e) != len(a):
            out.append(f"{path}: array size expected {len(e)}, actual {len(a)}")
        for i, (x, y) in enumerate(zip(e, a, strict=False)):
            _compare(f"{path}[{i}]", x, y, out, limit)
        return
    if (
        e is not _MISSING
        and a is not _MISSING
        and not isinstance(e, (dict, list))
        and not isinstance(a, (dict, list))
        and e is not None
        and a is not None
        and _same_primitive(e, a)
    ):
        return
    out.append(f"{path}: expected {_show(e)}, actual {_show(a)}")


def _load(value: str | Any, what: str) -> tuple[Any, str | None]:
    if not isinstance(value, str):
        return value, None
    try:
        return json.loads(value), None
    except ValueError as ex:
        return None, f"$: {what} is not valid JSON: {ex}"


def differences(expected: str | Any, actual: str | Any, limit: int = 30) -> list[str]:
    """Semantic differences of two messages (JSON text or parsed values), as ``path: expected X, actual Y``.

    Tolerated, as the protobuf JSON mapping changes them without changing the message:

    * field name style (``proto_name`` = ``protoName``);
    * proto3 defaults: a missing field equals ``0``, ``false``, ``""``, ``[]``, ``{}`` or ``null``;
    * number formats: ``5``, ``5.0`` and ``"5"`` (int64 is printed as a string).

    Everything else (values, array order and length, nested content) must match.
    """
    e, err = _load(expected, "expected")
    if err:
        return [err]
    a, err = _load(actual, "actual")
    if err:
        return [err]
    out: list[str] = []
    _compare("$", e, a, out, max(1, limit))
    return out


def equal(expected: str | Any, actual: str | Any) -> bool:
    """True if both describe the same message (see :func:`differences`)."""
    return not differences(expected, actual, 1)


# ---------------------------------------------------------------- display


def _cut(x: Any, limit: int) -> Any:
    if isinstance(x, dict):
        return {k: _cut(v, limit) for k, v in x.items()}
    if isinstance(x, list):
        return [_cut(v, limit) for v in x]
    if isinstance(x, str) and len(x) > limit:
        return f"{x[:limit]}...[cut {len(x) - limit} chars]"
    return x


def shorten(text: str | None, max_string_chars: int = 200) -> str:
    """Pretty JSON with string values longer than ``max_string_chars`` cut (0 = no cutting).

    Meant for large messages with base64 images and similar. Text that is not JSON is returned unchanged.
    """
    if text is None:
        return "null"
    try:
        value = json.loads(text)
    except ValueError:
        return text
    return json.dumps(_cut(value, max_string_chars) if max_string_chars > 0 else value, indent=2, ensure_ascii=False)


# ---------------------------------------------------------------- JSONPath


@lru_cache(maxsize=256)
def compile_path(expression: str) -> JSONPath:
    """Compiles a JSONPath (filters like ``$.items[?(@.id == 1)]`` are supported).

    :raises ValueError: invalid expression
    """
    try:
        return _parse_path(expression.strip())
    except (JsonPathParserError, Exception) as e:  # the lexer raises plain Exception subclasses
        raise ValueError(f"Invalid JSONPath '{expression}': {e}") from e


def read_path(path: str | JSONPath, value: str | Any) -> list[Any]:
    """All values the path selects; ``[]`` when none or the input is not JSON."""
    p = compile_path(path) if isinstance(path, str) else path
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return []
    try:
        return [m.value for m in p.find(value)]
    except TypeError, AttributeError, KeyError, IndexError:
        return []


# ---------------------------------------------------------------- extract


@dataclass(frozen=True, slots=True)
class ExtractResult:
    """The extracted part and the message without it (what is cut off)."""

    extracted: str
    remainder: str


def _steps(node: JSONPath, expression: str) -> list[str | int]:
    match node:
        case jp.Root():
            return []
        case jp.Child(left=left, right=right):
            return _steps(left, expression) + _steps(right, expression)
        case jp.Fields(fields=(name,)) if name != "*":
            return [name]
        case jp.Index(indices=[int() as i]):
            return [i]
        case _:
            raise ValueError(f"Extract JSONPath must point to a single node (no filters/wildcards): {expression}")


def _hint(doc: Any, last: str | int | None) -> str:
    parts = []
    if isinstance(doc, dict):
        parts.append(f"Top-level fields: {list(doc)}.")
    if isinstance(last, str):
        found: list[str] = []

        def walk(x: Any, at: str) -> None:
            if len(found) >= 10:
                return
            if isinstance(x, dict):
                for k, v in x.items():
                    if k.lower() == last.lower() and len(found) < 10:
                        found.append(f"{at}.{k}")
                    walk(v, f"{at}.{k}")
            elif isinstance(x, list):
                for i, v in enumerate(x):
                    walk(v, f"{at}[{i}]")

        walk(doc, "$")
        if found:
            parts.append(f"Fields named '{last}': {found}.")
    return " ".join(parts)


def unwrap_json_string(s: str) -> str:
    """A string holding a JSON object/array is returned as that (compact) JSON; other strings as they are."""
    t = s.strip()
    if t[:1] in ("{", "["):
        try:
            v = json.loads(t)
            if isinstance(v, (dict, list)):
                return compact(v)
        except ValueError:
            pass
    return s


def extract(text: str, path: str) -> ExtractResult:
    """Cuts one node (e.g. ``$.payload`` or ``$.items[0].data``) out of a message.

    A string field that holds JSON is unwrapped to that JSON.

    :raises ValueError: invalid or non-definite path, path not in the message, or the message is not JSON
    """
    steps = _steps(compile_path(path), path)
    try:
        doc = json.loads(text)
    except ValueError as e:
        raise ValueError(f"Extract JSONPath '{path}': the message is not valid JSON") from e
    node: Any = doc
    for step in steps:
        try:
            is_item = isinstance(step, int) and isinstance(node, list)
            if is_item or (isinstance(step, str) and isinstance(node, dict) and step in node):
                node = node[step]
            else:
                raise LookupError
        except LookupError, TypeError:
            raise ValueError(
                f"Extract JSONPath '{path}' not found in the message. " + _hint(doc, steps[-1] if steps else None)
            ) from None
    extracted = unwrap_json_string(node) if isinstance(node, str) else compact(node)
    if not steps:
        return ExtractResult(extracted, "{}")
    rest = copy.deepcopy(doc)
    target = rest
    for step in steps[:-1]:
        target = target[step]
    del target[steps[-1]]
    return ExtractResult(extracted, compact(rest))


# ---------------------------------------------------------------- result value


def is_json_container(s: str | None) -> bool:
    t = (s or "").lstrip()
    return t[:1] in ("{", "[")


def key_and_message(key: str | None, message: str | None) -> str:
    """``{"key": <record key or null>, "message": <JSON or string>}`` - the result value of a found message."""
    msg: Any = message
    if message is not None and is_json_container(message):
        try:
            msg = json.loads(message)
        except ValueError:
            msg = message
    return compact({"key": key, "message": msg})


def headers_json(headers: Mapping[str, str]) -> str:
    """Record headers as a compact JSON object."""
    return compact(dict(headers))
