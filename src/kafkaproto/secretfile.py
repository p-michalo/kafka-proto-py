"""Passwords and other per-environment values kept outside the test code.

Lookup order for a key such as ``kafka.app1.sitea.pass``:

1. the properties file (``key=value`` lines; relative paths are resolved against ``base_dir``);
2. the fallback mapping (default: environment variables) under the same key, then under the environment-style
   name ``KAFKA_APP1_SITEA_PASS``;
3. ``""``.

Values are never logged; :meth:`Secrets.diagnostics` reports key names only.
"""

import logging
import os
import re
import threading
from collections.abc import Mapping
from pathlib import Path

from .paths import PathLike, resolve_path

__all__ = ["Secrets", "env_name", "read_properties"]

log = logging.getLogger(__name__)


def env_name(key: str) -> str:
    """``kafka.app1.sitea.pass`` -> ``KAFKA_APP1_SITEA_PASS``."""
    return re.sub(r"[^A-Za-z0-9]", "_", key).upper()


def read_properties(path: Path) -> dict[str, str]:
    """Reads a Java-style ``.properties`` file (``=`` or ``:`` separator, ``#``/``!`` comments, ``\\`` line
    continuation and escapes)."""
    props: dict[str, str] = {}
    pending = ""
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = pending + raw.lstrip()
        pending = ""
        if not line or line[0] in "#!":
            continue
        if _odd_trailing_backslashes(line):
            pending = line[:-1]
            continue
        key, value = _split_property(line)
        props[_unescape(key)] = _unescape(value)
    if pending:
        key, value = _split_property(pending)
        props[_unescape(key)] = _unescape(value)
    return props


def _odd_trailing_backslashes(s: str) -> bool:
    n = len(s) - len(s.rstrip("\\"))
    return n % 2 == 1


def _split_property(line: str) -> tuple[str, str]:
    i = 0
    while i < len(line):
        c = line[i]
        if c == "\\":
            i += 2
            continue
        if c in "=: \t":
            key = line[:i]
            rest = line[i:].lstrip(" \t")
            if (rest[:1] in ("=", ":") and c in " \t") or c in "=:":
                rest = rest[1:]
            return key, rest.lstrip(" \t")
        i += 1
    return line, ""


def _unescape(s: str) -> str:
    out: list[str] = []
    i = 0
    while i < len(s):
        c = s[i]
        if c == "\\" and i + 1 < len(s):
            n = s[i + 1]
            if n == "u" and i + 6 <= len(s):
                try:
                    out.append(chr(int(s[i + 2 : i + 6], 16)))
                    i += 6
                    continue
                except ValueError:
                    pass
            out.append({"t": "\t", "n": "\n", "r": "\r", "f": "\f"}.get(n, n))
            i += 2
            continue
        out.append(c)
        i += 1
    return "".join(out)


class Secrets:
    """Looks up values in a properties file, then in a fallback mapping (environment variables by default).

    The file is read again when it changes, so a long-running framework sees edits. Thread-safe.
    """

    def __init__(
        self,
        file: PathLike | None = None,
        *,
        base_dir: PathLike | None = None,
        fallback: Mapping[str, str] | None = None,
    ) -> None:
        self._path = resolve_path(file, base_dir) if file is not None and os.fspath(file).strip() else None
        self._base_dir = base_dir
        self._fallback: Mapping[str, str] = os.environ if fallback is None else fallback
        self._lock = threading.Lock()
        self._cache: tuple[float, dict[str, str]] | None = None
        self._empty_keys: set[str] = set()
        self._warned_missing = False

    @property
    def path(self) -> Path | None:
        return self._path

    def file_state(self) -> str:
        """E.g. ``C:\\t\\secrets.properties (found)``, for error messages."""
        if self._path is None:
            return "no secrets file set"
        if self._path.is_file():
            return f"{self._path} (found)"
        return f"{self._path} (NOT FOUND; base folder: {self._base_dir or Path.cwd()})"

    def _file_values(self) -> dict[str, str] | None:
        if self._path is None:
            return None
        try:
            mtime = self._path.stat().st_mtime
        except OSError:
            if not self._warned_missing:
                log.warning("Secrets file %s - values come from the fallback instead", self.file_state())
                self._warned_missing = True
            return None
        if self._cache is None or self._cache[0] != mtime:
            try:
                self._cache = (mtime, read_properties(self._path))
            except (OSError, UnicodeError) as e:
                raise ValueError(f"Cannot read secrets file {self._path}: {e}") from e
        return self._cache[1]

    def get(self, key: str, default: str = "") -> str:
        """The trimmed value of ``key``; ``default`` when no source has a non-blank value."""
        with self._lock:
            values = self._file_values()
            if values is not None:
                v = values.get(key)
                if v is not None and v.strip():
                    return v.strip()
                if v is None:
                    log.info("Secrets file %s: no key '%s' - using the fallback", self._path, key)
                else:
                    log.warning("Secrets file %s: key '%s' has an empty value - using the fallback", self._path, key)
            for name in (key, env_name(key)):
                v = self._fallback.get(name)
                if v is not None and v.strip():
                    return v.strip()
            self._empty_keys.add(key)
            return default

    def first(self, *keys: str, default: str = "") -> str:
        """The value of the first key that has one, e.g. a per-config key, then a per-site key."""
        for key in keys:
            if v := self.get(key):
                return v
        return default

    def file_keys(self) -> list[str]:
        """Key names (never values) in the secrets file."""
        with self._lock:
            values = self._file_values()
            return sorted(values) if values else []

    def diagnostics(self) -> str:
        """For error messages: the file, the keys looked up without a value and the key names in the file."""
        return (
            f"secrets file: {self.file_state()}; keys with no value anywhere: {sorted(self._empty_keys)}; "
            f"keys in the file: {self.file_keys()}"
        )
