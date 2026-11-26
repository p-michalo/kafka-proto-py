"""File paths in a test suite: absolute as given, relative to a base folder (e.g. the folder of the test file).

Both ``/`` and ``\\`` work on Windows.
"""

import os
from pathlib import Path

__all__ = ["resolve", "resolve_path"]

type PathLike = str | os.PathLike[str]


def resolve_path(path: PathLike, base_dir: PathLike | None = None) -> Path:
    """Absolute, normalized path. A relative path is resolved against ``base_dir`` (default: the working folder).

    :raises ValueError: blank path
    """
    text = os.fspath(path).strip()
    if not text:
        raise ValueError("Path is empty")
    p = Path(text.replace("\\", "/") if os.sep == "/" else text)
    if not p.is_absolute():
        p = Path(base_dir if base_dir is not None else Path.cwd()) / p
    return Path(os.path.normpath(p.absolute()))


def resolve(path: PathLike | None, base_dir: PathLike | None = None) -> str:
    """Like :func:`resolve_path` as a string; a blank or ``None`` path gives ``""``."""
    if path is None or not os.fspath(path).strip():
        return ""
    return str(resolve_path(path, base_dir))
