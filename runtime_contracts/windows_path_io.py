"""Windows extended-length adapters for already validated filesystem paths."""

from __future__ import annotations

import os
from pathlib import Path
from typing import IO, Any


def io_path(value: Path | str) -> str:
    """Return an OS I/O spelling without changing the canonical stored path."""

    text = os.path.abspath(os.fspath(value))
    if os.name != "nt" or text.startswith("\\\\?\\"):
        return text
    if text.startswith("\\\\"):
        return "\\\\?\\UNC\\" + text[2:]
    return "\\\\?\\" + text


def is_file(value: Path | str) -> bool:
    return os.path.isfile(io_path(value))


def is_symlink(value: Path | str) -> bool:
    return os.path.islink(io_path(value))


def read_bytes(value: Path | str) -> bytes:
    with open(io_path(value), "rb") as handle:
        return handle.read()


def read_text(value: Path | str, *, encoding: str) -> str:
    with open(io_path(value), "r", encoding=encoding) as handle:
        return handle.read()


def open_binary(value: Path | str) -> IO[Any]:
    return open(io_path(value), "rb")
