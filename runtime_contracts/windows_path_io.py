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
    path = Path(value)
    target = io_path(value)
    return (
        path.is_symlink()
        or os.path.islink(target)
        or (hasattr(os.path, "isjunction") and os.path.isjunction(target))
    )


def assert_no_symlink_ancestry(
    raw_path: Path | str,
    *,
    root: Path | str | None = None,
    error_message: str = "path ancestry contains a symlink",
) -> Path:
    """Reject symlinks/junctions on raw_path and its ancestors up to root before resolving."""
    root_keys: set[str] = set()
    if root is not None:
        raw_root = io_path(root)
        resolved_root = io_path(Path(raw_root).resolve())
        root_keys.add(os.path.normcase(raw_root))
        root_keys.add(os.path.normcase(resolved_root))

    original = Path(raw_path)
    if ".." in original.parts:
        probe = Path(original.anchor) if original.is_absolute() else Path.cwd()
        start_idx = 1 if original.is_absolute() else 0
        inside_root = root is None
        for part in original.parts[start_idx:]:
            if part == ".":
                continue
            if part == "..":
                probe = probe.parent
                continue
            probe = probe / part
            if not inside_root and os.path.normcase(io_path(probe)) in root_keys:
                inside_root = True
            if inside_root and is_symlink(probe):
                raise ValueError(error_message)

    unresolved = Path(io_path(raw_path))
    for ancestor in [unresolved, *unresolved.parents]:
        if is_symlink(ancestor):
            raise ValueError(error_message)
        if root_keys and os.path.normcase(io_path(ancestor)) in root_keys:
            break
    return unresolved.resolve(strict=True)


def read_bytes(value: Path | str) -> bytes:
    with open(io_path(value), "rb") as handle:
        return handle.read()


def read_text(value: Path | str, *, encoding: str) -> str:
    with open(io_path(value), "r", encoding=encoding) as handle:
        return handle.read()


def open_binary(value: Path | str) -> IO[Any]:
    return open(io_path(value), "rb")
