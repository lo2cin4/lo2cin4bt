"""Filesystem generations for the in-process metrics selector index."""

from __future__ import annotations

import os
from pathlib import Path

from runtime_contracts.windows_path_io import io_path


if os.name == "nt":
    import ctypes
    from ctypes import wintypes
    import struct

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _open_directory = _kernel32.CreateFileW
    _open_directory.argtypes = (
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    )
    _open_directory.restype = wintypes.HANDLE
    _directory_info = _kernel32.GetFileInformationByHandleEx
    _directory_info.argtypes = (
        wintypes.HANDLE, ctypes.c_int, wintypes.LPVOID, wintypes.DWORD,
    )
    _directory_info.restype = wintypes.BOOL
    _close = _kernel32.CloseHandle
    _close.argtypes = (wintypes.HANDLE,)
    _close.restype = wintypes.BOOL
    _INVALID_HANDLE = wintypes.HANDLE(-1).value
    # FILE_ID_BOTH_DIR_INFO through FileId. The variable filename begins at byte 104.
    _DIRECTORY_RECORD = struct.Struct("<IIqqqqqqIIIb27xq")
    _FILE_LIST_DIRECTORY = 1
    _SHARE_ALL = 7
    _OPEN_EXISTING = 3
    _BACKUP_SEMANTICS = 0x02000000
    _ID_BOTH_DIRECTORY_INFO = 10
    _NO_MORE_FILES = 18

    def _directory_entries(path: Path) -> dict:
        # Windows stat().st_ctime_ns is creation time. NTFS ChangeTime also
        # sees in-place writes followed by restoring the original mtime.
        handle = _open_directory(
            str(io_path(path)), _FILE_LIST_DIRECTORY, _SHARE_ALL, None,
            _OPEN_EXISTING, _BACKUP_SEMANTICS, None,
        )
        if handle == _INVALID_HANDLE:
            error = ctypes.get_last_error()
            if error in (2, 3):
                return {}
            raise ctypes.WinError(error)
        try:
            entries = {}
            buffer = ctypes.create_string_buffer(65536)
            while _directory_info(handle, _ID_BOTH_DIRECTORY_INFO, buffer, len(buffer)):
                offset = 0
                while True:
                    record = _DIRECTORY_RECORD.unpack_from(buffer, offset)
                    step, _, birth, _, modified, changed, size, _, attrs, name_bytes, _, _, file_id = record
                    start = offset + _DIRECTORY_RECORD.size
                    name = buffer[start:start + name_bytes].decode("utf-16-le")
                    if name not in (".", ".."):
                        key = name.casefold()
                        if key in entries:
                            raise OSError("case-sensitive directory cannot be indexed")
                        entries[key] = (name, modified, size, changed, birth, file_id, attrs)
                    if not step:
                        break
                    offset += step
            error = ctypes.get_last_error()
            if error != _NO_MORE_FILES:
                raise ctypes.WinError(error)
            return entries
        finally:
            _close(handle)
else:
    def _directory_entries(path: Path) -> dict:
        try:
            with os.scandir(path) as listing:
                entries = {}
                for item in listing:
                    try:
                        stat = item.stat(follow_symlinks=False)
                    except FileNotFoundError:
                        continue
                    entries[item.name] = (
                        item.name, stat.st_mtime_ns, stat.st_size, stat.st_ctime_ns,
                        stat.st_dev, stat.st_ino, stat.st_mode,
                    )
                return entries
        except FileNotFoundError:
            return {}


class FileGenerations:
    """Share directory reads within one pass, including missing-path evidence."""

    def __init__(self):
        self._directories: dict[Path, dict] = {}

    def directory(self, path: Path) -> dict:
        if path not in self._directories:
            self._directories[path] = _directory_entries(path)
        return self._directories[path]

    @staticmethod
    def validate_entry(entry: tuple) -> None:
        if os.name == "nt":
            if entry[-1] & 0x400 or not entry[3] or not entry[5]:
                raise OSError("untrusted Windows file generation")
        elif entry[-1] & 0o170000 == 0o120000:
            raise OSError("symbolic link cannot be indexed")

    @staticmethod
    def location(path: Path) -> tuple[Path, str]:
        return path.parent, path.name.casefold() if os.name == "nt" else path.name

    def at(self, parent: Path, name: str) -> tuple | None:
        entry = self.directory(parent).get(name)
        if entry is not None:
            self.validate_entry(entry)
        return entry

    def file(self, path: Path) -> tuple | None:
        return self.at(*self.location(path))


class FileGenerationPlan:
    """Compile stable dependency paths once, then compare only file metadata."""

    def __init__(self, paths: tuple[Path, ...], root: Path):
        self.paths = paths
        parents = set()
        for path in paths:
            parent = path.parent
            while parent not in parents and parent.is_relative_to(root):
                parents.add(parent)
                parent = parent.parent
        self.parents = tuple(FileGenerations.location(path) for path in sorted(parents))
        self.files = tuple(FileGenerations.location(path) for path in paths)

    def read(self, view: FileGenerations) -> tuple:
        # Ancestor identity binds path resolution without invalidating sibling runs.
        ancestors = tuple(
            None if entry is None else (entry[0], *entry[4:])
            for entry in (view.at(*location) for location in self.parents)
        )
        return ancestors, tuple(view.at(*location) for location in self.files)
