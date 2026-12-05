"""Bounded local filesystem coordination for validated app roots.

Windows byte locks are host-validated; POSIX flock is implemented but requires
host validation before claiming platform acceptance. No unlocked fallback.
Metadata: app_root/.runtime-coordination/v1-{00..63}.lock, outside packages.
"""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from collections.abc import Mapping
import errno
from functools import wraps
import hashlib
import os
from pathlib import Path
import threading
import time
from weakref import WeakValueDictionary


class CoordinationError(RuntimeError):
    pass


class LockOrderError(CoordinationError):
    pass


_TIERS = {'metrics': 0, 'projection': 1, 'shared': 2, 'package': 3}
_GUARD = threading.Lock()
_STATES: WeakValueDictionary[tuple[tuple[int, int], int], _State] = WeakValueDictionary()
_LOCAL = threading.local()


class _State:
    def __init__(self):
        self.lock = threading.RLock()
        self.depth = 0


def stripe_index(run_id: str, family: str, resource: str = '') -> int:
    run = str(run_id).strip()
    if not run or run in {'.', '..'} or any(c in run for c in '/\\:'):
        raise ValueError('run_id must be a plain filename-safe identifier')
    if family not in _TIERS:
        raise ValueError('unknown coordination family')
    text = run + '\0' + resource
    if os.name == 'nt':
        text = text.casefold()
    return _TIERS[family] * 16 + hashlib.sha256(text.encode()).digest()[0] % 16


@contextmanager
def _root_identity(root):
    path = Path(root)
    if not path.is_dir() or path.is_symlink() or path.is_junction():
        raise CoordinationError('app root must be an existing non-link directory')
    if os.name == 'nt':
        import ctypes
        from ctypes import wintypes

        kernel = ctypes.WinDLL('kernel32', use_last_error=True)
        kernel.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD,
                                      wintypes.DWORD, ctypes.c_void_p,
                                      wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        kernel.CreateFileW.restype = wintypes.HANDLE
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]

        class Info(ctypes.Structure):
            _fields_ = [('attributes', wintypes.DWORD), ('created', wintypes.FILETIME),
                        ('accessed', wintypes.FILETIME), ('written', wintypes.FILETIME),
                        ('volume', wintypes.DWORD), ('sizehigh', wintypes.DWORD),
                        ('sizelow', wintypes.DWORD), ('links', wintypes.DWORD),
                        ('idhigh', wintypes.DWORD), ('idlow', wintypes.DWORD)]

        kernel.GetFileInformationByHandle.argtypes = [wintypes.HANDLE, ctypes.POINTER(Info)]
        kernel.GetFileInformationByHandle.restype = wintypes.BOOL
        # Deny delete while scope is live; only this owned handle is closed.
        handle = kernel.CreateFileW(str(path), 0, 3, None, 3, 0x02000000, None)
        if handle == ctypes.c_void_p(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            info = Info()
            if not kernel.GetFileInformationByHandle(handle, ctypes.byref(info)):
                raise ctypes.WinError(ctypes.get_last_error())
            identity = (info.volume, (info.idhigh << 32) | info.idlow)
            if not all(identity):
                raise CoordinationError('filesystem identity unavailable')
            yield identity
        finally:
            kernel.CloseHandle(handle)
    elif os.name == 'posix':
        fd = os.open(path, os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0))
        try:
            stat = os.fstat(fd)
            if not stat.st_ino:
                raise CoordinationError('filesystem identity unavailable')
            yield (stat.st_dev, stat.st_ino)
        finally:
            os.close(fd)
    else:
        raise CoordinationError('unsupported filesystem lock platform')


def physical_identity(root):
    with _root_identity(root) as identity:
        return identity


def _os_lock(fd, acquire):
    if os.name == 'nt':
        import msvcrt
        os.lseek(fd, 0, os.SEEK_SET)
        msvcrt.locking(fd, msvcrt.LK_NBLCK if acquire else msvcrt.LK_UNLCK, 1)
    elif os.name == 'posix':
        import fcntl
        fcntl.flock(fd, (fcntl.LOCK_EX | fcntl.LOCK_NB) if acquire else fcntl.LOCK_UN)
    else:
        raise CoordinationError('unsupported filesystem lock platform')


@contextmanager
def coordinate(app_root, run_id, family, resource='', *, timeout=30.0):
    """Acquire one tier/stripe, reentrant per thread, with a total deadline."""
    deadline = time.monotonic() + max(0.0, timeout)
    stripe = stripe_index(run_id, family, resource)
    root = Path(app_root)
    with _root_identity(root) as identity:
        key = (identity, stripe)
        stack = getattr(_LOCAL, 'stack', [])
        if stack and key not in stack:
            if identity != stack[-1][0] or stripe < max(held[1] for held in stack):
                raise LockOrderError('coordination locks require one root and ascending stripes')
        with _GUARD:
            state = _STATES.get(key)
            if state is None:
                state = _State()
                _STATES[key] = state
        if not state.lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            raise TimeoutError('projection coordination thread deadline exceeded')
        fd = None
        locked = False
        entered = False
        try:
            if not state.depth:
                directory = root / '.runtime-coordination'
                directory.mkdir(exist_ok=True)
                if directory.is_symlink() or directory.is_junction():
                    raise CoordinationError('coordination metadata cannot be redirected')
                path = directory / f'v1-{stripe:02d}.lock'
                if path.is_symlink():
                    raise CoordinationError('coordination stripe cannot be redirected')
                fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0), 0o600)
                while True:
                    try:
                        _os_lock(fd, True)
                        locked = True
                        break
                    except OSError as exc:
                        if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                            raise
                        if time.monotonic() >= deadline:
                            raise TimeoutError('projection coordination OS deadline exceeded') from exc
                        time.sleep(min(.01, max(0, deadline - time.monotonic())))
                size = os.fstat(fd).st_size
                if size == 0:
                    os.lseek(fd, 0, os.SEEK_SET)
                    if os.write(fd, b'0') != 1:
                        raise CoordinationError('coordination initialization incomplete')
                    os.fsync(fd)
                elif size != 1:
                    raise CoordinationError('coordination stripe has invalid size')
                if physical_identity(root) != identity:
                    raise CoordinationError('app root identity changed while waiting')
            state.depth += 1
            entered = True
            _LOCAL.stack = stack + [key]
            yield
            if physical_identity(root) != identity:
                raise CoordinationError('app root identity changed during operation')
        finally:
            if entered:
                _LOCAL.stack = stack
                state.depth -= 1
            try:
                if fd is not None:
                    try:
                        if locked:
                            _os_lock(fd, False)
                    finally:
                        os.close(fd)
            finally:
                state.lock.release()


def registry_scope(registry, run_id, family, resource='', *, timeout=30.0):
    paths = registry.resolve_run_paths(run_id)
    registry.result_packages._require_managed_root()
    return coordinate(paths['app_root'], run_id, family, resource, timeout=timeout)


# Role/schema contracts cover relocated projection files. Namespace fallback
# covers unknown/future chart JSON, including WFA, without a filename allowlist.
_PROJECTION_SCHEMAS = {
    'metrics_overview_index.v1': 'metrics',
    'plot_bundle.v1': 'projection',
    'plot_bundle_index.v1': 'projection',
    'backtest_detail_index.v1': 'projection',
    'backtest_detail_index.v2': 'projection',
    'backtest_detail_bundle.v3': 'projection',
}
_PROJECTION_ROLES = {
    'metrics_overview_payload': 'metrics',
    'metrics_overview_payload_json': 'metrics',
    'metrics_overview_index': 'metrics',
    'chart_payload': 'projection',
    'plot_bundle_json': 'projection',
    'backtest_detail_bundle_json': 'projection',
    'backtest_detail_index': 'projection',
    'ai_readable_output_json': 'projection',
    'backtest_candidate_detail': 'projection',
    'candidate_detail_json': 'projection',
}


def projection_families(app_root, run_id, artifact):
    """Return lower tiers from published metadata and managed path contracts."""
    schema = str(artifact.get('schema_version', ''))
    role = str(artifact.get('artifact_type', ''))
    path = Path(str(artifact.get('path', '')))
    def comparable(value):
        text = str(Path(value).resolve())
        if os.name == 'nt':
            if text.startswith('\\\\?\\UNC\\'):
                text = '\\\\' + text[8:]
            elif text.startswith('\\\\?\\'):
                text = text[4:]
        return Path(text)
    try:
        relative = comparable(path).relative_to(comparable(app_root))
        parts = relative.parts
    except ValueError:
        parts = ()  # Existing package containment validation still rejects escape.
    normalized = tuple(part.casefold() for part in parts) if os.name == 'nt' else parts
    run = str(run_id).strip().casefold() if os.name == 'nt' else str(run_id).strip()
    if normalized and normalized[0] in {'chart_payloads', 'ai_review'}:
        if len(normalized) < 3 or normalized[1] != run:
            raise CoordinationError('mutable projection belongs to a different run')
    immutable_shared = (
        len(normalized) == 4 and normalized[:3] == ('chart_payloads', run, 'shared_series')
        and schema == 'chart_shared_series.v1' and role == 'chart_shared_series_json'
        and path.suffix.lower() == '.json' and len(path.stem) == 64
        and all(char in '0123456789abcdef' for char in path.stem)
    )
    if immutable_shared:
        return set()
    families = {family for family in (_PROJECTION_SCHEMAS.get(schema), _PROJECTION_ROLES.get(role)) if family}
    if normalized and normalized[0] == 'chart_payloads':
        # A metrics path contract supplements older generic manifest roles.
        families.add('metrics' if normalized[-1] == 'metrics_overview_payload.json' else 'projection')
    elif normalized and normalized[0] == 'ai_review':
        families.add('projection')
    elif 'candidate_artifacts_cache' in normalized:
        families.add('projection')
    return families


def serialized_package(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        run_id = kwargs.get('run_id', args[0] if args else None)
        self._require_managed_root()
        families = set()
        if method.__name__ in {'publish', 'prepare_publication', 'append_artifacts'}:
            # Snapshot input iterables before taking package rank. Only mutable
            # projections require lower tiers; closed shared blobs remain lock-free.
            kwargs['artifacts'] = list(kwargs['artifacts'])
            for artifact in kwargs['artifacts']:
                if isinstance(artifact, Mapping):
                    families.update(projection_families(self.app_root, run_id, artifact))
        with ExitStack() as scopes:
            for family in sorted(families, key=_TIERS.__getitem__):
                scopes.enter_context(coordinate(self.app_root, run_id, family))
            scopes.enter_context(coordinate(self.app_root, run_id, 'package'))
            return method(self, *args, **kwargs)
    return wrapped



def serialized_package_read(method):
    """Public candidate artifact read: lock before locator selection and opening.

    No production caller currently nests this general-purpose API under a detail
    scope. Specific immutable shared readers use verify_artifact_path instead.
    """
    @wraps(method)
    def wrapped(self, run_id, *args, **kwargs):
        self._require_managed_root()
        with coordinate(self.app_root, run_id, 'metrics'):
            with coordinate(self.app_root, run_id, 'projection'):
                return method(self, run_id, *args, **kwargs)
    return wrapped


def serialized_projection(family):
    """For instance methods whose first argument is a run_id."""
    def decorate(method):
        @wraps(method)
        def wrapped(self, run_id, *args, **kwargs):
            with registry_scope(self.registry, run_id, family):
                return method(self, run_id, *args, **kwargs)
        return wrapped
    return decorate
