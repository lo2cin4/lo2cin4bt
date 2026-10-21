"""Bounded OS-backed coordination contracts; subprocesses are real holders."""
import gc
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.runtime import artifact_coordination as ac


CHILD = '''
import json,os,sys
from pathlib import Path
from app.runtime.artifact_coordination import coordinate
try:
    with coordinate(Path(sys.argv[1]), 'run', 'metrics', timeout=.3):
        print(json.dumps({'acquired':True,'pid':os.getpid()}),flush=True)
        if sys.argv[2]=='hold': sys.stdin.readline()
except TimeoutError:
    print(json.dumps({'acquired':False,'pid':os.getpid()}),flush=True)
'''


def child(root, mode):
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE='1')
    return subprocess.Popen([sys._base_executable, '-B', '-c', CHILD, str(root), mode],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, env=env)


def event(process):
    ready, lines = threading.Event(), []

    def read():
        lines.append(process.stdout.readline())
        ready.set()

    threading.Thread(target=read, daemon=True).start()
    if not ready.wait(30):
        process.kill()
        process.wait(timeout=8)
        pytest.fail(f'PID {process.pid} handshake timeout; stderr: {process.stderr.read()}')
    if not lines[0]:
        process.wait(timeout=8)
        pytest.fail(process.stderr.read())
    return json.loads(lines[0])


def close(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=8)
    process.stdin.close()
    process.stdout.close()
    process.stderr.close()


def test_process_exclusion_crash_release_and_foreign_handle(tmp_path):
    sentinel = (tmp_path / 'sentinel').open('x+b')
    sentinel.write(b'alive')
    sentinel.flush()
    holder = child(tmp_path, 'hold')
    try:
        got = event(holder)
        assert got == {'acquired': True, 'pid': holder.pid}
        contender = child(tmp_path, 'try')
        try:
            assert event(contender)['acquired'] is False
            assert contender.wait(8) == 0
        finally:
            close(contender)
        holder.kill()
        holder.wait(8)
        contender = child(tmp_path, 'try')
        try:
            assert event(contender)['acquired'] is True
            assert contender.wait(8) == 0
        finally:
            close(contender)
        sentinel.seek(0)
        assert sentinel.read() == b'alive'
    finally:
        close(holder)
        sentinel.close()


def test_nested_stripe_reentry_thread_timeout_and_release(tmp_path):
    with ac.coordinate(tmp_path, 'run', 'metrics'):
        with ac.coordinate(tmp_path, 'run', 'metrics'):
            with ac.coordinate(tmp_path, 'run', 'shared', 'digest'):
                pass
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(_attempt, tmp_path)
            assert future.result(3) is False
    assert _attempt(tmp_path)
    gc.collect()
    assert not ac._STATES


def _attempt(root):
    try:
        with ac.coordinate(root, 'run', 'metrics', timeout=.1):
            return True
    except TimeoutError:
        return False


def test_inverse_order_rejected_and_exception_releases(tmp_path):
    with ac.coordinate(tmp_path, 'run', 'shared', 'digest'):
        with pytest.raises(ac.LockOrderError):
            with ac.coordinate(tmp_path, 'run', 'metrics'):
                pass
    with pytest.raises(RuntimeError, match='injected'):
        with ac.coordinate(tmp_path, 'run', 'metrics'):
            raise RuntimeError('injected')
    assert _attempt(tmp_path)


def test_initialization_is_bounded_and_empty_file_recovers(tmp_path):
    metadata = tmp_path / '.runtime-coordination'
    metadata.mkdir()
    stripe = ac.stripe_index('run', 'metrics', '')
    lock = metadata / f'v1-{stripe:02d}.lock'
    lock.open('xb').close()  # simulate creator crash before initialization
    assert _attempt(tmp_path)
    identity = lock.stat().st_ino
    with ThreadPoolExecutor(4) as pool:
        assert all(pool.map(_attempt, [tmp_path] * 4))
    assert lock.stat().st_size == 1
    assert lock.stat().st_ino == identity
    assert len(list(metadata.iterdir())) <= 64


@pytest.mark.parametrize('alias', ['dot', 'case', 'extended'])
def test_alias_identity_and_exclusion(tmp_path, alias):
    if os.name != 'nt' and alias != 'dot':
        pytest.skip('Windows pathname alias contract')
    other = {'dot': tmp_path / '..' / tmp_path.name,
             'case': Path(str(tmp_path).upper()),
             'extended': Path('\\\\?\\' + str(tmp_path))}[alias]
    assert ac.physical_identity(tmp_path) == ac.physical_identity(other)
    with ac.coordinate(tmp_path, 'run', 'metrics'):
        with ThreadPoolExecutor(1) as pool:
            assert pool.submit(_attempt, other).result(3) is False


def test_same_tier_collision_reenters_without_second_os_lock(tmp_path):
    groups = {}
    for i in range(100):
        run = f'run{i}'
        stripe = ac.stripe_index(run, 'metrics', '')
        if stripe in groups:
            with ac.coordinate(tmp_path, groups[stripe], 'metrics'):
                with ac.coordinate(tmp_path, run, 'metrics', timeout=.1):
                    pass
            return
        groups[stripe] = run
    pytest.fail('pigeonhole requires a collision')


def test_different_run_process_can_enter_distinct_stripe(tmp_path):
    other = next(f'other{i}' for i in range(100)
                 if ac.stripe_index(f'other{i}', 'metrics') != ac.stripe_index('run', 'metrics'))
    script = CHILD.replace("'run', 'metrics'", repr(other) + ", 'metrics'")
    with ac.coordinate(tmp_path, 'run', 'metrics'):
        process = subprocess.Popen([sys._base_executable, '-B', '-c', script, str(tmp_path), 'try'],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True)
        try:
            assert event(process)['acquired'] is True
            assert process.wait(8) == 0
        finally:
            close(process)


def test_metadata_is_bounded_and_not_reset(tmp_path):
    seen = set()
    for family in ('metrics', 'projection', 'shared', 'package'):
        for i in range(200):
            stripe = ac.stripe_index(f'r{i}', family)
            if stripe in seen:
                continue
            with ac.coordinate(tmp_path, f'r{i}', family):
                pass
            seen.add(stripe)
    assert len(seen) == 64
    files = list((tmp_path / '.runtime-coordination').iterdir())
    before = {p.name: (p.stat().st_ino, p.read_bytes()) for p in files}
    assert len(files) == 64
    assert sum(p.stat().st_size for p in files) == 64  # logical bytes only
    assert _attempt(tmp_path)
    assert before == {p.name: (p.stat().st_ino, p.read_bytes()) for p in files}


@pytest.mark.skipif(os.name != 'nt', reason='Win32 handle accounting')
def test_repeated_identity_and_scopes_do_not_leak_handles(tmp_path):
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL('kernel32', use_last_error=True)
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    kernel.GetProcessHandleCount.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]

    def count():
        value = wintypes.DWORD()
        assert kernel.GetProcessHandleCount(kernel.GetCurrentProcess(), ctypes.byref(value))
        return value.value

    assert _attempt(tmp_path)
    before = count()
    identity = ac.physical_identity(tmp_path)
    for _ in range(50):
        assert ac.physical_identity(tmp_path) == identity
        assert _attempt(tmp_path)
    gc.collect()
    assert count() <= before + 2
    assert not ac._STATES


def test_reentering_lower_tier_does_not_hide_highest_held_rank(tmp_path):
    with ac.coordinate(tmp_path, 'run', 'metrics'):
        with ac.coordinate(tmp_path, 'run', 'shared', 'digest'):
            with ac.coordinate(tmp_path, 'run', 'metrics'):
                with pytest.raises(ac.LockOrderError):
                    with ac.coordinate(tmp_path, 'run', 'projection'):
                        pass
