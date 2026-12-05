"""A timed-out result view must not terminate an unrelated live backtest."""

import json
import os
import queue
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from runtime_transport.engine_service_client import EngineServiceClient


class ConcurrentService:
    def __init__(self):
        self.returncode = None
        self.responses = queue.Queue()
        self.started = threading.Event()
        self.finish = threading.Event()
        self.cancelled = []
        self.buffer = ""
        self.stdin = self
        self.stdout = iter(self.responses.get, None)

    def write(self, value):
        self.buffer += value
        while "\n" in self.buffer:
            line, self.buffer = self.buffer.split("\n", 1)
            request = json.loads(line)
            if request["command"] == "cancel":
                self.cancelled.append(request["payload"]["target_request_id"])
                self.respond(request["request_id"], {"accepted": True})
            elif request["command"] == "execute_engine_request":
                self.started.set()
                threading.Thread(target=self.complete_backtest, args=(request["request_id"],), daemon=True).start()
        return len(value)

    def flush(self):
        pass

    def respond(self, request_id, result):
        self.responses.put(json.dumps({"request_id": request_id, "status": "ok", "result": result}) + "\n")

    def complete_backtest(self, request_id):
        self.finish.wait()
        if self.returncode is None:
            self.respond(request_id, {"backtest": "completed"})

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = 0
        self.responses.put(None)

    def wait(self, timeout):
        return self.returncode

    kill = terminate


@pytest.mark.parametrize("operation", ["market_data_bundle_v3_replay", "market_price_reference", "plot_bundle", "perpetual_trade_report", "perpetual_benchmark_report"])
def test_view_timeout_cancels_only_its_request_while_backtest_completes(operation):
    process = ConcurrentService()
    client = EngineServiceClient(lambda: process, availability_check=lambda: True)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            backtest = pool.submit(client.request, "execute_engine_request", {}, request_id="backtest", timeout=None)
            assert process.started.wait(2)
            with pytest.raises(subprocess.TimeoutExpired):
                client.execute(operation, {}, timeout=1, request_id="result-view")
            process.finish.set()
            assert process.poll() is None, "the result-view timeout terminated the shared service"
            assert process.cancelled == ["result-view"]
            assert backtest.result(timeout=2) == {"backtest": "completed"}
            assert client.process is process
    finally:
        process.finish.set()
        client.close()


def test_stalled_backtest_still_terminates_the_service():
    process = ConcurrentService()
    client = EngineServiceClient(lambda: process, availability_check=lambda: True)
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            client.request("execute_engine_request", {}, request_id="stalled-backtest", timeout=None, idle_heartbeat_timeout=1)
        assert process.cancelled == ["stalled-backtest"]
        assert process.poll() is not None
        assert client.process is None
    finally:
        process.finish.set()
        client.close()

class ControlledService(ConcurrentService):
    def __init__(self):
        super().__init__()
        self.written = threading.Event()

    def write(self, value):
        result = super().write(value)
        self.written.set()
        return result


def test_old_reader_eof_preserves_new_generation_pending():
    old, new = ControlledService(), ControlledService()
    client = EngineServiceClient(lambda: new, availability_check=lambda: True)
    reader = threading.Thread(target=client._reader_loop, args=(old,))
    reader.start()
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.request, 'execute_engine_request', {}, request_id='new', timeout=2)
            assert new.written.wait(1)
            old.responses.put(None)
            reader.join(1)
            new.respond('new', {'generation': 'new'})
            assert future.result(timeout=1) == {'generation': 'new'}
    finally:
        old.responses.put(None)
        client.close()
        reader.join(1)


def test_invalid_old_reader_reaps_only_old_process():
    old, new = ControlledService(), ControlledService()
    client = EngineServiceClient(lambda: new, availability_check=lambda: True)
    reader = threading.Thread(target=client._reader_loop, args=(old,))
    reader.start()
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.request, 'execute_engine_request', {}, request_id='new', timeout=2)
            assert new.written.wait(1)
            old.responses.put('not-json\n')
            reader.join(1)
            assert old.poll() is not None
            assert new.poll() is None
            new.respond('new', {'generation': 'new'})
            assert future.result(timeout=1) == {'generation': 'new'}
    finally:
        old.responses.put(None)
        client.close()
        reader.join(1)


def test_readiness_eof_wakes_without_lifecycle_lock_wait():
    process = ControlledService()
    client = EngineServiceClient(lambda: process, availability_check=lambda: True, readiness_timeout=5)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(client.start)
        assert process.written.wait(1)
        process.responses.put(None)
        with pytest.raises(Exception) as error:
            future.result(timeout=1)
        assert getattr(error.value, 'code', None) == 'service_exited'


def test_readiness_timeout_reports_cargo_mode_and_observed_stderr():
    process = ControlledService()
    process.args = ["cargo", "run"]
    process.stderr = iter(["Compiling example\n"])
    client = EngineServiceClient(lambda: process, availability_check=lambda: True, readiness_timeout=1)
    with pytest.raises(subprocess.TimeoutExpired) as error:
        client.start()
    message = str(error.value)
    assert "mode=cargo" in message and "service_started=unknown" in message
    assert "elapsed=" in message and "Compiling example" in message


def test_old_finally_preserves_new_generation_active_id():
    old, new = ControlledService(), ControlledService()
    client = EngineServiceClient(lambda: old, availability_check=lambda: True)
    gate, release = threading.Event(), threading.Event()
    original_write = client._write
    def blocked_write(process, envelope, **kwargs):
        if process is old:
            gate.set()
            assert release.wait(2)
            raise RuntimeError('old write ended')
        return original_write(process, envelope, **kwargs)
    client._write = blocked_write
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(client.request, 'execute_engine_request', {}, request_id='same', timeout=2)
            assert gate.wait(1)
            with client._lifecycle_lock:
                client._process = new
                with client._pending_lock:
                    client._pending.pop('same')
                    client._active_worker_requests.discard('same')
            second = pool.submit(client.request, 'execute_engine_request', {}, request_id='same', timeout=2)
            assert new.written.wait(1)
            release.set()
            with pytest.raises(RuntimeError, match='old write ended'):
                first.result(timeout=1)
            with client._pending_lock:
                assert 'same' in client._active_worker_requests
            new.respond('same', {'generation': 'new'})
            # new was inserted directly, so start its real reader here.
            reader = threading.Thread(target=client._reader_loop, args=(new,))
            reader.start()
            assert second.result(timeout=1) == {'generation': 'new'}
    finally:
        release.set()
        old.finish.set()
        new.finish.set()
        old.terminate()
        client.close()
        if "reader" in locals():
            reader.join(1)


def test_old_request_timeout_does_not_close_new_generation():
    old, new = ControlledService(), ControlledService()
    client = EngineServiceClient(lambda: old, availability_check=lambda: True)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.request, 'execute_engine_request', {}, request_id='old-timeout', timeout=1)
            assert old.written.wait(1)
            with client._lifecycle_lock:
                client._process = new
            reader = threading.Thread(target=client._reader_loop, args=(new,), daemon=True)
            reader.start()
            with pytest.raises(subprocess.TimeoutExpired):
                future.result(timeout=3)
            assert new.poll() is None
            assert new.cancelled == []
    finally:
        old.terminate()
        client.close()


def test_old_timeout_does_not_restart_exited_generation():
    old, replacement = ControlledService(), ControlledService()
    factory_calls = []
    def factory():
        factory_calls.append(True)
        return old if len(factory_calls) == 1 else replacement
    client = EngineServiceClient(factory, availability_check=lambda: True)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(client.request, 'execute_engine_request', {}, request_id='old', timeout=1)
            assert old.written.wait(1)
            # Simulate process exit while deliberately withholding stdout EOF.
            old.returncode = 0
            with pytest.raises(subprocess.TimeoutExpired):
                future.result(timeout=3)
            assert len(factory_calls) == 1
            assert replacement.poll() is None
    finally:
        old.finish.set()
        old.responses.put(None)
        client.close()


def test_stdout_eof_reaps_live_service_and_allows_restart():
    first, replacement = ConcurrentService(), ConcurrentService()
    services = iter([first, replacement])
    client = EngineServiceClient(lambda: next(services), availability_check=lambda: True)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(client.request, "execute_engine_request", {}, request_id="lost", timeout=5)
            assert first.started.wait(2)
            first.responses.put(None)
            with pytest.raises(RuntimeError, match="exited"):
                pending.result(timeout=3)
            assert client.start() is replacement
            assert first.poll() is not None
    finally:
        first.finish.set()
        client.close()


def test_reader_reaps_child_that_closes_stdout_but_keeps_running():
    options = {"start_new_session": True} if os.name != "nt" else {}
    child = subprocess.Popen(
        [sys.executable, "-c", "import os,time; os.close(1); time.sleep(30)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, **options,
    )
    client = EngineServiceClient(lambda: child, availability_check=lambda: True)
    try:
        client.start()
        child.wait(timeout=10)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=5)
        client.close()
