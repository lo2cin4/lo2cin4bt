"""A timed-out result view must not terminate an unrelated live backtest."""

import json
import queue
import subprocess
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
