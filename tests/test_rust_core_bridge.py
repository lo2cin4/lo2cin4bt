import importlib
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd
import pytest


_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def test_mdb_replay_three_concurrent_readers_keep_two_slots(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    lock = threading.Lock()
    start = threading.Barrier(3)
    state = {"active": 0, "peak": 0, "calls": 0}

    def operation(op, payload, **kwargs):
        assert (
            op == "market_data_bundle_v3_replay"
            and kwargs["max_payload_bytes"] == 8 * 1024 * 1024
        )
        with lock:
            state["active"] += 1
            state["peak"] = max(state["peak"], state["active"])
            state["calls"] += 1
        try:
            time.sleep(0.04)
            return payload
        finally:
            with lock:
                state["active"] -= 1

    monkeypatch.setattr(bridge, "_run_engine_service_operation", operation)

    def read(i):
        start.wait()
        return bridge.run_market_data_bundle_v3_replay_via_cli({"i": i}, timeout=2)

    with ThreadPoolExecutor(max_workers=3) as pool:
        assert [
            f.result(timeout=3) for f in [pool.submit(read, i) for i in range(3)]
        ] == [{"i": i} for i in range(3)]
    assert state["peak"] <= 2 and state["calls"] == 3


def test_mdb_replay_exact_busy_retries_with_one_budget(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    clock = [0.0]
    calls = []
    monkeypatch.setattr(bridge.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        bridge.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )

    def operation(op, payload, **kwargs):
        calls.append(kwargs["timeout"])
        clock[0] += 0.02
        if len(calls) < 3:
            raise bridge.EngineServiceError(
                "resource_budget_exceeded",
                "MarketDataBundle v3 concurrency/scratch ceiling reached",
            )
        return {"verified": True}

    monkeypatch.setattr(bridge, "_run_engine_service_operation", operation)
    assert bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=1) == {
        "verified": True
    }
    assert len(calls) == 3 and calls[0] > calls[1] > calls[2] > 0
    calls.clear()
    clock[0] = 0
    with pytest.raises(subprocess.TimeoutExpired):
        bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=0.15)
    assert clock[0] <= 0.15 and len(calls) < 3


@pytest.mark.parametrize(
    "code,message",
    [
        (
            "resource_budget_exceeded",
            "Rust server aggregate in-flight payload ceiling reached",
        ),
        (
            "resource_budget_exceeded",
            "MarketDataBundle v3 concurrency/scratch ceiling reached extra",
        ),
        ("source_mismatch", "sealed hash differs"),
        ("cancelled", "request cancelled"),
        ("transport_error", "pipe closed"),
    ],
)
def test_mdb_replay_other_errors_are_not_retried(monkeypatch, code, message):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    error = bridge.EngineServiceError(code, message)
    calls = []

    def operation(*args, **kwargs):
        calls.append(1)
        raise error

    monkeypatch.setattr(bridge, "_run_engine_service_operation", operation)
    with pytest.raises(bridge.EngineServiceError) as caught:
        bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=1)
    assert caught.value is error and calls == [1]


def test_mdb_replay_gate_wait_is_bounded(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    calls = []
    monkeypatch.setattr(
        bridge, "_run_engine_service_operation", lambda *a, **k: calls.append(1)
    )
    gate = bridge._MDB_V3_REPLAY_GATE
    gate.acquire()
    gate.acquire()
    try:
        with pytest.raises(subprocess.TimeoutExpired):
            bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=0.02)
    finally:
        gate.release()
        gate.release()
    assert not calls


def test_mdb_replay_admitted_reader_keeps_full_native_budget(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    clock = [0.0]
    calls = []
    released = []

    class WaitingGate:
        def acquire(self, timeout):
            assert timeout == 30
            clock[0] += 18
            return True

        def release(self):
            released.append(True)

    monkeypatch.setattr(bridge, "_MDB_V3_REPLAY_GATE", WaitingGate())
    monkeypatch.setattr(bridge.time, "monotonic", lambda: clock[0])

    def operation(op, payload, **kwargs):
        calls.append(kwargs["timeout"])
        return {"verified": True}

    monkeypatch.setattr(bridge, "_run_engine_service_operation", operation)
    assert bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=30) == {
        "verified": True
    }
    assert calls == [pytest.approx(30)] and released == [True]


def test_mdb_replay_native_timeout_is_not_retried(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    error = subprocess.TimeoutExpired("native", 1)
    calls = []

    def operation(*args, **kwargs):
        calls.append(1)
        raise error

    monkeypatch.setattr(bridge, "_run_engine_service_operation", operation)
    with pytest.raises(subprocess.TimeoutExpired) as caught:
        bridge.run_market_data_bundle_v3_replay_via_cli({}, timeout=1)
    assert caught.value is error and calls == [1]


def test_rust_accounting_bridge_computes_rotation_turnover():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "checkpoints": [
            {
                "time": "2024-01-02",
                "returns": {},
                "target_weights": {"VOO": 1.0},
            },
            {
                "time": "2024-02-01",
                "returns": {"VOO": 0.10, "GLD": 0.0},
                "target_weights": {"GLD": 1.0},
            },
        ],
    }

    summary = bridge.run_accounting_via_cli(payload, timeout=60)

    assert summary["events"][0]["turnover"] == pytest.approx(1.0)
    assert summary["events"][1]["turnover"] == pytest.approx(2.0)
    assert summary["final_equity"] == pytest.approx(110.0)


def test_rust_bridge_uses_release_profile_by_default(tmp_path):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    binary = tmp_path / "missing_binary.exe"

    command = bridge._rust_bin_command(binary, "engine_service_cli")

    assert Path(command[0]).name.lower() in {"cargo", "cargo.exe", "cargo.cmd"}
    assert command[1:3] == ["run", "--quiet"]
    assert "--release" in command
    assert "--bin" in command


def test_rust_bridge_resolves_external_and_relative_cargo_targets(tmp_path):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    assert bridge._rust_target_root(str(tmp_path)) == tmp_path.resolve()
    assert (
        bridge._rust_target_root("cache-target")
        == (bridge.rust_core_crate_dir() / "cache-target").resolve()
    )


def test_rust_bridge_startup_timeout_env_is_fail_safe(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setenv("LO2CIN4BT_INVALID_TIMEOUT", "not-a-number")
    assert bridge._positive_int_env("LO2CIN4BT_INVALID_TIMEOUT", 600) == 600
    monkeypatch.setenv("LO2CIN4BT_INVALID_TIMEOUT", "0")
    assert bridge._positive_int_env("LO2CIN4BT_INVALID_TIMEOUT", 600) == 600
    monkeypatch.setenv("LO2CIN4BT_INVALID_TIMEOUT", "17")
    assert bridge._positive_int_env("LO2CIN4BT_INVALID_TIMEOUT", 600) == 17


def test_rust_coverage_probe_bridge_uses_existing_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    calls = []

    def fake_run(
        operation, payload, *, timeout, max_payload_bytes=None, progress_callback=None
    ):
        calls.append(
            (operation, payload, timeout, max_payload_bytes, progress_callback)
        )
        return {"schema_version": "runtime_coverage_facts.v1"}

    monkeypatch.setattr(bridge, "_run_engine_service_operation", fake_run)
    payload = {
        "engine_request": {},
        "market_data_bundle": {},
        "market_data_bundle_root": "sealed",
    }
    assert bridge.run_market_data_bundle_v3_coverage_probe_via_cli(
        payload, timeout=41
    ) == {"schema_version": "runtime_coverage_facts.v1"}
    assert calls == [
        (
            "market_data_bundle_v3_coverage_probe",
            payload,
            41,
            8 * 1024 * 1024,
            None,
        )
    ]


def test_rust_timeline_bridge_reuses_server_for_multiple_requests():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "checkpoints": [
            {
                "date": "2024-01-02",
                "phase": "open",
                "returns": {"AAA": 0.0},
                "actions": [
                    {
                        "action": "set_target_weights",
                        "target_weights": {"AAA": 1.0},
                        "reason": "enter",
                    }
                ],
            },
            {
                "date": "2024-01-02",
                "phase": "close",
                "returns": {"AAA": 0.05},
                "actions": [],
            },
        ],
    }

    first = bridge.run_timeline_accounting_via_cli(payload, timeout=60)
    second = bridge.run_timeline_accounting_via_cli(payload, timeout=60)

    assert first["final_equity"] == pytest.approx(105.0)
    assert second["final_equity"] == pytest.approx(first["final_equity"])


def test_rust_signal_timeline_bridge_reuses_server_for_multiple_requests():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "asset": "AAA",
        "dates": ["2024-01-02", "2024-01-03", "2024-01-04"],
        "open": [100.0, 110.0, 120.0],
        "close": [100.0, 115.0, 118.0],
        "entry_signal": [True, False, False],
        "exit_signal": [False, True, False],
        "target_weight": 1.0,
    }

    first = bridge.run_signal_timeline_via_cli(payload, timeout=60)
    second = bridge.run_signal_timeline_via_cli(payload, timeout=60)

    assert first["active_rebalances"] == 2
    assert first["final_equity"] == pytest.approx(second["final_equity"])


def test_rust_signal_timeline_batch_bridge_returns_summary_and_full_results():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    common = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "asset": "AAA",
        "dates": ["2024-01-02", "2024-01-03", "2024-01-04"],
        "open": [100.0, 110.0, 120.0],
        "close": [100.0, 115.0, 118.0],
    }
    first_payload = {
        **common,
        "entry_signal": [True, False, False],
        "exit_signal": [False, True, False],
        "target_weight": 1.0,
    }
    batch_payload = {
        **common,
        "candidates": [
            {
                "candidate_id": "signal_probe:parameter_matrix:entry_exit",
                "resolved_params": {"short_ma": "10"},
                "entry_signal": [True, False, False],
                "exit_signal": [False, True, False],
                "target_weight": 1.0,
            },
            {
                "candidate_id": "signal_probe:parameter_matrix:no_trade",
                "resolved_params": {"short_ma": "20"},
                "entry_signal": [False, False, False],
                "exit_signal": [False, False, False],
                "target_weight": 1.0,
            },
        ],
    }

    single = bridge.run_signal_timeline_via_cli(first_payload, timeout=60)
    batch = bridge.run_signal_timeline_batch_via_cli(batch_payload, timeout=60)
    full_batch = bridge.run_signal_timeline_batch_via_cli(
        {**batch_payload, "include_full_results": True},
        timeout=60,
    )

    assert batch["candidate_count"] == 2
    assert (
        batch["results"][0]["candidate_id"]
        == "signal_probe:parameter_matrix:entry_exit"
    )
    assert batch["results"][0]["resolved_params"] == {"short_ma": "10"}
    assert batch["results"][0]["final_equity"] == pytest.approx(single["final_equity"])
    assert "sharpe" in batch["results"][0]
    assert "cagr" in batch["results"][0]
    assert "max_drawdown" in batch["results"][0]
    assert (
        batch["results"][1]["candidate_id"] == "signal_probe:parameter_matrix:no_trade"
    )
    assert batch["results"][1]["final_equity"] == pytest.approx(100.0)
    assert full_batch["results"][0]["timeline"]["final_equity"] == pytest.approx(
        single["final_equity"]
    )
    assert len(full_batch["results"][0]["timeline"]["daily_events"]) == 3
    assert len(full_batch["results"][0]["timeline"]["events"]) == 6


def test_rust_reset_timer_batch_bridge_reuses_server_for_multiple_requests():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "assets": ["AAA"],
        "dates": ["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"],
        "open": {"AAA": [100.0, 101.0, 103.0, 104.0]},
        "close": {"AAA": [100.0, 102.0, 104.0, 105.0]},
        "baseline_weights": {},
        "event_weights": {"AAA": 1.0},
        "restore_weights": {},
        "entry_offset_bars": 0,
        "entry_phase": "open",
        "restore_phase": "close",
        "include_full_results": False,
        "candidates": [
            {
                "candidate_id": "signal_probe:single_backtest:fixed",
                "resolved_params": {"reset_days": "2"},
                "entry_signal": [True, False, False, False],
                "hold_bars": 2,
            }
        ],
    }

    first = bridge.run_reset_timer_batch_via_cli(payload, timeout=300)
    second = bridge.run_reset_timer_batch_via_cli(payload, timeout=300)

    assert first["candidate_count"] == 1
    assert first["results"][0]["candidate_id"] == "signal_probe:single_backtest:fixed"
    assert second["results"][0]["final_equity"] == pytest.approx(
        first["results"][0]["final_equity"]
    )


def test_rust_metrics_batch_bridge_returns_full_metric_rows():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "time_unit": 252,
        "risk_free_rate": 0.02,
        "backtest_ids": [
            "a:parameter_matrix:fixed",
            "b:parameter_matrix:fixed",
        ],
        "equity": [100.0, 110.0, 121.0, 100.0, 90.0, 99.0],
        "bah_equity": [100.0, 105.0, 110.0, 100.0, 95.0, 100.0],
        "session_labels": [
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
        ],
        "trade_actions": [0.0, 1.0, 4.0, 0.0, 1.0, 4.0],
        "trade_returns": [None, None, 0.10, None, None, -0.05],
        "position_size": [0.0, 1.0, 0.0, 0.0, 1.0, 0.0],
        "group_start": [0, 3],
        "group_end": [3, 6],
    }

    summary = bridge.run_metrics_batch_via_cli(payload, timeout=60)

    assert summary["row_count"] == 2
    assert summary["metrics"][0]["Backtest_id"] == "a:parameter_matrix:fixed"
    assert summary["metrics"][0]["Total_return"] == pytest.approx(0.21)
    assert summary["metrics"][0]["BAH_Total_return"] == pytest.approx(0.10)
    assert summary["metrics"][0]["Trade_count"] == pytest.approx(1.0)
    assert summary["metrics"][0]["Win_rate"] == pytest.approx(1.0)
    assert summary["metrics"][1]["Backtest_id"] == "b:parameter_matrix:fixed"
    assert summary["metrics"][1]["Total_return"] == pytest.approx(-0.01)
    assert summary["metrics"][1]["Trade_count"] == pytest.approx(1.0)


def test_calendar_same_session_bridge_uses_unified_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setattr(bridge, "rust_core_available", lambda: True)
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda operation, payload, *, timeout: {
            "route": "engine_service",
            "operation": operation,
            "payload": payload,
            "timeout": timeout,
        },
    )

    def _unexpected_subprocess(*args, **kwargs):
        raise AssertionError(
            "calendar same-session bridge should not fall back to subprocess CLI"
        )

    monkeypatch.setattr(bridge.subprocess, "run", _unexpected_subprocess)

    payload = {"candidates": []}
    summary = bridge.run_calendar_same_session_batch_via_cli(payload, timeout=17)

    assert summary["route"] == "engine_service"
    assert summary["operation"] == "calendar_same_session_batch"
    assert summary["payload"] == payload
    assert summary["timeout"] == 17


def test_rank_selection_bridge_uses_unified_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setattr(bridge, "rust_core_available", lambda: True)
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda operation, payload, *, timeout: {
            "route": "engine_service",
            "operation": operation,
            "payload": payload,
            "timeout": timeout,
        },
    )

    def _unexpected_subprocess(*args, **kwargs):
        raise AssertionError(
            "rank-selection bridge should not fall back to subprocess CLI"
        )

    monkeypatch.setattr(bridge.subprocess, "run", _unexpected_subprocess)

    payload = {"rows": 1, "cols": 1}
    summary = bridge.run_rank_selection_via_cli(payload, timeout=23)

    assert summary["route"] == "engine_service"
    assert summary["operation"] == "rank_selection"
    assert summary["payload"] == payload
    assert summary["timeout"] == 23


def test_engine_service_client_enforces_request_timeout():
    from runtime_transport import EngineServiceClient

    stopped = threading.Event()

    class _Input:
        def write(self, value):
            return len(value)

        def flush(self):
            return None

    class _Output:
        def __iter__(self):
            return self

        def __next__(self):
            stopped.wait()
            raise StopIteration

    class _Process:
        stdin = _Input()
        stdout = _Output()
        returncode = None

        def poll(self):
            return self.returncode

        def terminate(self):
            self.returncode = 0
            stopped.set()

        def wait(self, timeout):
            return self.returncode

        def kill(self):
            self.terminate()

    client = EngineServiceClient(lambda: _Process(), availability_check=lambda: True)

    with pytest.raises(subprocess.TimeoutExpired):
        client.execute("rank_selection", {}, timeout=1)
    assert client.process is None
    assert client._pending == {}  # noqa: SLF001 - lifecycle regression evidence.


def test_engine_service_client_rejects_oversized_json_before_pipe_write():
    from runtime_transport import EngineServiceClient, EngineServiceError

    writes: list[str] = []

    class _Input:
        def write(self, value):
            writes.append(value)
            return len(value)

        def flush(self):
            return None

    class _Process:
        stdin = _Input()

        @staticmethod
        def poll():
            return None

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    with pytest.raises(EngineServiceError) as error:
        client._write(  # noqa: SLF001 - transport boundary regression evidence.
            _Process(),
            {"payload": {"rows": ["x" * 128] * 20}},
            max_payload_bytes=256,
        )

    assert error.value.code == "request_payload_too_large"
    assert writes == []


def test_engine_service_startup_readiness_precedes_request_deadline_and_drains_stderr():
    import json
    import queue
    import time

    from runtime_transport import EngineServiceClient

    responses: queue.Queue[str | None] = queue.Queue()
    stderr_drained = threading.Event()
    operation_deadline_remaining: list[float] = []

    class _Input:
        def write(self, value):
            envelope = json.loads(value)
            if envelope["command"] == "health":
                threading.Timer(
                    1.1,
                    lambda: responses.put(
                        json.dumps(
                            {
                                "protocol_version": "engine_service.v1",
                                "request_id": envelope["request_id"],
                                "status": "ok",
                                "result": {"status": "ready"},
                            }
                        )
                    ),
                ).start()
            else:
                operation_deadline_remaining.append(
                    envelope["deadline_unix_ms"] / 1000 - time.time()
                )
                responses.put(
                    json.dumps(
                        {
                            "protocol_version": "engine_service.v1",
                            "request_id": envelope["request_id"],
                            "status": "ok",
                            "result": {"ready": True},
                        }
                    )
                )
            return len(value)

        def flush(self):
            return None

    class _Output:
        def __iter__(self):
            return self

        def __next__(self):
            value = responses.get()
            if value is None:
                raise StopIteration
            return value

    class _ErrorOutput:
        def __iter__(self):
            yield "cargo compiling\n"
            yield "engine ready\n"
            stderr_drained.set()

    class _Process:
        stdin = _Input()
        stdout = _Output()
        stderr = _ErrorOutput()
        returncode = None

        def poll(self):
            return self.returncode

        def terminate(self):
            self.returncode = 0
            responses.put(None)

        def wait(self, timeout):
            return self.returncode

        def kill(self):
            self.terminate()

    client = EngineServiceClient(
        lambda: _Process(),
        availability_check=lambda: True,
        readiness_timeout=3,
    )

    assert client.execute("rank_selection", {}, timeout=1) == {"ready": True}
    assert operation_deadline_remaining[0] > 0.8
    assert stderr_drained.wait(timeout=1)
    assert client.recent_stderr == ("cargo compiling", "engine ready")
    client.close()


def test_engine_service_client_kills_owned_windows_process_tree(monkeypatch):
    if os.name != "nt":
        pytest.skip("Windows process-tree contract")
    from runtime_transport import EngineServiceClient

    calls: list[list[str]] = []

    class _Process:
        pid = 4321
        returncode = None

        def poll(self):
            return self.returncode

        def wait(self, timeout):
            self.returncode = 0
            return 0

    def fake_run(command, **kwargs):
        calls.append(command)
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(subprocess, "run", fake_run)
    EngineServiceClient._terminate_process(_Process())
    assert calls == [["taskkill", "/PID", "4321", "/T", "/F"]]


def test_rust_engine_spawn_uses_owned_process_group(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    captured: dict = {}

    class _Process:
        pass

    monkeypatch.setattr(
        bridge, "_rust_bin_command", lambda *args, **kwargs: ["engine_service_cli"]
    )
    monkeypatch.setattr(
        bridge.subprocess,
        "Popen",
        lambda command, **kwargs: captured.update(command=command, kwargs=kwargs)
        or _Process(),
    )
    bridge._spawn_engine_service_process()
    if os.name == "nt":
        assert (
            captured["kwargs"]["creationflags"] == subprocess.CREATE_NEW_PROCESS_GROUP
        )
    else:
        assert captured["kwargs"]["start_new_session"] is True


def test_engine_service_client_tracks_large_validate_as_cancelable_worker():
    from concurrent.futures import ThreadPoolExecutor
    import json
    import queue

    from runtime_transport import EngineServiceClient, EngineServiceError

    responses: queue.Queue[str | None] = queue.Queue()
    validate_accepted = threading.Event()
    holder: dict[str, EngineServiceClient] = {}

    class _Input:
        def write(self, value):
            envelope = json.loads(value)
            request_id = envelope["request_id"]
            if envelope["command"] == "validate_engine_request":
                assert request_id in holder["client"]._active_worker_requests
                responses.put(
                    json.dumps(
                        {
                            "protocol_version": "engine_service.v1",
                            "request_id": request_id,
                            "status": "progress",
                            "operation": None,
                            "result": {"stage": "accepted"},
                        }
                    )
                )
                validate_accepted.set()
            elif envelope["command"] == "cancel":
                target = envelope["payload"]["target_request_id"]
                responses.put(
                    json.dumps(
                        {
                            "protocol_version": "engine_service.v1",
                            "request_id": target,
                            "status": "error",
                            "operation": None,
                            "error": {
                                "code": "canceled",
                                "message": "request canceled by control command",
                                "retryable": False,
                            },
                        }
                    )
                )
                responses.put(
                    json.dumps(
                        {
                            "protocol_version": "engine_service.v1",
                            "request_id": request_id,
                            "status": "ok",
                            "operation": None,
                            "result": {"accepted": True, "target_request_id": target},
                        }
                    )
                )
            return len(value)

        def flush(self):
            return None

    class _Output:
        def __iter__(self):
            return self

        def __next__(self):
            value = responses.get()
            if value is None:
                raise StopIteration
            return value

    class _Process:
        stdin = _Input()
        stdout = _Output()
        returncode = None

        def poll(self):
            return self.returncode

        def terminate(self):
            self.returncode = 0
            responses.put(None)

        def wait(self, timeout):
            return self.returncode

        def kill(self):
            self.terminate()

    client = EngineServiceClient(lambda: _Process(), availability_check=lambda: True)
    holder["client"] = client
    progress: list[dict] = []
    request_id = "large-validate-worker"
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            client.request,
            "validate_engine_request",
            {"blob": "x" * (1024 * 1024)},
            timeout=10,
            request_id=request_id,
            progress_callback=progress.append,
        )
        assert validate_accepted.wait(timeout=5)
        assert client.cancel_all(timeout=5) == [request_id]
        with pytest.raises(EngineServiceError) as exc_info:
            future.result(timeout=5)
    assert exc_info.value.code == "canceled"
    assert progress == [{"stage": "accepted"}]
    assert client._active_worker_requests == set()
    client.close()


def test_engine_service_emits_progress_and_recovers_after_process_exit():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    client = bridge._ENGINE_SERVICE_CLIENT
    client.close()
    payload = {
        "rows": 1,
        "cols": 3,
        "eligible": [True, True, True],
        "score": [2.0, 3.0, 1.0],
        "ascending": False,
        "top_n": 2,
        "position_limit": 0.4,
    }
    progress: list[dict] = []

    first = client.execute(
        "rank_selection",
        payload,
        timeout=30,
        progress_callback=progress.append,
    )
    first_process = client.process
    assert first_process is not None
    first_process.terminate()
    first_process.wait(timeout=5)

    second = client.execute("rank_selection", payload, timeout=30)
    second_process = client.process

    assert progress == [{"stage": "accepted"}]
    assert first["selected_indices"] == [[1, 0]]
    assert second == first
    assert second_process is not None
    assert second_process is not first_process


def test_engine_service_multiplexes_concurrent_requests_by_request_id():
    from concurrent.futures import ThreadPoolExecutor

    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    client = bridge._ENGINE_SERVICE_CLIENT
    payloads = [
        {
            "rows": 1,
            "cols": 3,
            "eligible": [True, True, True],
            "score": [float(index), 2.0, 1.0],
            "ascending": False,
            "top_n": 1,
            "position_limit": 1.0,
        }
        for index in range(1, 9)
    ]

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(
            pool.map(
                lambda row: client.execute("rank_selection", row, timeout=30),
                payloads,
            )
        )

    assert len(results) == 8
    assert all(result["rows"] == 1 for result in results)
    assert client.process is not None


def test_engine_service_accepts_cancel_while_request_is_running():
    from concurrent.futures import ThreadPoolExecutor

    from runtime_transport import EngineServiceError

    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    client = bridge._ENGINE_SERVICE_CLIENT
    rows = 2_000
    cols = 1_000
    accepted = threading.Event()
    payload = {
        "rows": rows,
        "cols": cols,
        "eligible": [True] * (rows * cols),
        "score": [float(index) for index in range(cols)] * rows,
        "ascending": False,
        "top_n": 10,
        "position_limit": 0.1,
    }
    request_id = "cancel-running-rank-selection"
    request_timeout = 30

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(
            client.execute,
            "rank_selection",
            payload,
            timeout=request_timeout,
            request_id=request_id,
            progress_callback=lambda row: accepted.set(),
        )
        # Admission includes sending and parsing two million input cells. This
        # tests cancellation after acceptance, not a 10-second admission SLA.
        assert accepted.wait(timeout=request_timeout)
        cancel_result = client.request(
            "cancel",
            {"target_request_id": request_id},
            timeout=5,
        )
        with pytest.raises(EngineServiceError) as exc_info:
            future.result(timeout=request_timeout)

    assert cancel_result["accepted"] is True
    assert cancel_result["target_request_id"] == request_id
    assert exc_info.value.code == "canceled"


def test_daily_rank_accounting_bridge_uses_unified_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setattr(bridge, "rust_core_available", lambda: True)
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda operation, payload, *, timeout: {
            "route": "engine_service",
            "operation": operation,
            "payload": payload,
            "timeout": timeout,
        },
    )

    def _unexpected_subprocess(*args, **kwargs):
        raise AssertionError(
            "daily-rank accounting bridge should not fall back to subprocess CLI"
        )

    monkeypatch.setattr(bridge.subprocess, "run", _unexpected_subprocess)

    payload = {"dates": []}
    summary = bridge.run_daily_rank_accounting_via_cli(payload, timeout=29)

    assert summary["route"] == "engine_service"
    assert summary["operation"] == "daily_rank_accounting"
    assert summary["payload"] == payload
    assert summary["timeout"] == 29


def test_calendar_overlay_batch_bridge_uses_unified_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setattr(bridge, "rust_core_available", lambda: True)
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda operation, payload, *, timeout: {
            "route": "engine_service",
            "operation": operation,
            "payload": payload,
            "timeout": timeout,
        },
    )

    def _unexpected_subprocess(*args, **kwargs):
        raise AssertionError(
            "calendar-overlay batch bridge should not fall back to subprocess CLI"
        )

    monkeypatch.setattr(bridge.subprocess, "run", _unexpected_subprocess)

    payload = {"candidates": []}
    summary = bridge.run_calendar_overlay_batch_via_cli(payload, timeout=31)

    assert summary["route"] == "engine_service"
    assert summary["operation"] == "calendar_overlay_batch"
    assert summary["payload"] == payload
    assert summary["timeout"] == 31


def test_daily_rank_batch_bridge_uses_unified_engine_service(monkeypatch):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")

    monkeypatch.setattr(bridge, "rust_core_available", lambda: True)
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda operation, payload, *, timeout: {
            "route": "engine_service",
            "operation": operation,
            "payload": payload,
            "timeout": timeout,
        },
    )

    def _unexpected_subprocess(*args, **kwargs):
        raise AssertionError(
            "daily-rank batch bridge should not fall back to subprocess CLI"
        )

    monkeypatch.setattr(bridge.subprocess, "run", _unexpected_subprocess)

    payload = {"candidates": []}
    summary = bridge.run_daily_rank_batch_via_cli(payload, timeout=37)

    assert summary["route"] == "engine_service"
    assert summary["operation"] == "daily_rank_batch"
    assert summary["payload"] == payload
    assert summary["timeout"] == 37


def test_rust_metrics_trade_stats_only_use_closed_trade_returns():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "time_unit": 252,
        "risk_free_rate": 0.0,
        "backtest_ids": ["a:single_backtest:fixed"],
        "equity": [100.0, 100.0, 110.0, 110.0, 99.0],
        "bah_equity": [100.0, 100.0, 100.0, 100.0, 100.0],
        "session_labels": [
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
        ],
        "trade_actions": [0.0, 1.0, 4.0, 1.0, 4.0],
        "trade_returns": [None, 9.99, 0.10, -9.99, -0.10],
        "position_size": [0.0, 1.0, 0.0, 1.0, 0.0],
        "group_start": [0],
        "group_end": [5],
    }

    summary = bridge.run_metrics_batch_via_cli(payload, timeout=60)
    metrics = summary["metrics"][0]

    assert metrics["Trade_count"] == pytest.approx(2.0)
    assert metrics["Win_rate"] == pytest.approx(0.5)
    assert metrics["Profit_factor"] == pytest.approx(1.0)
    assert metrics["Avg_trade_return"] == pytest.approx(0.0)
    assert metrics["Max_consecutive_losses"] == pytest.approx(1.0)


def test_rust_metrics_parquet_bridge_reuses_server_for_multiple_requests(tmp_path):
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    frame = pd.DataFrame(
        {
            "Time": pd.to_datetime(
                [
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                    "2024-01-01",
                    "2024-01-02",
                    "2024-01-03",
                ]
            ),
            "Backtest_id": [
                "a:parameter_matrix:fixed",
                "a:parameter_matrix:fixed",
                "a:parameter_matrix:fixed",
                "b:parameter_matrix:fixed",
                "b:parameter_matrix:fixed",
                "b:parameter_matrix:fixed",
            ],
            "Session_label": [
                "2024-01-01",
                "2024-01-02",
                "2024-01-03",
                "2024-01-01",
                "2024-01-02",
                "2024-01-03",
            ],
            "Equity_value": [100.0, 110.0, 121.0, 100.0, 95.0, 100.0],
            "Close": [100.0, 110.0, 121.0, 100.0, 95.0, 100.0],
            "Trade_action": [0.0, 1.0, 4.0, 0.0, 1.0, 4.0],
            "Trade_return": [None, None, 0.10, None, None, -0.05],
            "Position_size": [0.0, 1.0, 0.0, 0.0, 1.0, 0.0],
        }
    )
    parquet_path = tmp_path / "metrics.parquet"
    frame.to_parquet(parquet_path, index=False)
    payload = {
        "parquet_path": str(parquet_path),
        "time_unit": 252,
        "risk_free_rate": 0.02,
        "time_contract": {
            "schema_version": "metrics_time_contract.v1",
            "event_time": "Time",
            "session_label": "Session_label",
            "available_at": "bar_close",
            "timezone": "UTC",
            "calendar": "XNYS",
            "grain": "session",
            "join_key": "session_label",
            "projection": "last_accepted_equity_per_session",
            "periods_per_year": 252,
        },
    }

    first = bridge.run_metrics_parquet_via_cli(payload, timeout=300)
    second = bridge.run_metrics_parquet_via_cli(payload, timeout=300)

    assert first["row_count"] == 2
    assert second["row_count"] == first["row_count"]
    assert second["metrics"][0]["Backtest_id"] == first["metrics"][0]["Backtest_id"]


def test_rust_calendar_same_session_batch_bridge_returns_full_results():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "asset": "AAA",
        "dates": ["2024-01-01", "2024-01-02", "2024-01-08"],
        "open": [100.0, 110.0, 120.0],
        "close": [105.0, 111.0, 132.0],
        "include_full_results": True,
        "candidates": [
            {
                "candidate_id": "calendar_probe:parameter_matrix:first_monday",
                "resolved_params": {"month_week": "1", "weekday": "monday"},
                "ordinal": 1,
                "weekday": "monday",
                "target_weight": 1.0,
            },
            {
                "candidate_id": "calendar_probe:parameter_matrix:second_monday",
                "resolved_params": {"month_week": "2", "weekday": "monday"},
                "ordinal": 2,
                "weekday": "monday",
                "target_weight": 1.0,
            },
        ],
    }

    summary = bridge.run_calendar_same_session_batch_via_cli(payload, timeout=60)

    assert summary["candidate_count"] == 2
    assert (
        summary["results"][0]["candidate_id"]
        == "calendar_probe:parameter_matrix:first_monday"
    )
    assert summary["results"][0]["final_equity"] == pytest.approx(105.0)
    assert summary["results"][0]["timeline"]["active_rebalances"] == 2
    assert (
        summary["results"][1]["candidate_id"]
        == "calendar_probe:parameter_matrix:second_monday"
    )
    assert summary["results"][1]["final_equity"] == pytest.approx(110.0)


def test_rust_rank_selection_bridge_matches_daily_rank_rules():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "rows": 2,
        "cols": 3,
        "eligible": [True, True, True, True, False, True],
        "score": [2.0, 3.0, 3.0, 1.0, 99.0, 4.0],
        "ascending": False,
        "top_n": 2,
        "position_limit": 0.4,
    }

    summary = bridge.run_rank_selection_via_cli(payload, timeout=60)

    assert summary["rows"] == 2
    assert summary["cols"] == 3
    assert summary["ranked_indices"][0] == [2, 1, 0]
    assert summary["selected_indices"][0] == [2, 1]
    assert summary["target_weights"][:3] == pytest.approx([0.0, 0.4, 0.4])
    assert summary["ranked_indices"][1] == [2, 0]
    assert summary["selected_indices"][1] == [2, 0]
    assert summary["target_weights"][3:] == pytest.approx([0.4, 0.0, 0.4])


def test_rust_daily_rank_accounting_bridge_returns_equity_events():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "config": {
            "starting_equity": 100.0,
            "cost_rate": 0.0,
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
        "dates": ["2024-01-01", "2024-01-02"],
        "symbols": ["AAA", "BBB", "CCC"],
        "close": [100.0, 90.0, 80.0, 110.0, 95.0, 70.0],
        "eligible": [True, True, True, True, True, True],
        "score": [100.0, 90.0, 80.0, 110.0, 95.0, 70.0],
        "ascending": False,
        "top_n": 2,
        "position_limit": 0.4,
    }

    summary = bridge.run_daily_rank_accounting_via_cli(payload, timeout=60)

    assert summary["days"] == 2
    assert summary["events"][0]["selected_indices"] == [0, 1]
    assert summary["events"][0]["target_weights"] == pytest.approx([0.4, 0.4, 0.0])
    assert summary["events"][0]["cash_weight"] == pytest.approx(0.2)
    assert summary["final_equity"] > 100.0


def test_rust_plot_bundle_bridge_preserves_multiple_series_and_provenance():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    payload = {
        "run_id": "run-plot",
        "chart_type": "asset_curve_compare",
        "title": "Equity",
        "series": [
            {
                "series_id": "candidate-a",
                "label": "Candidate A",
                "x": ["2024-01-01", "2024-01-02"],
                "y": [100.0, 101.0],
            },
            {
                "series_id": "candidate-b",
                "label": "Candidate B",
                "x": ["2024-01-01", "2024-01-02"],
                "y": [100.0, 99.0],
            },
        ],
        "x_axis": "time",
        "y_axis": "equity",
        "source_hashes": ["a" * 64],
        "artifact_source_refs": ["canonical.json", "metrics.parquet"],
        "generated_at": "2026-07-11T00:00:00Z",
    }

    result = bridge.run_plot_bundle_via_cli(payload, timeout=60)

    assert result["schema_version"] == "plot_bundle.v1"
    assert [item["series_id"] for item in result["series"]] == [
        "candidate-a",
        "candidate-b",
    ]
    assert result["series"][1]["y"] == [100.0, 99.0]
    assert result["source_hashes"] == ["a" * 64]


def test_rust_backtest_detail_bridge_pairs_trade_and_preserves_equity():
    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    result = bridge.run_backtest_detail_bundle_via_cli(
        {
            "run_id": "run-detail",
            "backtest_id": "candidate-a:single_backtest:fixed",
            "label": "Candidate A",
            "asset": "AAA",
            "time": ["2024-01-01", "2024-01-02"],
            "session_labels": ["2024-01-01", "2024-01-02"],
            "open": [100.0, 110.0],
            "high": [101.0, 112.0],
            "low": [99.0, 109.0],
            "close": [100.0, 111.0],
            "equity": [100.0, 111.0],
            "benchmark_equity": [100.0, 110.0],
            "trade_action": [1, 4],
            "metrics_matrix": {"Sharpe": 1.5},
            "source_hashes": ["a" * 64],
            "artifact_source_refs": ["canonical.json"],
            "generated_at": "2026-07-11T00:00:00Z",
        },
        timeout=60,
    )

    assert result["schema_version"] == "backtest_detail_bundle.v3"
    assert result["equity_series"][1]["value"] == 111.0
    assert result["trade_rows"][0]["trade_return"] == pytest.approx(0.11)


@pytest.mark.parametrize("row_count", [2_000, 180_000])
def test_engine_service_client_batches_small_json_tokens_without_changing_wire(
    monkeypatch, row_count
):
    import json
    import io
    import tempfile
    from runtime_transport import EngineServiceClient

    original_spool = tempfile.SpooledTemporaryFile
    spool_writes = []
    rolled = []

    class RecordingSpool:
        def __init__(self, *args, **kwargs):
            self.file = original_spool(*args, **kwargs)

        def write(self, value):
            spool_writes.append(len(value))
            return self.file.write(value)

        def close(self):
            rolled.append(self.file._rolled)
            self.file.close()

        def __getattr__(self, name):
            return getattr(self.file, name)

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", RecordingSpool)
    pipe = io.StringIO()

    class Process:
        stdin = pipe

        @staticmethod
        def poll():
            return None

    envelope = {
        "operation": "market_price_reference",
        "rows": ["\u6e2c\u8a66\U0001f642abc" * 4] * row_count,
    }
    client = EngineServiceClient(lambda: None, availability_check=lambda: True)
    client._write(Process(), envelope)
    expected = json.dumps(envelope, ensure_ascii=False, separators=(",", ":")) + "\n"
    assert pipe.getvalue() == expected
    assert json.loads(pipe.getvalue()) == envelope
    assert rolled == [len(expected.encode("utf-8")) - 1 > 8 * 1024 * 1024]
    # A bounded number of spool writes must replace one write per JSON token.
    assert len(spool_writes) < row_count // 10


def test_default_cargo_target_matches_app_and_bridge_without_build(monkeypatch):
    import tomllib
    from app.runtime_environment import configure_app_cargo_target
    bridge = importlib.import_module('runtime_transport.rust_core_bridge')
    monkeypatch.delenv('CARGO_TARGET_DIR', raising=False)
    expected = (_REPO_ROOT.parent / '.cache' / 'rust-target').resolve()
    assert bridge._rust_target_root() == expected
    config = tomllib.loads((_REPO_ROOT / '.cargo/config.toml').read_text(encoding='utf8'))
    assert (_REPO_ROOT / config['build']['target-dir']).resolve() == expected
    configure_app_cargo_target(_REPO_ROOT)
    assert Path(os.environ['CARGO_TARGET_DIR']).resolve() == expected
    monkeypatch.setenv('CARGO_TARGET_DIR', 'custom-target')
    assert bridge._rust_target_root() == (bridge.rust_core_crate_dir() / 'custom-target').resolve()
    configure_app_cargo_target(_REPO_ROOT)
    assert os.environ['CARGO_TARGET_DIR'] == 'custom-target'


def _freshness_fixture(tmp_path, monkeypatch):
    bridge = importlib.import_module('runtime_transport.rust_core_bridge')
    crate = tmp_path / 'crate'
    vendor = crate / 'vendor' / 'patch-dynamic-name'
    (crate / 'src').mkdir(parents=True)
    (vendor / 'src').mkdir(parents=True)
    manifest = crate / 'Cargo.toml'
    manifest.write_text('[package]\nname="example"\nversion="0.1.0"\n[patch.crates-io]\nfoo={path="vendor/patch-dynamic-name"}\n', encoding='utf-8')
    lock = crate / 'Cargo.lock'
    lock.write_text('version = 3\n', encoding='utf-8')
    source = crate / 'src' / 'lib.rs'
    source.write_text('pub fn x() {}\n', encoding='utf-8')
    vendor_manifest = vendor / 'Cargo.toml'
    vendor_manifest.write_text('[package]\nname="foo"\nversion="0.1.0"\nbuild=false\n', encoding='utf-8')
    vendor_source = vendor / 'src' / 'lib.rs'
    vendor_source.write_text('pub fn v() {}\n', encoding='utf-8')
    binary = tmp_path / 'engine_service_cli.exe'
    binary.write_text('old binary', encoding='utf-8')
    for path in (manifest, lock, source, vendor_manifest, vendor_source):
        os.utime(path, (1000000000, 1000000000))
    os.utime(binary, (1000000100, 1000000100))
    monkeypatch.setattr(bridge, '_CRATE_DIR', crate)
    monkeypatch.setattr(bridge.shutil, 'which', lambda _: 'cargo')
    return bridge, binary, lock, vendor_manifest, vendor_source, vendor


@pytest.mark.parametrize('target', ['lock', 'manifest', 'source', 'missing_source', 'unreadable_source', 'missing_build'])
def test_freshness_detects_lockfile_and_vendor_changes(tmp_path, monkeypatch, target):
    bridge, binary, lock, vendor_manifest, vendor_source, _ = _freshness_fixture(tmp_path, monkeypatch)
    assert bridge._rust_bin_command(binary, 'engine_service_cli')[0] == str(binary)
    path = {'lock': lock, 'manifest': vendor_manifest, 'source': vendor_source, 'missing_source': vendor_source, 'unreadable_source': vendor_source, 'missing_build': vendor_manifest}[target]
    if target == 'missing_source':
        path.unlink()
    elif target == 'missing_build':
        path.write_text('[package]\nname="foo"\nversion="0.1.0"\nbuild=true\n', encoding='utf-8')
        os.utime(path, (1000000000, 1000000000))
    elif target == 'unreadable_source':
        original_open = Path.open
        def guarded_open(self, *args, **kwargs):
            if self == path:
                raise PermissionError('fixture denied')
            return original_open(self, *args, **kwargs)
        monkeypatch.setattr(Path, 'open', guarded_open)
    else:
        path.write_text(path.read_text(encoding='utf-8') + ('\n// changed' if path.suffix == '.rs' else '\n# changed'), encoding='utf-8')
        os.utime(path, (1000000200, 1000000200))
    assert bridge._rust_bin_command(binary, 'engine_service_cli')[0] == 'cargo'


def test_freshness_ignores_unrelated_file(tmp_path, monkeypatch):
    bridge, binary, _, _, _, vendor = _freshness_fixture(tmp_path, monkeypatch)
    assert bridge._rust_bin_command(binary, 'engine_service_cli')[0] == str(binary)
    unrelated = vendor / 'README.md'
    unrelated.write_text('unrelated docs', encoding='utf-8')
    os.utime(unrelated, (1000000200, 1000000200))
    assert bridge._rust_bin_command(binary, 'engine_service_cli')[0] == str(binary)
