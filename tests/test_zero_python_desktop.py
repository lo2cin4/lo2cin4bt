"""Exercise the Windows release workbench with just its Rust binaries and frontend."""

import json
import shutil
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event
from urllib.parse import quote, urlencode
from uuid import uuid4

import psutil
import pytest

from tests.support.bounded_historical_candidate_fixture import _fixture_config, _write_csv_inputs
from tests.test_composition_benchmark_import import retained_certificate
from tests.test_live_desktop_workflows import APP, COMMAND, COMPOSITIONS, METRICS, WFA, finish_batch, request, run_ids
from tests.test_rust_gateway_parity import (
    COPILOT_CONFIG,
    HEALTH,
    REPO_ROOT,
    WINDOWS_TARGET,
    _committed_composition_source,
    _ephemeral_ports,
    _python_children,
    _request,
    _start_gateway,
)


def write_configs(root):
    runs = root / "workspace/runs"
    wfa = root / "workspace/wfa"
    datasets = root / "workspace/datasets"
    for directory in (runs, wfa, datasets):
        directory.mkdir(parents=True)
    fields, dates = _write_csv_inputs(datasets, periods=85)
    config, matrix = _fixture_config(runs, fields, dates, filename="matrix.json")
    config["parameter_domains"] = {"short_ma": {"type": "set", "values": [2, 5]}}
    config["combo_limits"] = {}
    config["computed_fields"][1]["period"] = 9
    matrix.write_text(json.dumps(config), encoding="utf-8")

    single = runs / "single.json"
    config["metadata"]["strategy_id"] = "standalone_sma"
    config["platform"].update(workflow_id="single_backtest", run_type="test")
    config["parameter_domains"] = {}
    config["computed_fields"][0]["period"] = 2
    single.write_text(json.dumps(config), encoding="utf-8")

    wrapper = wfa / "rolling-grid.json"
    wrapper.write_text(json.dumps({
        "schema_version": "wfa_run",
        "strategy_run_path": matrix.relative_to(root).as_posix(),
        "platform": {"workflow_id": "walk_forward_analysis", "display_label": "CSV rolling grid"},
        "optimizer": {"type": "grid", "objectives": ["total_return"]},
        "windowing": {"mode": "rolling", "size_mode": "fixed", "train_size": 45, "test_size": 20},
    }), encoding="utf-8")
    return single, matrix, wrapper


@pytest.mark.skipif(sys.platform != "win32", reason="Windows detached release executable")
def test_standalone_release_workflows_without_venv(tmp_path, monkeypatch):
    cache = REPO_ROOT.parent / ".cache"
    desktop = cache / "tauri-target" / WINDOWS_TARGET / "release/lo2cin4bt-desktop.exe"
    engine = cache / "rust-target/release/engine_service_cli.exe"
    dist = REPO_ROOT / "plotter/web/dist"
    assert desktop.is_file() and engine.is_file() and (dist / "index.html").is_file()

    root = tmp_path / "standalone"
    root.mkdir()
    local_desktop = root / desktop.name
    shutil.copy2(desktop, local_desktop)
    shutil.copy2(engine, root)
    shutil.copytree(dist, root / "plotter/web/dist")
    single, matrix, wrapper = write_configs(root)
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    assert not (root / ".venv").exists() and not (root / "main.py").exists()

    with _start_gateway(_ephemeral_ports(), tmp_path / "logs", repo_root=root,
                        detached=True, binary=local_desktop) as gateway:
        port = gateway.port
        cold = json.loads(gateway.health_body)
        assert gateway.health_status == 200 and cold["python_worker_ready"] is False
        assert gateway.boot_seconds < 1, gateway.boot_seconds
        process = psutil.Process(gateway.pid)
        print(f"Standalone cold boot: {gateway.boot_seconds:.3f}s, desktop RSS={process.memory_info().rss} bytes")

        stop = Event()

        def check_no_python():
            assert not _python_children(gateway.pid)
            assert not (root / ".venv").exists() and not (root / "main.py").exists()
            assert request(port, HEALTH, log=False) == cold

        def monitor_processes():
            samples = 0
            while not stop.is_set():
                assert not _python_children(gateway.pid)
                status, _, body = _request(port, HEALTH, timeout=1)
                assert status == 200 and json.loads(body) == cold
                samples += 1
                stop.wait(0.025)
            return samples

        def finish(endpoint, payload, *, headers=None):
            started = time.monotonic()
            batch = request(port, endpoint, payload=payload, native=True, headers=headers)
            run = finish_batch(port, batch, started)
            check_no_python()
            return run

        with ThreadPoolExecutor(max_workers=1) as pool:
            monitor = pool.submit(monitor_processes)
            try:
                check_no_python()
                assert request(port, "/") == (dist / "index.html").read_bytes()
                assert request(port, f"{APP}/live-status", native=True)["active_batches"] == []
                assert request(port, COMMAND, native=True)["successful_runs"] == []
                configs = request(port, f"{APP}/run-center/configs")
                assert len(configs["autorunner"]) == 2 and len(configs["wfa"]) == 1
                assert request(port, COPILOT_CONFIG)["has_api_key"] is False

                sources = []
                for config, count in ((single, 1), (matrix, 2)):
                    run = finish(f"{APP}/batches", {"module": "autorunner", "config_paths": [str(config)]})
                    rows = request(port, METRICS, native=True)
                    assert next(row for row in rows if row["run_id"] == run)["candidate_count"] == count
                    assert run in run_ids(request(port, COMMAND, native=True)["successful_runs"])
                    source = f"{COMPOSITIONS}/sources/{run}"
                    candidates = request(port, source + "/candidates", native=True)["rows"]
                    assert len(candidates) == count
                    candidate = candidates[0]["candidate_id"]
                    params = urlencode({"candidate_ids": candidate})
                    assert request(port, f"{APP}/metrics/{run}/overview", native=True)
                    assert request(port, f"{APP}/metrics/{run}/series?{params}", native=True)
                    if count == 1:
                        single_run, single_candidate = run, candidate
                        detail = f"{APP}/backtests/{run}/{quote(candidate, safe='')}"
                        assert request(port, detail, native=True)
                    else:
                        assert len(request(port, f"{APP}/metrics/{run}/parameter-matrix", native=True)["rows"]) == 2
                    registry = request(port, f"{APP}/ai-readable/{run}", native=True)["run_registry"]
                    sources.append(_committed_composition_source(root, run, candidate, registry))

                wfa_run = finish(f"{APP}/batches", {"module": "wfa", "config_paths": [str(wrapper)]})
                assert wfa_run in run_ids(request(port, WFA, native=True))
                dashboard = request(port, f"{APP}/wfa/{wfa_run}/dashboard", native=True)
                assert len(dashboard["rows"]) == 2
                assert dashboard["stitched_oos"]["total_return"]["equity_curve"]

                job = {
                    "schema_version": "strategy_composition_job.v1",
                    "name": "Standalone equal-weight SMA",
                    "sources": sources,
                    "config": {
                        "schema_version": "strategy_composition.v1", "mode": "initial_only",
                        "rebalance_schedule": None, "rebalance_fee_bps": 0, "risk_free_rate_annual": 0.04,
                        "rolling_window": 5, "rolling_pairs": [[0, 1]],
                        "valuation_mode": "unconverted_return_index",
                    },
                }
                composition_run = finish(COMPOSITIONS, job, headers={"Idempotency-Key": uuid4().hex})
                composition = f"{COMPOSITIONS}/{composition_run}"
                overview = request(port, composition, native=True)
                assert overview["weights_bps"] == [5000, 5000]
                selection = request(port, f"{COMPOSITIONS}/analysis/sources/{composition_run}/selection", native=True)
                analysis = {
                    "schema_version": "strategy_composition_job.v2",
                    "name": "Standalone saved composition analysis",
                    "execution_mode": "analyze_saved",
                    "saved_composition_identity": selection["saved_composition_identity"],
                    "analysis_window": selection["available_window"],
                    "calculation": {
                        "schema_version": "strategy_composition_analysis.v2",
                        "risk_free_rate_annual": 0.04, "minimum_acceptable_return_annual": 0,
                        "interval_boundary": "left_open_right_closed",
                        "initial_allocation_fee_policy": "no_initial_allocation_fee",
                    },
                }
                analysis_run = finish(COMPOSITIONS + "/analysis", analysis, headers={"Idempotency-Key": uuid4().hex})
                for path, equity in ((composition, "composition_equity"),
                                     (f"{COMPOSITIONS}/{analysis_run}", "composition_analysis_equity")):
                    assert request(port, path, native=True)["metrics"]
                    assert request(port, path + "/charts", native=True)["correlations"]
                    assert request(port, f"{path}/tables/{equity}", native=True)["rows"][0]["equity"] == 100
                    assert request(port, path + "/export", native=True)

                envelope, _ = retained_certificate(root / "outputs/app")
                benchmarks = COMPOSITIONS + "/benchmarks"
                imported = request(port, benchmarks + "/import", payload=envelope, native=True)
                benchmark_id = imported["benchmark"]["benchmark_id"]
                selected = request(port, f"{benchmarks}/{benchmark_id}/selection", native=True)
                assert selected["benchmark"]["benchmark_id"] == benchmark_id
                check_no_python()

                started = time.monotonic()
                status, content_type, body = _request(port, f"{APP}/screenshots", method="POST", timeout=2,
                                                      payload={"run_id": single_run, "backtest_id": single_candidate})
                elapsed = time.monotonic() - started
                assert status == 503 and "json" in content_type and elapsed < 2, (body, elapsed)
                assert json.loads(body)["detail"] == "Optional Python worker is not installed in this workspace."
                assert request(port, COMMAND, native=True)["successful_runs"]
                check_no_python()
                print(f"Benchmark {benchmark_id}; screenshot 503 in {elapsed:.3f}s; Python RSS=0 bytes")
            finally:
                stop.set()
                print(f"Zero Python children across {monitor.result()} process-tree samples")
