"""Exercise fresh committed results through the Windows release gateway."""

import csv
import hashlib
import io
import json
import os
import subprocess
import sys
import time
import zipfile
from contextlib import contextmanager
from itertools import islice
from urllib.parse import quote, urlencode
from uuid import uuid4

import pytest
from websockets.sync.client import connect

from tests.support.bounded_historical_candidate_fixture import _fixture_config, _write_csv_inputs
from tests.test_rust_gateway_parity import (
    HEALTH,
    HOST,
    READ_SIDE_HEADER,
    REPO_ROOT,
    _ephemeral_ports,
    _request,
    _stop_gateway,
    _write_isolated_worker,
)

APP = "/api/app"
COMMAND = f"{APP}/command-center"
METRICS = f"{APP}/metrics/runs"
WFA = f"{APP}/wfa/runs"
COMPOSITIONS = f"{APP}/compositions"
CATALOG = f"{COMPOSITIONS}/catalog"
RESULTS = f"{CATALOG}?kind=results"


@contextmanager
def release_gateway(root, tmp_path):
    binary = (REPO_ROOT.parent / ".cache/tauri-target/x86_64-pc-windows-msvc/release"
              / "lo2cin4bt-desktop.exe")
    if sys.platform != "win32" or not binary.is_file():
        pytest.skip("Windows release desktop binary required")
    ports = _ephemeral_ports()
    assert not set(ports) & {2424, 2425}
    env = {
        **os.environ,
        "LO2CIN4BT_HOST": HOST,
        "LO2CIN4BT_PORT": str(ports[0]),
        "LO2CIN4BT_PYTHON_PORT": str(ports[1]),
        "LO2CIN4BT_REPO_ROOT": str(root),
        "LO2CIN4BT_COPILOT_CONFIG_DIR": str(tmp_path / "copilot"),
        "CARGO_TARGET_DIR": str(REPO_ROOT.parent / ".cache/rust-target"),
        "CARGO_NET_OFFLINE": "true",
    }
    started = time.monotonic()
    process = subprocess.Popen(
        [binary, "--headless"], cwd=root, env=env,
        creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NO_WINDOW,
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    listening = None
    health = {}
    try:
        while process.poll() is None and time.monotonic() - started < 45:
            try:
                status, _, body = _request(ports[0], HEALTH, timeout=1)
            except OSError:
                time.sleep(0.05)
                continue
            if listening is None:
                listening = time.monotonic() - started
            health = json.loads(body)
            if status == 200 and health.get("python_worker_ready"):
                print(f"gateway ports={ports} listening={listening:.3f}s "
                      f"worker ready={time.monotonic() - started:.3f}s", flush=True)
                break
            time.sleep(0.05)
        else:
            pytest.fail(f"Desktop worker did not become ready on {ports}: "
                        f"exit={process.poll()}, listening={listening}, health={health}")
        yield ports[0]
    finally:
        _stop_gateway(process, ports)


def request(port, path, *, payload=None, native=False, headers=None, log=True):
    received = {}
    method = "POST" if payload is not None else "GET"
    status, content_type, body = _request(
        port, path, method=method, payload=payload, headers=headers,
        response_headers=received,
    )
    read_side = received.get(READ_SIDE_HEADER)
    if log or status != 200:
        print(f"{method} {path} {status} {len(body)} B read-side={read_side}", flush=True)
    assert status == 200 and body, (path, status, body[:1800])
    if native:
        assert read_side == "native", (path, received)
    return json.loads(body) if "json" in content_type else body


def finish_batch(port, batch, started, *, live_status=False, native=True):
    assert batch["status"] == "queued", batch
    path = f"{APP}/batches/{batch['batch_id']}"
    origin = f"http://{HOST}:{port}"
    count = 0
    transitions = ["queued"]
    with connect(f"ws://{HOST}:{port}{path}/stream", origin=origin) as stream:
        assert stream.response.status_code == 101
        first = json.loads(stream.recv(timeout=5))
        assert first["type"] == "batch_snapshot"
        assert first["batch"]["batch_id"] == batch["batch_id"]
        cursor = first["cursor"]
        while time.monotonic() - started < 120:
            try:
                event = json.loads(stream.recv(timeout=0.25))
            except TimeoutError:
                pass
            else:
                assert event["seq"] > cursor, event
                assert event["type"] != "error", event
                cursor = event["seq"]
                count += 1
            batch = request(port, path, native=native, log=False)
            status = batch["status"]
            if status != transitions[-1]:
                transitions.append(status)
            if live_status:
                assert isinstance(request(port, f"{APP}/live-status", native=True, log=False), dict)
            if status not in {"queued", "running"}:
                break
        assert transitions in (["queued", "completed"], ["queued", "running", "completed"]), batch
        assert count > 0, "WebSocket delivered only a snapshot"
    job, = batch["jobs"]
    assert job["status"] == "completed" and not job.get("error"), job
    print(f"batch={batch['batch_id']} run={job['run_id']} seconds="
          f"{time.monotonic() - started:.3f} ws_events={count + 1} status={transitions}", flush=True)
    return job["run_id"]


def make_configs(root, run_dir, wfa_dir, dataset, *, prefix="m21"):
    history = REPO_ROOT / "tests/fixtures/golden/binance_btcusdt_1m_2026-06.csv"
    # Sample the committed price fixture and assign a synthetic daily clock.
    with history.open(newline="", encoding="utf-8") as handle:
        prices = [float(row["close"]) for row in islice(csv.DictReader(handle), 0, 120 * 180, 180)]
    assert len(prices) == 120
    csv_spec, dates = _write_csv_inputs(dataset, close_prices=prices)
    config, strategy = _fixture_config(run_dir, csv_spec, dates, filename=f"{prefix}-matrix.json")
    config["platform"].update(run_type="test", display_label="BTCUSDT | Daily SMA Cross | csv")
    config["parameter_domains"]["short_ma"]["values"] = [2, 3]
    config["parameter_domains"]["long_ma"]["values"] = [9]
    strategy.write_text(json.dumps(config), encoding="utf-8")
    other = strategy.with_name(f"{prefix}-second-matrix.json")
    config["parameter_domains"]["short_ma"]["values"] = [4, 5]
    other.write_text(json.dumps(config), encoding="utf-8")
    wfa = json.loads((REPO_ROOT / "backtester/contracts/strategy/examples/"
                      "wfa-run-qqq-yfinance-daily-sma-cross-example.json").read_bytes())
    wfa["strategy_run_path"] = strategy.relative_to(root).as_posix()
    wfa["platform"] = {"workflow_id": "walk_forward_analysis", "run_type": "test",
                       "display_label": "BTCUSDT | Daily SMA Cross | csv"}
    wfa["windowing"].update(target_window_count=3, train_ratio=0.50, test_ratio=0.15)
    wfa["optimizer"].pop("selection_constraints")
    wfa_path = wfa_dir / f"{prefix}-wfa.json"
    wfa_path.write_text(json.dumps(wfa), encoding="utf-8")
    return strategy, other, wfa_path


def submit(port, module, config, *, live_status=False):
    started = time.monotonic()
    batch = request(port, f"{APP}/batches", payload={"module": module, "config_paths": [str(config)]})
    return finish_batch(port, batch, started, live_status=live_status)


def preflight(port, config):
    raw = config.read_bytes()
    request(port, f"{APP}/run-center/strategy-config/preflight", payload={
        "config_path": str(config),
        "content": raw.decode(),
        "expected_current_sha256": hashlib.sha256(raw).hexdigest(),
    })


def run_ids(rows):
    return {row["run_id"] for row in rows}


def exercise_workflows(port, root, configs):
    command, metrics, wfa, catalog, results = (
        request(port, path, native=True) for path in (COMMAND, METRICS, WFA, CATALOG, RESULTS)
    )
    print(f"baseline registry={len(list((root / 'outputs/app/run_registry').glob('*.json')))} "
          f"successful={len(command['successful_runs'])} metrics={len(metrics)} "
          f"wfa={len(wfa)} sources={catalog['total_rows']} "
          f"compositions={results['total_rows']}", flush=True)
    strategy, second, wrapper = configs
    preflight(port, strategy)
    run = submit(port, "autorunner", strategy, live_status=True)
    assert run not in run_ids(command["successful_runs"])
    assert run not in run_ids(metrics)
    current_command = request(port, COMMAND, native=True)["successful_runs"]
    current_metrics = request(port, METRICS, native=True)
    assert run in run_ids(current_command)
    assert run in run_ids(current_metrics)
    print(f"backtest cache successful={len(command['successful_runs'])}->{len(current_command)} "
          f"metrics={len(metrics)}->{len(current_metrics)}", flush=True)

    matrix = f"{APP}/metrics/{run}/parameter-matrix"
    rows = request(port, f"{COMPOSITIONS}/sources/{run}/candidates")["rows"]
    candidate = rows[0]["candidate_id"]
    backtest = f"{APP}/backtests/{run}/{quote(candidate, safe='')}"
    series = f"{APP}/metrics/{run}/series?" + urlencode({"candidate_ids": candidate})
    paths = (
        (f"{APP}/metrics/{run}/overview", True),
        (series, True),
        (matrix, True),
        (backtest, False),
        (f"{backtest}/sections/equity_series", False),
        (f"{backtest}/export.csv", True),
        (f"{backtest}/export.raw", True),
        (f"{APP}/ai-readable/{run}", False),
    )
    for repeat in range(2):
        for path, native in paths:
            body = request(port, path, native=native and repeat == 1)
            if path.endswith(".csv"):
                assert len(list(csv.reader(io.StringIO(body.decode("utf-8-sig"))))) > 1
            elif path.endswith(".raw"):
                if isinstance(body, bytes):
                    with zipfile.ZipFile(io.BytesIO(body)) as archive:
                        assert archive.namelist() and archive.testzip() is None
                else:
                    assert body.get("candidate_id") == candidate, body.keys()
        request(port, matrix + "/review-preview", native=repeat == 1,
                payload={"acceptance": {"min_trade_count": 0}, "ranking": {"objective": "sharpe"}})

    wfa_run = submit(port, "wfa", wrapper)
    assert wfa_run not in run_ids(wfa)
    assert wfa_run in run_ids(request(port, COMMAND)["successful_runs"])
    current_wfa = request(port, WFA)
    assert wfa_run in run_ids(current_wfa)
    print(f"wfa cache runs={len(wfa)}->{len(current_wfa)}", flush=True)
    assert wfa_run in run_ids(request(port, COMMAND, native=True)["successful_runs"])
    assert wfa_run in run_ids(request(port, WFA, native=True))
    dashboard = f"{APP}/wfa/{wfa_run}/dashboard"
    windows = request(port, dashboard)["rows"]
    assert len({row["window_id"] for row in windows}) == 3
    assert all(row["is_sharpe"] is not None and row["oos_total_return"] is not None
               and row["train_end_date"] < row["test_start_date"] for row in windows)
    assert any(row["oos_sharpe"] is not None for row in windows)
    print(f"wfa windows={len({row['window_id'] for row in windows})}", flush=True)
    assert request(port, dashboard, native=True)["rows"] == windows

    preflight(port, second)
    second_run = submit(port, "autorunner", second)
    sources = request(port, CATALOG, native=True)
    assert {run, second_run} <= run_ids(sources["rows"])
    selected = []
    for source_run in (run, second_run):
        source = f"{COMPOSITIONS}/sources/{source_run}"
        candidates = request(port, source + "/candidates")["rows"]
        query = urlencode({"candidate_id": candidates[0]["candidate_id"]})
        selection = request(port, source + "/selection?" + query)
        assert selection["identity"]["run_id"] == source_run
        selected.append({"identity": selection["identity"], "weight_bps": 5000})
    job = {
        "schema_version": "strategy_composition_job.v1",
        "name": "Mission 21 equal-weight SMA",
        "sources": selected,
        "config": {
            "schema_version": "strategy_composition.v1",
            "mode": "initial_only",
            "rebalance_schedule": None,
            "rebalance_fee_bps": 0,
            "risk_free_rate_annual": 0.04,
            "rolling_window": 5,
            "rolling_pairs": [[0, 1]],
            "valuation_mode": "unconverted_return_index",
        },
    }
    started = time.monotonic()
    response = request(port, COMPOSITIONS, payload=job, headers={"Idempotency-Key": uuid4().hex})
    comp_run = finish_batch(port, response, started, native=False)
    assert comp_run in run_ids(request(port, COMMAND)["successful_runs"])
    current_results = request(port, RESULTS, native=True)
    assert comp_run in run_ids(current_results["rows"])
    assert current_results["total_rows"] == results["total_rows"] + 1
    base = f"{COMPOSITIONS}/{comp_run}"
    overview = request(port, base)
    assert overview["status"] == "completed" and overview["metrics"]
    assert overview["weights_bps"] == [5000, 5000]
    request(port, base + "/saved-projection")
    assert request(port, base + "/charts")["correlations"]
    equity = base + "/tables/composition_equity"
    assert request(port, equity)["rows"]
    assert request(port, equity + "/download").startswith(b"PAR1")
    equity_csv = request(port, equity + "/download?format=csv")
    rows = list(csv.DictReader(io.StringIO(equity_csv.decode("utf-8"))))
    assert len(rows) > 1 and float(rows[0]["equity"]) == 100
    request(port, base + "/export")
    request(port, base + "/ai-readable")
    analysis = {
        **job,
        "schema_version": "strategy_composition_job.v2",
        "execution_mode": "reconfigure_new",
        "analysis_window": {key: overview[key] for key in ("start_time_ms", "end_time_ms")},
        "calculation": {
            "schema_version": "strategy_composition_analysis.v2",
            "risk_free_rate_annual": 0.04,
            "minimum_acceptable_return_annual": 0.0,
            "interval_boundary": "left_open_right_closed",
            "initial_allocation_fee_policy": "no_initial_allocation_fee",
        },
    }
    started = time.monotonic()
    response = request(port, COMPOSITIONS + "/analysis", payload=analysis,
                       headers={"Idempotency-Key": uuid4().hex})
    analysis_run = finish_batch(port, response, started, native=False)
    analysis_path = f"{COMPOSITIONS}/{analysis_run}"
    analyzed = request(port, analysis_path)
    assert analyzed["metrics"]
    assert request(port, analysis_path + "/charts")["correlations"]
    assert analysis_run in run_ids(request(port, COMMAND)["successful_runs"])
    assert analysis_run in run_ids(request(port, RESULTS, native=True)["rows"])


def test_live_desktop_workflows(tmp_path):
    root = tmp_path / "repo"
    run_dir, wfa_dir, dataset = (root / "workspace" / name for name in ("runs", "wfa", "datasets"))
    for path in (run_dir, wfa_dir, dataset):
        path.mkdir(parents=True)
    _write_isolated_worker(root)
    with release_gateway(root, tmp_path) as port:
        exercise_workflows(port, root, make_configs(root, run_dir, wfa_dir, dataset))
