"""Compare the native planner against the production Python fold planner."""

import copy
import json
import os
import subprocess
from types import SimpleNamespace
from pathlib import Path

import pandas as pd
import pytest

from runtime_transport.rust_core_bridge import rust_core_profile
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = sorted((ROOT / "backtester/contracts/strategy/examples").glob("wfa-run-*.json"))


@pytest.fixture(scope="module")
def engine():
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT.parent / ".cache/rust-target"))
    binary = target / rust_core_profile() / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
    if not binary.is_file():
        pytest.skip("Built engine_service_cli is required")
    return binary


def _plan(engine, repo, wrapper, timeline):
    return subprocess.run(
        [str(engine), "plan-wfa", str(repo), str(wrapper), str(timeline)],
        capture_output=True,
        check=False,
        timeout=15,
    )


def test_official_wfa_catalog_size():
    assert len(EXAMPLES) == 11


@pytest.mark.parametrize("wrapper", EXAMPLES, ids=lambda wrapper: wrapper.stem)
def test_official_wfa_folds(engine, wrapper, tmp_path):
    loaded = ConfigLoader(repo_root=ROOT).load_required(str(wrapper))
    shell = loaded.raw_config
    source = loaded.frozen.strategy.path
    runner = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    runner.wfa_config = shell["wfa_config"]
    runner.strategy_config = loaded.frozen.strategy.normalized()
    # Deterministic prepared-session fixtures exercise the planner without
    # asking data providers for current market history.
    crypto = "btc" in wrapper.name
    labels = pd.date_range("2016-01-01", "2024-12-31", freq="D" if crypto else "B").strftime("%Y-%m-%d").tolist()
    runner._ordered_session_labels = labels
    runner._evaluation_session_labels = labels
    timeline = {"session_labels": labels}
    if "-1m-" in wrapper.name:
        counts = [1440 if index % 8 else 200 for index in range(len(labels))]
        timeline["decision_bar_counts"] = counts
        runner._decision_counts_for_sessions = lambda _: counts
    windows = runner._windows()
    expected = {
        "strategy_run_path": shell["strategy_run_path"],
        "resolved_strategy_run_path": source.relative_to(ROOT).as_posix(),
        "fold_count": len(windows),
        "train_size": runner._last_windowing_metadata["effective_train_size"],
        "test_size": runner._last_windowing_metadata["effective_test_size"],
        "step_size": runner._last_windowing_metadata["effective_step_size"],
        "windows": [{key: value.strftime("%Y-%m-%d") for key, value in row.items()} for row in windows],
    }
    timeline_file = tmp_path / "timeline.json"
    timeline_file.write_text(json.dumps(timeline), encoding="utf-8")
    result = _plan(engine, ROOT, wrapper, timeline_file)
    assert result.returncode == 0, result.stderr.decode()
    assert json.loads(result.stdout) == expected


@pytest.mark.parametrize(
    ("section", "key", "value"),
    [
        (None, "strategy_run_path", "../escape.json"),
        (None, "strategy_run_path", "missing.json"),
        (None, "schema_version", "wfa_run.v2"),
        ("platform", "workflow_id", "parameter_matrix"),
        ("windowing", "mode", "invalid"),
        ("windowing", "size_mode", "fixed"),
        ("windowing", "size_mode", "ratio"),
        ("optimizer", "type", "optuna"),
        ("optimizer", "primary_objective", "total_return"),
        ("acceptance", "min_trade_count", 1),
    ],
)
def test_invalid_wfa_fails_closed(engine, tmp_path, section, key, value):
    config = json.loads(EXAMPLES[0].read_bytes())
    strategy = ROOT / config["strategy_run_path"]
    (tmp_path / "source.json").write_bytes(strategy.read_bytes())
    config["strategy_run_path"] = "source.json"
    invalid = copy.deepcopy(config)
    (invalid if section is None else invalid[section])[key] = value
    if section == "windowing" and value == "ratio":
        invalid[section]["test_ratio"] = 0.9
    wrapper = tmp_path / "wfa.json"
    wrapper.write_text(json.dumps(invalid), encoding="utf-8")
    timeline = tmp_path / "timeline.json"
    timeline.write_text('{"session_labels":["2024-01-01","2024-01-02"]}', encoding="utf-8")
    with pytest.raises(ValueError):
        ConfigLoader(repo_root=tmp_path).load_required(str(wrapper))
    outcome = _plan(engine, tmp_path, wrapper, timeline)
    assert outcome.returncode != 0 and outcome.stderr and not outcome.stdout


def test_anchored_training_grows_from_the_first_session(engine, tmp_path):
    config = json.loads(EXAMPLES[0].read_bytes())
    (tmp_path / "source.json").write_bytes((ROOT / config["strategy_run_path"]).read_bytes())
    config.update(strategy_run_path="source.json", windowing={
        "mode": "anchored", "size_mode": "fixed", "train_size": 4, "test_size": 2,
    })
    wrapper = tmp_path / "wfa.json"
    wrapper.write_text(json.dumps(config), encoding="utf-8")
    loaded = ConfigLoader(repo_root=tmp_path).load_required(str(wrapper))
    labels = pd.date_range("2025-01-01", periods=8).strftime("%Y-%m-%d").tolist()
    timeline = tmp_path / "timeline.json"
    timeline.write_text(json.dumps({"session_labels": labels, "decision_bar_counts": [1440] * len(labels)}),
                        encoding="utf-8")
    runner = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    runner.wfa_config = loaded.wfa_config
    runner.strategy_config = loaded.frozen.strategy.normalized()
    runner._ordered_session_labels = runner._evaluation_session_labels = labels
    runner._decision_counts_for_sessions = lambda _: [1440] * len(labels)
    expected = [{key: val.strftime("%Y-%m-%d") for key, val in row.items()} for row in runner._windows()]
    assert len(expected) == 2 and [row["train_start"] for row in expected] == [labels[0]] * 2
    result = _plan(engine, tmp_path, wrapper, timeline)
    assert result.returncode == 0, result.stderr.decode()
    assert json.loads(result.stdout)["windows"] == expected


@pytest.mark.parametrize("provider", ["yfinance", "binance"])
def test_account_wfa_matches_python_on_the_same_market_fixture(engine, tmp_path, monkeypatch, provider):
    import sqlite3
    from contextlib import closing

    import pyarrow.parquet as pq

    from app.runtime.result_package import ResultPackageStore
    from app.runtime.runtime import AppRuntimeService
    from backtester.EngineRequest_backtester import build_engine_request
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_contracts.windows_path_io import io_path
    from runtime_transport import EngineServiceClient
    from runtime_transport import rust_core_bridge as bridge
    from tests.support.public_example_fixtures import _stock_bundle, daily_quotes
    from tests.test_rust_gateway_parity import _mock_binance_perpetual, _mock_cash_market_data

    cash = provider == "yfinance"
    price_cycle = 13
    name = ("qqq-yfinance-daily-sma-cross" if cash else "btcusdt-binance-1m-drop-2-5pct-hold-1-20")
    wrapper = json.loads((EXAMPLES[0].parent / f"wfa-run-{name}-example.json").read_bytes())
    strategy = json.loads((ROOT / wrapper["strategy_run_path"]).read_bytes())
    if cash:
        strategy["data"].update(start_date="2024-01-02", end_date="2024-04-01")
        strategy["parameter_domains"] = {"short_ma": [2, 5], "long_ma": [9]}
        strategy["combo_limits"].pop("execution_selection", None)
        feed = _mock_cash_market_data(SimpleNamespace(block_if_enabled=lambda: None), price_cycle=price_cycle)
        origin = "LO2CIN4BT_YAHOO_BASE_URL"
    else:
        strategy["data"].update(start_date="2025-01-01T00:00:00Z", end_date="2025-01-05T00:00:00Z")
        feed = _mock_binance_perpetual()
        origin = "LO2CIN4BT_BINANCE_BASE_URL"
    wrapper["strategy_run_path"] = "workspace/runs/fixture.json"
    wrapper["windowing"] = {"mode": "rolling", "size_mode": "fixed",
                            "train_size": 24 if cash else 2, "test_size": 16 if cash else 2}
    wrapper["optimizer"] = {"type": "grid", "objectives": ["total_return"], "primary_objective": "total_return"}
    root = tmp_path / "native"
    path = root / "workspace/wfa/fixture.json"
    config = root / wrapper["strategy_run_path"]
    for file, value in [(path, wrapper), (config, strategy)]:
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(json.dumps(value), encoding="utf-8")

    with feed as url:
        def spawn():
            return subprocess.Popen([str(engine), "--server"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, encoding="utf-8", env={**os.environ, origin: url})

        client = EngineServiceClient(spawn, availability_check=engine.is_file)
        try:
            result = client.request("execute", {
                "content": path.read_text(encoding="utf-8"), "repo_root": str(root),
                "run_id": "fixture", "config_path": str(path), "config_filename": path.name,
                "server_session_id": "test", "owner_pid": os.getpid(), "owner_process_started_at": None,
            }, operation="desktop_wfa_execute", timeout=180)
        finally:
            client.close()
    assert result["status"] == "completed", result
    app = root / "outputs/app"
    package = ResultPackageStore(app).load_committed("fixture")
    registry = json.loads((app / "run_registry/fixture.json").read_bytes())
    bundle = MarketDataBundleV3.open(registry["market_data_bundle_manifest"])
    dashboard = json.loads((app / "chart_payloads/fixture/wfa_dashboard_response.json").read_bytes())
    assert dashboard["rows"]

    strategy["data"].pop("tradable_benchmark", None)
    strategy["platform"]["workflow_id"] = wrapper["platform"]["workflow_id"]
    monkeypatch.setattr(bridge, "_rust_source_newer_than", lambda _: False)
    context = None
    if cash:
        # Each Yahoo ingress validates its own source receipts for the same quotes.
        def quotes(symbols, calendar, start, end):
            frame = daily_quotes(symbols, calendar, start, end)
            for symbol in symbols:
                close = [100 + sum(map(ord, symbol)) % 17 + day.toordinal() % price_cycle for day in frame.index]
                for field, offset in (("Open", 0), ("Close", 0), ("Adj Close", 0), ("High", 2), ("Low", -2)):
                    frame[field, symbol] = [value + offset for value in close]
            return frame

        acquisition = copy.deepcopy(strategy)
        acquisition["platform"]["workflow_id"] = "single_backtest"
        request = build_engine_request(acquisition, run_scope="single")
        bundle = _stock_bundle(request, quotes, tmp_path / "python-source")
        context = {"bundle_id": bundle.bundle_id, "content_hash": bundle.content_hash, "engine_request": request}
    oracle = AppRuntimeService(tmp_path / "python")
    runner = UnifiedPortfolioWFARunner(
        market_data_bundle=bundle, strategy_config=strategy, wfa_config=wrapper,
        artifact_output_dir=tmp_path / "python/managed", bound_source_context=context,
        oos_artifact_owner_resolver=lambda request: oracle._wfa_oos_artifact_owner("oracle", request),
    )
    bridge._ENGINE_SERVICE_CLIENT.close()
    try:
        reference = runner.run()
    finally:
        bridge._ENGINE_SERVICE_CLIENT.close()
    oracle_dir = tmp_path / "python/export"
    oracle._export_unified_wfa_payload(vars(reference) | {"wfa_config": wrapper}, oracle_dir, run_id="oracle")
    expected = pq.read_table(oracle_dir / "wfa_unified_selected_optimum_total_return.parquet").to_pylist()
    record, = [artifact for artifact in package["artifacts"] if artifact["artifact_type"] == "wfa_parquet"]
    actual = pq.read_table(io_path(app / record["relative_path"])).to_pylist()
    assert len(actual) == len(expected) == len(dashboard["rows"])
    stitched = []
    terminal = 1.0
    for left, right, window, row in zip(actual, expected, reference.window_backtests, dashboard["rows"], strict=True):
        assert left["window_id"] == right["window_id"] == window["window_id"]
        assert json.loads(left["params_json"]) == json.loads(right["params_json"]) == window["params"]
        assert row["candidate_id"] == right["linked_backtest_id"]
        for key in ("is_total_return", "oos_total_return", "oos_max_drawdown"):
            assert left[key] == pytest.approx(right[key], abs=1e-12)
        for key in ("train_start", "train_end", "test_start", "test_end"):
            assert left[key] == right[key]
        assert row["linked_backtest"]["run_id"] == left["linked_backtest_run_id"]
        child = ResultPackageStore(app).load_committed(left["linked_backtest_run_id"])
        expected_kind = "cash_valuation_series.v1" if cash else "perpetual_account_journal.v1"
        retained, = [artifact for artifact in child["artifacts"] if artifact["artifact_type"] == expected_kind]
        actual_path = Path(io_path(app / retained["relative_path"]))
        if cash:
            oracle_path = window["oos_result"].cash_child["cash_valuation_result"].artifacts["valuation_series"]["path"]
            fields = [
                "event_time_ns", "mark_price_atoms", "cash_atoms", "position_quantity_atoms",
                "position_basis_atoms", "entry_fee_pool_atoms", "market_value_atoms",
                "unrealized_atoms", "nav_atoms", "receivable_atoms",
            ]
            assert pq.read_table(actual_path, columns=fields).equals(pq.read_table(io_path(Path(oracle_path)), columns=fields))
        else:
            oracle_result = window["oos_result"].native_result
            oracle_path = oracle_result["journal_path"]
            native_result = json.loads(actual_path.with_name("perpetual_backtest_result.v1.json").read_bytes())
            with closing(sqlite3.connect(actual_path)) as native_db, closing(sqlite3.connect(io_path(Path(oracle_path)))) as python_db:
                query = "SELECT cursor, record FROM execution_journal_rows ORDER BY cursor"
                normalized = [
                    [(cursor, record.replace(request_hash.encode(), b"REQUEST")) for cursor, record in database.execute(query)]
                    for database, request_hash in ((native_db, native_result["request_hash"]), (python_db, oracle_result["request_hash"]))
                ]
                assert normalized[0] == normalized[1]
        frame = window["oos_equity_curve"]
        frame = frame.loc[frame["Session_label"].astype(str).between(row["test_start"], row["test_end"])]
        assert [point["Equity_value"] for point in row["oos_equity_curve"]] == pytest.approx(frame["Equity_value"])
        prior = frame["Equity_value"].iloc[0]
        for label, value in frame.groupby("Session_label", sort=False)["Equity_value"].last().items():
            terminal *= value / prior
            stitched.append({"Session_label": str(label), "Equity_value": terminal})
            prior = value
    actual_curve = dashboard["stitched_oos"]["total_return"]["equity_curve"]
    assert len({point["Equity_value"] for point in actual_curve}) > 1
    assert [point["Session_label"] for point in actual_curve] == [point["Session_label"] for point in stitched]
    assert [point["Equity_value"] for point in actual_curve] == pytest.approx(
        [point["Equity_value"] for point in stitched], abs=1e-12,
    )
