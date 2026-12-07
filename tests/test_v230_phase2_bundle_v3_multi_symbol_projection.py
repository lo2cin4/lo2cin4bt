from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from dataloader.market_data_bundle import MarketDataBundleV3


def test_runner_releases_preparation_context_before_native_entry(tmp_path, monkeypatch):
    import weakref
    from backtester import UnifiedBacktestRunner_backtester as module
    from backtester.EngineRequest_backtester import build_engine_request
    import json

    config = (
        Path(__file__).resolve().parents[1]
        / "tests/fixtures/golden/strategy-run-btcusdt-binance-1m-sma-10-20-golden.json"
    )
    strategy = json.loads(config.read_text(encoding="utf-8"))
    strategy["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    request = build_engine_request(strategy)
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")
    refs = []

    def table(*args):
        frame = pd.DataFrame(
            {"session_label": ["2026-06-01"], "source_session_label": ["2026-06-01"]}
        )
        refs.append(weakref.ref(frame))
        return frame

    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda self: {})
    monkeypatch.setattr(
        MarketDataBundleV3,
        "validate_against_engine_request",
        lambda self, request: None,
    )
    monkeypatch.setattr(MarketDataBundleV3, "load_execution_timeline", table)
    monkeypatch.setattr(MarketDataBundleV3, "load_reference_rows", table)
    monkeypatch.setattr(
        MarketDataBundleV3,
        "load_frames",
        lambda self, *, financial_window: {"close": pd.DataFrame({"BTCUSDT": [1.0]})},
    )
    monkeypatch.setattr(
        module, "_supports_rust_effective_context_route", lambda *a: False
    )
    monkeypatch.setattr(module, "validate_sealed_v3_execution_route", lambda *a: None)
    monkeypatch.setattr(module, "_required_reference_ids", lambda *a: ["benchmark"])
    monkeypatch.setattr(module, "resolve_evaluation_interval", lambda **k: {})
    monkeypatch.setattr(
        module, "apply_evaluation_interval", lambda request, interval: request
    )

    class Labels(list):
        pass

    original_list = pd.Series.tolist

    def labels(series):
        value = Labels(original_list(series))
        refs.append(weakref.ref(value))
        return value

    monkeypatch.setattr(pd.Series, "tolist", labels)
    runner = module.UnifiedBacktestRunnerBacktester()
    monkeypatch.setattr(runner, "_validate_cash_v3_sidecar", lambda *a: None)

    def native(**kwargs):
        assert refs and all(ref() is None for ref in refs)
        assert kwargs["evaluation_interval"] == {}
        return {"native_entry": True}

    monkeypatch.setattr(runner, "_run_engine_request", native)
    assert runner.run(market_data_bundle=bundle, engine_request=request) == {
        "native_entry": True
    }


@pytest.mark.parametrize("route", ["ordinary", "matrix", "retained"])
def test_runner_releases_owned_frames_after_complete_plan_before_native_rpc(
    tmp_path, monkeypatch, route
):
    import json
    import weakref
    from types import SimpleNamespace
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from backtester.EngineRequest_backtester import build_engine_request, strategy_run_from_engine_request
    from tests.test_engine_request_rust_runtime import _bind_historical_weight_account
    from runtime_transport import rust_core_bridge

    filename = (
        "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
        if route == "ordinary"
        else "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )
    config = (
        Path(__file__).resolve().parents[1]
        / "backtester/contracts/strategy/examples"
        / filename
    )
    configured = json.loads(config.read_text(encoding="utf-8"))
    if route != "ordinary":
        # Keep the original 171-candidate workload independent of the catalogue grid.
        configured["combo_limits"].pop("execution_selection", None)
        configured["parameter_domains"] = {
            "short_ma": {"type": "range", "start": 10, "end": 50, "step": 5},
            "long_ma": {"type": "range", "start": 60, "end": 240, "step": 10},
        }
    if route == "retained":
        _bind_historical_weight_account(configured)
    request = build_engine_request(configured)
    strategy = strategy_run_from_engine_request(request)
    symbol = "SNDK" if route == "ordinary" else "QQQ"
    frames = {
        field: pd.DataFrame({symbol: [1.0, 2.0, 3.0]})
        for field in ("open", "high", "low", "close", "volume")
    }
    references = [weakref.ref(frame) for frame in frames.values()]
    bundle = SimpleNamespace(
        manifest_path=tmp_path / "manifest.json",
        read_manifest=lambda: {},
        validate_against_engine_request=lambda request: None,
    )
    runner = UnifiedBacktestRunnerBacktester()
    original_plan = runner._build_workload_plan
    plans = []

    def plan(**kwargs):
        assert len(kwargs["market_data"]) == 5 and not plans
        value = original_plan(**kwargs)
        plans.append(value)
        return value

    monkeypatch.setattr(runner, "_build_workload_plan", plan)

    class StopAtRpc(BaseException):
        pass

    def rpc(*args, **kwargs):
        assert not frames and all(ref() is None for ref in references)
        assert len(plans) == 1
        assert plans[0]["row_count"] == 3
        assert plans[0]["candidate_count"] == (1 if route == "ordinary" else 171)
        assert plans[0]["symbol_count"] == 1
        if route != "ordinary":
            assert kwargs["workload_plan"] == plans[0]
        if route == "retained":
            assert kwargs["result_materialization"] == "summary_only"
        raise StopAtRpc()

    client = rust_core_bridge._ENGINE_SERVICE_CLIENT
    monkeypatch.setattr(client, "execute_engine_request", rpc)
    monkeypatch.setattr(client, "execute_engine_request_batch", rpc)
    export = {"output_dir": str(tmp_path / "results")}
    if route == "retained":

        def retained_handoff(**kwargs):
            return runner._try_run_retained_portfolio_rust_batches(
                **kwargs,
                retention_limit=10,
                chunk_size=10,
                workload_plan=kwargs["portfolio_config"]["workload_plan"],
            )

        monkeypatch.setattr(runner, "_run_portfolio_variant_batch", retained_handoff)
    with pytest.raises(StopAtRpc):
        runner._run_engine_request(
            market_data=frames,
            market_data_bundle=bundle,
            engine_request=request,
            strategy_config=strategy,
            config_file_path=str(config),
            export_config=export,
            progress_callback=None,
        )


def _execution_rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "source_row_id": ["a-1", "b-1", "a-2", "b-2"],
            "execution_stream_id": ["execution_1d"] * 4,
            "symbol": ["AAA", "BBB", "AAA", "BBB"],
            "session_label": [
                "2024-01-02",
                "2024-01-02",
                "2024-01-03",
                "2024-01-03",
            ],
            "event_timestamp": pd.to_datetime(
                [
                    "2024-01-02T21:00:00Z",
                    "2024-01-02T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                ],
                utc=True,
            ),
            "available_timestamp": pd.to_datetime(
                [
                    "2024-01-02T21:00:00Z",
                    "2024-01-02T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                ],
                utc=True,
            ),
            "open": [100.0, 200.0, 101.0, 202.0],
            "high": [101.0, 201.0, 102.0, 203.0],
            "low": [99.0, 199.0, 100.0, 201.0],
            "close": [100.5, 200.5, 101.5, 202.5],
            "volume": [10.0, 20.0, 11.0, 21.0],
        }
    )


def _manifest() -> dict:
    return {
        "execution_stream": {
            "stream_id": "execution_1d",
            "symbols": ["AAA", "BBB"],
            "calendar_id": "XNYS",
            "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        }
    }


def _session_windows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "session_label": ["2024-01-02", "2024-01-03"],
            "open_timestamp": pd.to_datetime(
                ["2024-01-02T14:30:00Z", "2024-01-03T14:30:00Z"], utc=True
            ),
            "close_timestamp": pd.to_datetime(
                ["2024-01-02T21:00:00Z", "2024-01-03T21:00:00Z"], utc=True
            ),
        }
    )


def test_v3_multi_symbol_projection_uses_unique_time_symbol_keys_and_one_timeline_row(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _execution_rows()
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, table_id, **kwargs: (
            rows.copy() if table_id == "execution_rows" else _session_windows()
        ),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    frames = bundle.load_frames()
    timeline = bundle.load_execution_timeline()

    assert frames["close"].shape == (2, 2)
    assert frames["close"].columns.tolist() == ["AAA", "BBB"]
    assert timeline.index.tolist() == frames["close"].index.tolist()
    assert timeline.index.is_unique
    assert timeline["external_execution_sequence"].tolist() == [0, 1]


def test_v3_multi_symbol_projection_rejects_duplicate_time_symbol_pair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = pd.concat(
        [_execution_rows(), _execution_rows().iloc[[0]]], ignore_index=True
    )
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, _table_id, **kwargs: rows.copy(),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    with pytest.raises(ValueError, match="time/symbol"):
        bundle.load_frames()


def test_v3_multi_symbol_timeline_rejects_symbol_lifecycle_disagreement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _execution_rows()
    rows.loc[1, "available_timestamp"] = pd.Timestamp("2024-01-02T21:00:01Z")
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, table_id, **kwargs: (
            rows.copy() if table_id == "execution_rows" else _session_windows()
        ),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    with pytest.raises(ValueError, match="lifecycle"):
        bundle.load_execution_timeline()


@pytest.mark.parametrize(
    "unit,convention",
    [("day", "bar_close"), ("minute", "bar_close"), ("minute", "bar_open")],
)
def test_v3_projection_preserves_values_without_timestamp_boxing_or_full_table_assign(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unit: str,
    convention: str,
) -> None:
    rows = _execution_rows()
    manifest = _manifest()
    manifest["execution_stream"]["bar_spec"]["unit"] = unit
    manifest["execution_stream"]["timestamp_semantics"]["timestamp_convention"] = (
        convention
    )
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: manifest)
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, name, **kwargs: rows.copy()
        if name == "execution_rows"
        else _session_windows(),
    )
    constructor_inputs = []
    original_init = pd.DataFrame.__init__

    def observe_init(self, data=None, *args, **kwargs):
        if isinstance(data, dict) and "bar_open_timestamp" in data:
            constructor_inputs.append(data)
        original_init(self, data, *args, **kwargs)

    monkeypatch.setattr(pd.DataFrame, "__init__", observe_init)
    original_assign = pd.DataFrame.assign
    assigned_columns = []

    def observe_assign(self, **kwargs):
        if "_index" in kwargs:
            assigned_columns.append(list(self.columns))
        return original_assign(self, **kwargs)

    monkeypatch.setattr(pd.DataFrame, "assign", observe_assign)
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")
    timeline = bundle.load_execution_timeline()
    frames = bundle.load_frames()
    assert len(constructor_inputs) == 1
    for column in ("bar_open_timestamp", "bar_close_timestamp", "available_timestamp"):
        assert isinstance(constructor_inputs[0][column], pd.arrays.DatetimeArray)
        assert isinstance(constructor_inputs[0][column].dtype, pd.DatetimeTZDtype)
        assert str(constructor_inputs[0][column].dtype.tz) == "UTC"
    assert assigned_columns == [
        ["symbol", field] for field in ("open", "high", "low", "close", "volume")
    ]
    expected_index = (
        pd.DatetimeIndex(pd.to_datetime(["2024-01-02", "2024-01-03"]))
        if unit == "day"
        else pd.DatetimeIndex(rows["event_timestamp"].iloc[[0, 2]])
    )
    expected_index.name = "Time"
    for field in frames:
        expected = pd.DataFrame(
            {
                "AAA": rows[field].iloc[[0, 2]].to_numpy(),
                "BBB": rows[field].iloc[[1, 3]].to_numpy(),
            },
            index=expected_index,
        )
        pd.testing.assert_frame_equal(frames[field], expected)
    event = rows["event_timestamp"].iloc[[0, 2]].reset_index(drop=True)
    if unit == "day":
        opened = _session_windows()["open_timestamp"]
        closed = event
    elif convention == "bar_close":
        opened, closed = event - pd.Timedelta(minutes=1), event
    else:
        opened, closed = event, event + pd.Timedelta(minutes=1)
    expected = pd.DataFrame(
        {
            "external_execution_sequence": [0, 1],
            "bar_open_timestamp": opened.array,
            "bar_close_timestamp": closed.array,
            "available_timestamp": event.array,
            "session_label": ["2024-01-02", "2024-01-03"],
        },
        index=expected_index,
    )
    pd.testing.assert_frame_equal(timeline, expected)


@pytest.mark.parametrize("missing", ["symbol", "one_row"])
def test_v3_projection_keeps_missing_symbol_and_incomplete_grid_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    missing: str,
) -> None:
    rows = _execution_rows()
    rows = (
        rows.loc[rows["symbol"] != "BBB"] if missing == "symbol" else rows.drop(index=1)
    )
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3, "_table", lambda _self, _name, **kwargs: rows.copy()
    )
    with pytest.raises(
        ValueError,
        match="symbols do not match" if missing == "symbol" else "incomplete",
    ):
        MarketDataBundleV3(tmp_path / "manifest.json").load_frames()


@pytest.mark.parametrize("schema_change", [None, "extra", "missing", "reorder"])
def test_v3_projected_parquet_checks_complete_schema_before_reading(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    schema_change: str | None,
) -> None:
    import dataloader.market_data_bundle as module

    rows = _execution_rows()
    manifest = _manifest()
    manifest["tables"] = {
        "execution_rows": {
            "ordered_fields": [{"name": name} for name in rows.columns],
        }
    }
    if schema_change == "extra":
        rows["unused_extra"] = 1
    elif schema_change == "missing":
        rows = rows.drop(columns="source_row_id")
    elif schema_change == "reorder":
        rows = rows[list(reversed(rows.columns))]
    path = tmp_path / "execution.parquet"
    rows.to_parquet(path, index=False)
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: manifest)
    monkeypatch.setattr(module, "_resolve_v3_bundle_table_path", lambda *args: path)
    calls = []
    original_read = pd.read_parquet

    def read_projected(path, **kwargs):
        calls.append(kwargs.get("columns"))
        return original_read(path, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", read_projected)
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")
    if schema_change:
        with pytest.raises(ValueError, match="columns mismatch"):
            bundle.load_frames()
        assert calls == []
    else:
        assert bundle.load_frames()["close"].shape == (2, 2)
        assert calls == [
            ["symbol", "session_label", "open", "high", "low", "close", "volume"]
        ]
        assert "source_row_id" not in calls[0]
        with pytest.raises(ValueError, match="lacks requested columns"):
            bundle._table("execution_rows", columns=["absent_required"])
        assert len(calls) == 1
