import copy
import importlib
import json
import atexit
import shutil
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

def test_strategy_run_wfa_train_candidates_use_rust_batch_after_portfolio_normalization():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )

    dates = _xnys_sessions("2023-01-02", 70)
    close = pd.DataFrame(
        {"QQQ": [100.0 + idx for idx in range(len(dates))]}, index=dates
    )
    open_ = close * 1.001
    strategy_config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal",
            "workflow_id": "parameter_matrix",
        },
        "data": _typed_daily_data(),
        "universe": {"symbols": ["QQQ"]},
        "computed_fields": [
            {
                "name": "sma_fast",
                "op": "indicator.sma",
                "source": "close",
                "period": {"param_ref": "fast"},
            },
            {
                "name": "sma_slow",
                "op": "indicator.sma",
                "source": "close",
                "period": 20,
            },
        ],
        "signals": {
            "entry": {"field": "sma_fast", "op": "gt", "right_field": "sma_slow"},
            "exit": {"field": "sma_fast", "op": "le", "right_field": "sma_slow"},
        },
        "allocation": {"method": "position_state", "target_weight": 1.0},
        "fill_model": {
            "timing": "timeline",
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "enter",
                },
                {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
            ],
            "cost": {"transaction_cost": 0.0, "slippage": 0.0},
        },
        "parameter_domains": {"fast": [5, 10]},
        "risk": {"max_positions": 1, "max_gross_exposure": 1.0, "allow_short": False},
        "metadata": {"strategy_id": "strategy_run_wfa_rust_batch_probe"},
    }

    result = _wfa_runner(
        runner_mod,
        market_data={"close": close, "open": open_},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 30, "test_size": 10, "step_size": 20},
            "optimizer": {"objectives": ["sharpe"]},
        },
    ).run()

    assert result.metadata["train_backend_counts"] == {
        "signal_rust_engine_request_batch": 2
    }
    assert set(result.candidate_diagnostics["train_backend"].unique()) == {
        "signal_rust_engine_request_batch"
    }


def test_multi_candidate_wfa_fails_when_rust_batch_producer_is_missing(monkeypatch):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    bridge_mod = importlib.import_module("backtester.UnifiedBacktestRunner_backtester")

    def empty_batch(*args, **kwargs):
        return None

    monkeypatch.setattr(
        bridge_mod.UnifiedBacktestRunnerBacktester,
        "_try_run_grouped_engine_request_batch",
        empty_batch,
    )

    dates = _xnys_sessions("2023-01-02", 70)
    close = pd.DataFrame(
        {"AAA": [100.0 + idx for idx in range(len(dates))]}, index=dates
    )
    strategy_config = {
        "metadata": {"strategy_id": "missing_rust_wfa_probe"},
        "universe": {"symbols": ["AAA"]},
        "parameter_domains": {"lookback": [2, 4]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 30, "test_size": 10, "step_size": 20},
            "optimizer": {"objectives": ["sharpe"]},
        },
    )

    with pytest.raises(RuntimeError, match="unsupported_engine_request_shape"):
        runner.run()
import exchange_calendars as xcals
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest


_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from backtester.EngineRequest_backtester import build_engine_request  # noqa: E402
from tests.support.market_data_v3_fixtures import (  # noqa: E402
    seal_execution_only_v3_bundle,
)
from tests.v230_contract_oracle import logical_rows_hash  # noqa: E402


_BUNDLE_ROOT = Path(tempfile.mkdtemp(prefix="lo2cin4bt-wfa-bundles-"))
atexit.register(shutil.rmtree, _BUNDLE_ROOT, True)


def _wfa_runner(runner_mod, *, market_data, strategy_config, wfa_config):
    request = build_engine_request(
        strategy_config,
        request_id="test:wfa:market_data",
        run_scope="single",
    )
    bundle = seal_execution_only_v3_bundle(
        market_data=market_data,
        engine_request=request,
        output_root=_BUNDLE_ROOT,
        connector_id="wfa_test_fixture_v1",
    )
    return runner_mod.UnifiedPortfolioWFARunner(
        market_data_bundle=bundle,
        strategy_config=strategy_config,
        wfa_config=wfa_config,
        artifact_output_dir=Path(
            tempfile.mkdtemp(prefix="candidate-artifacts-", dir=_BUNDLE_ROOT)
        ),
    )

def test_wfa_shell_preserves_unified_engine_flag():
    config_mod = importlib.import_module("backtester.StrategyRunConfig_backtester")
    loader_mod = importlib.import_module(
        "validation_workflow.ConfigLoader_validation_workflow"
    )

    normalized = config_mod.normalize_wfa_run_config(
        {
            "schema_version": "wfa_run",
            "engine": "unified_portfolio",
            "strategy_run_path": "workspace/runs/backtest_fixture.json",
            "platform": {"workflow_id": "walk_forward_analysis"},
            "windowing": {"mode": "rolling", "target_window_count": 3},
            "optimizer": {"objectives": ["sharpe"]},
            "acceptance": {},
            "outputs": {"selected_optimum": True},
        }
    )

    runtime_config = loader_mod.ConfigLoader._wfa_config_from_strategy_run(normalized)

    assert normalized["engine"] == "unified_portfolio"
    assert runtime_config["engine"] == "unified_portfolio"

@pytest.mark.golden
def test_phase4_wfa_scans_620_candidates_as_compact_bounded_batches(monkeypatch):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    bridge_mod = importlib.import_module("backtester.UnifiedBacktestRunner_backtester")
    dates = _xnys_sessions("2023-01-02", 40)
    close = pd.DataFrame(
        {"QQQ": [100.0 + index * 0.1 for index in range(len(dates))]},
        index=dates,
    )
    strategy_config = {
        "metadata": {"strategy_id": "phase4_wfa_620_probe"},
        "universe": {"symbols": ["QQQ"]},
        "parameter_domains": {
            "entry_drop_pct": {
                "type": "range",
                "start": 2.0,
                "end": 5.0,
                "step": 0.1,
            },
            "hold_bars": {"type": "range", "start": 1, "end": 20, "step": 1},
        },
        "computed_fields": [
            {"name": "fast_ma", "op": "indicator.sma", "source": "close", "period": 2},
            {"name": "slow_ma", "op": "indicator.sma", "source": "close", "period": 10},
        ],
        "signals": {
            "entry": {
                "field": "fast_ma",
                "op": "crosses_above",
                "right_field": "slow_ma",
            },
            "exit": {
                "field": "fast_ma",
                "op": "crosses_below",
                "right_field": "slow_ma",
            },
            "target_weight": 1.0,
        },
        "allocation": {"method": "position_state"},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "enter",
                },
                {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
            ],
            "rust_batch_chunk_size": 10,
            "cost": {"transaction_cost": 0.0, "slippage": 0.0},
        },
    }
    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close, "open": close},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"train_size": 20, "test_size": 5, "step_size": 5}},
    )
    calls = []

    def fake_matrix_batch(self, **kwargs):
        del self
        variants = list(kwargs["variants"])
        calls.append((kwargs["result_materialization"], len(variants)))
        output_dir = Path(kwargs["export_config"]["output_dir"])
        output_dir.mkdir(parents=True, exist_ok=True)
        index_path = output_dir / "fake_candidate_detail_index.parquet"
        index_path.touch()
        return (
            [],
            [
                {
                    "strategy_id": item["candidate_id"],
                    "result_materialization": "summary_only",
                }
                for item in variants
            ],
            [str(index_path)],
        )

    monkeypatch.setattr(
        bridge_mod.UnifiedBacktestRunnerBacktester,
        "try_run_rust_matrix_batch",
        fake_matrix_batch,
    )
    candidates = runner._candidate_configs()
    rows = runner._run_candidate_summaries_with_rust(
        candidates=candidates,
        market_data=runner.market_data,
        run_id_base="phase4_wfa_620",
        run_scope="validation_train_window",
        evaluation_start=dates[0],
        evaluation_end=dates[-1],
    )

    assert len(candidates) == 620
    assert rows is not None and len(rows) == 620
    assert calls == [("summary_only", 10)] * 62
    assert len({row["strategy_id"] for row in rows}) == 620

def test_unified_portfolio_wfa_requires_positive_oos_for_acceptance():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    dates = _xnys_sessions("2024-01-02", 45)
    close = pd.DataFrame(
        {
            "AAA": [100.0 + idx for idx in range(25)]
            + [125.0 - idx * 2 for idx in range(20)]
        },
        index=dates,
    )
    strategy_config = {
        "metadata": {"strategy_id": "negative_oos_probe"},
        "universe": {"symbols": ["AAA"]},
        "computed_fields": [],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "allocation": {"method": "fixed_weights", "weights": {"AAA": 1.0}},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }
    result = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 20, "test_size": 10, "step_size": 20},
            "optimizer": {"objectives": ["sharpe"]},
            "acceptance": {"min_oos_sharpe": 0.0, "require_positive_oos": True},
        },
    ).run()

    assert bool(result.selected_optimum["accepted"].iloc[0]) is False
    assert result.selected_optimum["review_status"].iloc[0] == "Review"


def test_walk_forward_engine_routes_multi_asset_config_to_unified_runner(
    monkeypatch, tmp_path
):
    config_mod = importlib.import_module(
        "validation_workflow.ConfigLoader_validation_workflow"
    )
    engine_mod = importlib.import_module(
        "validation_workflow.WalkForwardEngine_validation_workflow"
    )
    schedule = xcals.get_calendar("XNYS").schedule.loc["2023-01-01":].iloc[:70]
    dates = pd.DatetimeIndex(schedule.index)
    close = pd.DataFrame(
        {
            "Time": dates,
            "AAA": [100.0 + idx * 0.3 for idx in range(len(dates))],
            "BBB": [
                120.0 - idx * 0.1 + max(0, idx - 35) * 0.7 for idx in range(len(dates))
            ],
        }
    )
    close_path = tmp_path / "close.csv"
    close.to_csv(close_path, index=False)
    field_paths = {}
    for field in ("open", "high", "low", "close"):
        field_path = tmp_path / f"{field}.csv"
        close.to_csv(field_path, index=False)
        field_paths[field] = {"path": str(field_path), "time_column": "Time"}
    volume_path = tmp_path / "volume.csv"
    pd.DataFrame(
        {
            "Time": dates,
            "AAA": [1.0] * len(dates),
            "BBB": [1.0] * len(dates),
        }
    ).to_csv(volume_path, index=False)
    field_paths["volume"] = {"path": str(volume_path), "time_column": "Time"}
    labels = dates.strftime("%Y-%m-%d").tolist()
    opens = schedule["open"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").tolist()
    closes = schedule["close"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").tolist()
    timeline_path = tmp_path / "execution_timeline.csv"
    pd.DataFrame(
        {
            "Time": labels,
            "external_execution_sequence": range(len(labels)),
            "bar_open_timestamp": opens,
            "bar_close_timestamp": closes,
            "available_timestamp": closes,
            "session_label": labels,
        }
    ).to_csv(timeline_path, index=False)
    authority_rows = []
    for label, opened, closed in zip(labels, schedule["open"], schedule["close"]):
        opened_utc = opened.tz_convert("UTC")
        closed_utc = closed.tz_convert("UTC")
        authority_rows.append(
            {
                "calendar_id": "XNYS",
                "session_label": label,
                "open_timestamp": opened_utc.isoformat().replace("+00:00", "Z"),
                "close_timestamp": closed_utc.isoformat().replace("+00:00", "Z"),
                "session_kind": "half_day"
                if closed_utc.tz_convert("America/New_York").hour < 16
                else "full",
            }
        )
    authority_fields = [
        {
            "name": "calendar_id",
            "arrow_type": "utf8",
            "nullable": False,
            "semantic_role": "calendar_identity",
        },
        {
            "name": "session_label",
            "arrow_type": "utf8",
            "nullable": False,
            "semantic_role": "official_session_label",
        },
        {
            "name": "open_timestamp",
            "arrow_type": "timestamp_ns_utc",
            "nullable": False,
            "semantic_role": "session_open",
        },
        {
            "name": "close_timestamp",
            "arrow_type": "timestamp_ns_utc",
            "nullable": False,
            "semantic_role": "session_close",
        },
        {
            "name": "session_kind",
            "arrow_type": "utf8",
            "nullable": False,
            "semantic_role": "session_kind",
        },
    ]
    authority_table = pa.Table.from_arrays(
        [
            pa.array([row["calendar_id"] for row in authority_rows], type=pa.string()),
            pa.array(
                [row["session_label"] for row in authority_rows], type=pa.string()
            ),
            pa.array(
                pd.to_datetime(
                    [row["open_timestamp"] for row in authority_rows], utc=True
                ),
                type=pa.timestamp("ns", tz="UTC"),
            ),
            pa.array(
                pd.to_datetime(
                    [row["close_timestamp"] for row in authority_rows], utc=True
                ),
                type=pa.timestamp("ns", tz="UTC"),
            ),
            pa.array([row["session_kind"] for row in authority_rows], type=pa.string()),
        ],
        schema=pa.schema(
            [
                pa.field("calendar_id", pa.string(), nullable=False),
                pa.field("session_label", pa.string(), nullable=False),
                pa.field(
                    "open_timestamp", pa.timestamp("ns", tz="UTC"), nullable=False
                ),
                pa.field(
                    "close_timestamp", pa.timestamp("ns", tz="UTC"), nullable=False
                ),
                pa.field("session_kind", pa.string(), nullable=False),
            ]
        ),
    )
    authority_path = tmp_path / "session_windows_xnys.parquet"
    pq.write_table(authority_table, authority_path)
    authority_hash = logical_rows_hash(authority_rows, authority_fields)
    file_time_domain = {
        **field_paths,
        "execution_timeline": {
            "path": str(timeline_path),
            "time_column": "Time",
        },
        "session_windows": [
            {
                "session_label": label,
                "open_timestamp": opened,
                "close_timestamp": closed,
            }
            for label, opened, closed in zip(labels, opens, closes)
        ],
        # File-backed OHLCV now declares the same typed execution contract as
        # every other source; the Rust ingress must not infer it from legacy
        # timeline/session fields.
        "execution_stream": {
            "stream_id": "execution_daily",
            "role": "execution",
            "source": {"kind": "external", "provider_id": "file"},
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
                "partial_final_bar_policy": "omit",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "external_execution_sequence_column": "external_execution_sequence",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
                "availability_policy": "bar_close",
            },
        },
        "session_window_authority": {
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": authority_hash,
            "table_path": str(authority_path),
        },
    }
    output_dir = tmp_path / "wfa_outputs"
    config_payload = {
        "wfa_config": {
            "workflow_id": "walk_forward_analysis",
            "engine": "unified_portfolio",
            "run_id": "managed_unified_probe",
            "windowing": {"train_size": 30, "test_size": 10, "step_size": 20},
            "optimizer": {"objectives": ["sharpe"]},
            "outputs": {"output_dir": str(output_dir), "candidate_diagnostics": True},
        },
        "dataloader": {"source": "multi_asset"},
        "backtester": {
            "strategy_mode": "multi_asset_portfolio",
            "market_data": {"close": {"path": str(close_path), "time_column": "Time"}},
            "strategy_run_config": {
                "schema_version": "strategy_run",
                "platform": {
                    "strategy_mode_id": "multi_asset_portfolio",
                    "strategy_profile_id": "selection_timing_portfolio",
                    "workflow_id": "walk_forward_analysis",
                },
                "data": {
                    **_typed_daily_data("file"),
                    **file_time_domain,
                },
                "universe": {"symbols": ["AAA", "BBB"]},
                "parameter_domains": {"lookback": [2, 4]},
                "computed_fields": [
                    {
                        "name": "momentum",
                        "op": "indicator.momentum",
                        "source": "close",
                        "period": {"param_ref": "lookback"},
                    }
                ],
                "rebalance": {"trigger": {"op": "calendar.every_session"}},
                "selection": {
                    "eligible": {"field": "close", "op": "gt", "value": 0},
                    "rank_by": "momentum",
                    "rank_order": "desc",
                    "top_n": 1,
                },
                "allocation": {"method": "equal_weight", "position_limit": 1.0},
                "fill_model": {
                    "timing": "signal_close_for_next_bar",
                    "price": "close_to_close",
                    "cost": {"transaction_cost": 0.0, "slippage": 0.0},
                },
                "risk": {
                    "max_positions": 1,
                    "max_gross_exposure": 1.0,
                    "allow_short": False,
                },
                "outputs": {"equity_curve": True},
                "metadata": {"strategy_id": "managed_unified_wfa_probe"},
            },
        },
        "metricstracker": {},
    }
    config_path = tmp_path / "wfa_config.json"
    config_path.write_text("{}", encoding="utf-8")
    document = config_mod.FrozenConfigDocument(config_path, b"{}", b"{}")
    config_data = config_mod.WFAConfigData(
        config_payload, str(config_path), config_mod.FrozenWfaConfig(document, document),
    )

    strategy_run_config = config_payload["backtester"]["strategy_run_config"]
    request = build_engine_request(
        strategy_run_config,
        request_id="test:wfa:managed_engine",
        run_scope="single",
    )
    execution_close = close.set_index("Time")
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": execution_close},
        engine_request=request,
        output_root=tmp_path / "market_data_bundle",
        connector_id="managed_wfa_test_fixture_v1",
    )
    loader_mod = importlib.import_module("autorunner.DataLoader_autorunner")
    monkeypatch.setattr(
        loader_mod.DataLoaderAutorunner,
        "load_market_data_bundle",
        lambda self, engine_request, **kwargs: bundle,
    )

    result = engine_mod.WalkForwardEngine(config_data).run()

    assert result["contract_audit"]["runtime"] == "unified_portfolio_wfa"
    assert result["metadata"]["row_contract"] == "selected_optimum_per_window"
    assert result["selected_optimum"]["wfa_row_type"].unique().tolist() == [
        "selected_optimum"
    ]
    assert any(
        path.endswith("_selected_optimum.parquet") for path in result["exported_files"]
    )


def test_unified_portfolio_wfa_exporter_bounds_long_run_id(tmp_path):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    exporter_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFAExporter_validation_workflow"
    )
    result = runner_mod.UnifiedPortfolioWFAResult(
        selected_optimum=pd.DataFrame({"window_id": [1], "objective": ["sharpe"]}),
        candidate_diagnostics=pd.DataFrame({"window_id": [1], "rank": [1]}),
        window_backtests=[],
        metadata={"row_contract": "selected_optimum_per_window"},
    )

    paths = exporter_mod.UnifiedPortfolioWFAExporter(
        result=result,
        output_dir=tmp_path,
        run_id="wfa_" + ("very_long_strategy_identifier_" * 10),
    ).export()

    assert paths
    assert all(len(Path(path).name) <= 120 for path in paths)


def test_unified_portfolio_wfa_exporter_separates_selected_and_diagnostics(tmp_path):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    exporter_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFAExporter_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "export_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2, 4]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }
    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"train_size": 35, "test_size": 10, "step_size": 20}},
    ).run()

    paths = exporter_mod.UnifiedPortfolioWFAExporter(
        result=result,
        output_dir=tmp_path,
        run_id="wfa_unified_probe",
    ).export()

    assert any(path.endswith("_selected_optimum.parquet") for path in paths)
    assert any(path.endswith("_candidate_diagnostics.parquet") for path in paths)
    metadata_path = next(path for path in paths if path.endswith("_metadata.json"))
    metadata = exporter_mod.load_unified_wfa_metadata(metadata_path)
    assert metadata["row_contract"] == "selected_optimum_per_window"
    assert metadata["legacy_grid_detected"] is False


def test_unified_portfolio_wfa_reuses_same_oos_backtest_across_objectives(monkeypatch):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    call_sizes = []

    def fake_rust_candidates(
        self,
        *,
        candidates,
        market_data,
        run_id_base,
        run_scope,
        evaluation_start,
        evaluation_end,
    ):
        del run_id_base, run_scope, evaluation_start, evaluation_end
        size = len(market_data["close"].index)
        call_sizes.append(size)
        dates = market_data["close"].index
        results = []
        for candidate in candidates:
            equity = pd.DataFrame(
                {
                    "Time": dates,
                    "Session_label": self.execution_timeline.reindex(dates)[
                        "session_label"
                    ]
                    .astype(str)
                    .tolist(),
                    "Equity_value": [
                        100.0 + idx - (2.0 if idx > 0 and idx % 5 == 0 else 0.0)
                        for idx in range(len(dates))
                    ],
                    "Portfolio_return": [0.0]
                    + [0.01 for _ in range(max(len(dates) - 1, 0))],
                    "Turnover": [0.0 for _ in dates],
                    "Trade_cost": [0.0 for _ in dates],
                    "Selected_count": [1 for _ in dates],
                    "Gross_exposure": [1.0 for _ in dates],
                    "Cash_weight": [0.0 for _ in dates],
                    "Weight_AAA": [1.0 for _ in dates],
                    "Contribution_AAA": [0.0]
                    + [0.01 for _ in range(max(len(dates) - 1, 0))],
                }
            )
            candidate_config = dict(candidate.get("config") or {})
            candidate_config["strategy_id"] = candidate["candidate_id"]
            results.append(
                SimpleNamespace(
                    strategy_id=candidate["candidate_id"],
                    config=candidate_config,
                    equity_curve=equity,
                    rebalance_audit=pd.DataFrame(),
                    risk_gate_events=pd.DataFrame(),
                    validation_report={"accounting_fast_path": "rust_test_double"},
                )
            )
        return results

    monkeypatch.setattr(
        runner_mod.UnifiedPortfolioWFARunner,
        "_run_candidates_with_rust",
        fake_rust_candidates,
    )

    strategy_config = {
        "metadata": {"strategy_id": "cached_oos_probe"},
        "universe": {"symbols": ["AAA"]},
        "computed_fields": [],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "allocation": {"method": "fixed_weights", "weights": {"AAA": 1.0}},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }
    result = _wfa_runner(
        runner_mod,
        market_data={"close": _market_data()["close"][["AAA"]]},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
            "optimizer": {"objectives": ["sharpe", "calmar"]},
        },
    ).run()

    assert result.metadata["window_count"] == 3
    assert call_sizes.count(35) == result.metadata["window_count"]
    assert call_sizes.count(10) == result.metadata["window_count"]
    assert len(call_sizes) == result.metadata["window_count"] * 2
    assert set(result.selected_optimum["objective"].unique().tolist()) == {
        "sharpe",
        "calmar",
    }
    assert len(result.window_backtests) == result.metadata["window_count"] * 2
    first_window_ids = [
        item["backtest_id"]
        for item in result.window_backtests
        if int(item["window_id"]) == 1
    ]
    assert len(first_window_ids) == 2
    assert len(set(first_window_ids)) == 2


def test_unified_portfolio_wfa_can_optimize_single_asset_position_state_strategy():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    dates = _xnys_sessions("2023-01-02", 80)
    close = pd.DataFrame(
        {"QQQ": [100.0 + idx * 0.2 + (idx % 11) * 0.4 for idx in range(len(dates))]},
        index=dates,
    )
    strategy_config = {
        "metadata": {"strategy_id": "single_signal_wfa_probe"},
        "universe": {"symbols": ["QQQ"]},
        "parameter_domains": {"ma_period": [2, 4]},
        "computed_fields": [
            {
                "name": "fast_ma",
                "op": "indicator.sma",
                "source": "close",
                "period": {"param_ref": "ma_period"},
            },
            {
                "name": "slow_ma",
                "op": "indicator.sma",
                "source": "close",
                "period": 8,
            },
        ],
        "signals": {
            "entry": {
                "field": "fast_ma",
                "op": "crosses_above",
                "right_field": "slow_ma",
            },
            "exit": {
                "field": "fast_ma",
                "op": "crosses_below",
                "right_field": "slow_ma",
            },
            "target_weight": 1.0,
        },
        "allocation": {"method": "position_state"},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "enter",
                },
                {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
            ],
            "cost": {"transaction_cost": 0.0, "slippage": 0.0},
        },
    }
    wfa_config = {
        "windowing": {"train_size": 30, "test_size": 10, "step_size": 20},
        "optimizer": {"objectives": ["sharpe"]},
    }

    result = _wfa_runner(
        runner_mod,
        market_data={"close": close, "open": close.copy()},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config=wfa_config,
    ).run()

    assert result.metadata["workflow"] == "walk_forward_analysis"
    assert result.metadata["candidate_count"] == 2
    assert set(result.selected_optimum["semantic_combo"].tolist()).issubset(
        {'{"ma_period": 2}', '{"ma_period": 4}'}
    )
    assert result.selected_optimum["wfa_row_type"].unique().tolist() == [
        "selected_optimum"
    ]


def test_unified_portfolio_wfa_splits_large_rust_candidate_batches(monkeypatch):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    bridge_mod = importlib.import_module("backtester.UnifiedBacktestRunner_backtester")
    dates = _xnys_sessions("2023-01-02", 40)
    close = pd.DataFrame(
        {"QQQ": [100.0 + idx * 0.2 + (idx % 7) * 0.3 for idx in range(len(dates))]},
        index=dates,
    )
    strategy_config = {
        "metadata": {"strategy_id": "bounded_wfa_probe"},
        "universe": {"symbols": ["QQQ"]},
        "parameter_domains": {"ma_period": [2, 3, 4, 5, 6]},
        "computed_fields": [
            {
                "name": "fast_ma",
                "op": "indicator.sma",
                "source": "close",
                "period": {"param_ref": "ma_period"},
            },
            {
                "name": "slow_ma",
                "op": "indicator.sma",
                "source": "close",
                "period": 10,
            },
        ],
        "signals": {
            "entry": {
                "field": "fast_ma",
                "op": "crosses_above",
                "right_field": "slow_ma",
            },
            "exit": {
                "field": "fast_ma",
                "op": "crosses_below",
                "right_field": "slow_ma",
            },
            "target_weight": 1.0,
        },
        "allocation": {"method": "position_state"},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "enter",
                },
                {
                    "signal": "exit",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "exit",
                },
            ],
            "rust_batch_chunk_size": 2,
            "cost": {"transaction_cost": 0.0, "slippage": 0.0},
        },
    }
    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close, "open": close},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"train_size": 20, "test_size": 5, "step_size": 5}},
    )
    call_sizes = []

    def fake_matrix_batch(self, **kwargs):
        del self
        variants = list(kwargs["variants"])
        call_sizes.append(len(variants))
        return (
            [
                SimpleNamespace(strategy_id=item["config"]["strategy_id"])
                for item in variants
            ],
            [],
            [],
        )

    monkeypatch.setattr(
        bridge_mod.UnifiedBacktestRunnerBacktester,
        "try_run_rust_matrix_batch",
        fake_matrix_batch,
    )
    candidates = runner._candidate_configs()
    results = runner._run_candidates_with_rust(
        candidates=candidates,
        market_data=runner.market_data,
        run_id_base="bounded_wfa",
        run_scope="validation_train_window",
        evaluation_start=dates[0],
        evaluation_end=dates[-1],
    )

    assert call_sizes == [2, 2, 1]
    assert results is not None
    assert len(results) == 5
    assert all(
        result.strategy_id.startswith(
            "bounded_wfa_probe:walk_forward_analysis:ma_period_"
        )
        for result in results
    )


@pytest.mark.golden
def test_unified_portfolio_wfa_treats_fixed_policy_as_rolling_validation():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "fixed_policy_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "computed_fields": [],
        "rebalance": {"trigger": {"op": "calendar.month_start"}},
        "allocation": {"method": "fixed_weights", "weights": {"AAA": 0.5, "BBB": 0.5}},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }
    wfa_config = {
        "windowing": {"train_size": 30, "test_size": 10, "step_size": 25},
        "optimizer": {"objectives": ["sharpe"]},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config=wfa_config,
    ).run()

    assert result.metadata["workflow"] == "rolling_validation"
    assert result.metadata["candidate_count"] == 1
    assert result.selected_optimum["workflow"].unique().tolist() == [
        "rolling_validation"
    ]
    assert result.selected_optimum["semantic_combo"].unique().tolist() == [
        '{"policy": "fixed"}'
    ]
    assert result.window_backtests
    assert {
        item["oos_result"].config["metadata"]["source_workflow"]
        for item in result.window_backtests
    } == {"rolling_validation"}


def test_unified_portfolio_wfa_carries_risk_gate_counts():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "risk_gate_wfa_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2, 4]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 2,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
        "risk": {"max_positions": 1, "gate_action": "block_new_orders"},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"train_size": 35, "test_size": 10, "step_size": 20}},
    ).run()

    assert (result.selected_optimum["is_risk_gate_event_count"] > 0).any()
    assert (result.selected_optimum["oos_risk_gate_event_count"] > 0).any()
    snapshot = json.loads(result.selected_optimum["oos_portfolio_json"].iloc[0])
    assert snapshot["risk_gate_event_count"] > 0
    assert (
        snapshot["risk_gate_summary"]["event_count"]
        == snapshot["risk_gate_event_count"]
    )


def test_unified_portfolio_wfa_has_no_constraint_fallback_opt_in():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "fallback_opt_in_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [80]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
            "optimizer": {
                "objectives": ["sharpe"],
                "selection_constraints": {
                    "enabled": True,
                    "max_lookback_fraction_of_train": 0.5,
                },
            },
            "acceptance": {
                "min_oos_sharpe": -1.0,
                "min_oos_is_ratio": 0.0,
                "allow_selection_constraints_fallback_acceptance": True,
            },
        },
    ).run()
    assert result.selected_optimum.empty and not result.window_backtests
    assert all(x["reason"] == "no_eligible_candidates" for x in result.metadata["selection_outcomes"])


def test_unified_portfolio_wfa_rejects_missing_viability_evidence() -> None:
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    runner = object.__new__(runner_mod.UnifiedPortfolioWFARunner)
    runner.selection_constraints = {"enabled": True}

    with pytest.raises(ValueError, match="viability evidence"):
        runner._candidate_selection_pool(  # noqa: SLF001
            [{"candidate": {"params": {"lookback": 20}}, "metrics": {"sharpe": 1.0}}]
        )


def test_unified_portfolio_wfa_bool_strings_do_not_enable_constraints():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "bool_string_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
            "optimizer": {
                "objectives": ["sharpe"],
                "selection_constraints": {
                    "enabled": "false",
                    "max_lookback_fraction_of_train": 0.5,
                },
            },
        },
    ).run()

    assert result.metadata["selection_constraints"]["enabled"] is False


def test_unified_portfolio_wfa_fails_when_no_candidate_passes_constraints():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "fallback_honesty_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [80]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
            "optimizer": {
                "objectives": ["sharpe"],
                "selection_constraints": {
                    "enabled": True,
                    "max_lookback_fraction_of_train": 0.5,
                },
            },
            "acceptance": {"min_oos_sharpe": -1.0, "min_oos_is_ratio": 0.0},
        },
    ).run()
    assert result.selected_optimum.empty and not result.window_backtests
    assert all(x["reason"] == "no_eligible_candidates" for x in result.metadata["selection_outcomes"])


def test_unified_portfolio_wfa_filters_low_viability_is_candidates_before_ranking():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "viability_filter_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2, 80]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
            "optimizer": {
                "objectives": ["sharpe"],
                "selection_constraints": {
                    "enabled": True,
                    "max_lookback_fraction_of_train": 0.5,
                },
            },
        },
    ).run()

    assert result.metadata["selection_constraints"]["enabled"] is True
    assert set(result.selected_optimum["semantic_combo"].unique().tolist()) == {
        '{"lookback": 2}'
    }
    assert set(result.selected_optimum["selection_pool_count"].unique().tolist()) == {1}
    rejected = result.candidate_diagnostics[
        result.candidate_diagnostics["semantic_combo"].eq('{"lookback": 80}')
    ]
    assert not rejected.empty
    assert rejected["candidate_viability_pass"].eq(False).all()
    assert (
        rejected["candidate_viability_reasons"].str.contains("lookback_fraction").all()
    )


def test_unified_portfolio_wfa_auto_windowing_uses_parameter_domain_lookback():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    dates = _xnys_sessions("2022-01-03", 120)
    close = pd.DataFrame(
        {
            "AAA": [100.0 + idx * 0.3 for idx in range(len(dates))],
            "BBB": [100.0 + idx * 0.1 for idx in range(len(dates))],
        },
        index=dates,
    )
    strategy_config = {
        "metadata": {"strategy_id": "auto_window_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {
            "lookback": {"type": "range", "start": 10, "end": 30, "step": 10}
        },
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"size_mode": "auto", "target_window_count": 3}},
    ).run()

    assert result.metadata["windowing"]["size_mode"] == "auto"
    assert result.metadata["windowing"]["strategy_max_lookback"] == 30
    assert result.metadata["windowing"]["effective_train_size"] >= 60
    assert result.metadata["windowing"]["auto_indicators"]["min_train_size"] >= 60


def test_unified_portfolio_wfa_full_grid_budget_policy_is_reported():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "full_grid_budget_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2, 4]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={"windowing": {"train_size": 35, "test_size": 10, "step_size": 20}},
    ).run()

    assert result.metadata["candidate_budget_policy"] == "full_grid"
    assert result.metadata["candidate_budget_method"] == "full_grid"
    assert result.metadata["candidate_budget_seed"] is None
    assert result.selected_optimum["candidate_budget_policy"].unique().tolist() == [
        "full_grid"
    ]
    assert result.selected_optimum["candidate_budget_method"].unique().tolist() == [
        "full_grid"
    ]


def test_unified_portfolio_wfa_manual_ratio_windowing_is_reported():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "budget_one_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {"lookback": [2, 4, 6]},
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config={
            "windowing": {
                "size_mode": "ratio",
                "train_ratio": 0.5,
                "test_ratio": 0.2,
                "step_size": 7,
            },
            "optimizer": {"objectives": ["sharpe"]},
        },
    ).run()

    assert result.metadata["windowing"]["size_mode"] == "manual_ratio"
    assert result.metadata["windowing"]["sizing_source"] == "input_ratios"
    assert result.metadata["windowing"]["effective_train_size"] == 45
    assert result.metadata["windowing"]["effective_test_size"] == 18
    assert result.metadata["windowing"]["effective_step_size"] == 7





def _intraday_market_data():
    dates = pd.date_range("2023-01-02 09:30", periods=12, freq="h")
    close = pd.DataFrame(
        {
            "AAA": [100.0 + idx * 0.2 for idx in range(len(dates))],
            "BBB": [105.0 + idx * 0.1 for idx in range(len(dates))],
        },
        index=dates,
    )
    return {"close": close}


def _typed_daily_data(provider: str = "synthetic") -> dict:
    return {
        "provider": provider,
        "start_date": "2020-01-01",
        "end_date": "2024-01-01",
        "bar_time": {
            "schema_version": "bar_time_contract.v1",
            "contract_id": "lo2cin4bt.bar_time_contract.v1",
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
                "session_scope": "regular",
                "session_label_policy": "exchange_local_date",
                "non_session_bar_policy": "reject",
            },
            "timestamp_model": {
                "time_standard": "UTC",
                "precision": "nanosecond",
                "clock": "historical_available_time",
                "ordering": (
                    "available_time_then_event_time_then_external_execution_sequence"
                    "_then_lifecycle_stage_then_stream_id_then_source_sequence"
                ),
            },
            "price_model": {
                "price_basis": "split_dividend_adjusted",
                "corporate_action_policy": "provider_applied",
            },
            "streams": [
                {
                    "stream_id": "execution_daily",
                    "role": "execution",
                    "source": {"kind": "external", "provider_id": provider},
                    "bar_spec": {
                        "aggregation": "time",
                        "step": 1,
                        "unit": "day",
                        "price_type": "last",
                        "alignment": "session_open",
                    },
                    "timestamp_semantics": {
                        "timestamp_convention": "bar_close",
                        "interval_boundary": "left_open_right_closed",
                        "bar_open_time_column": "bar_open_timestamp",
                        "bar_close_time_column": "bar_close_timestamp",
                        "available_time_column": "available_timestamp",
                        "session_label_column": "session_label",
                        "availability_policy": "bar_close",
                    },
                }
            ],
        },
        "stream_binding": {
            "execution_stream_id": "execution_daily",
            "decision_stream_id": "execution_daily",
        },
    }


def test_unified_portfolio_wfa_exports_selected_optimum_per_window():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "unified_wfa_probe"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {
            "lookback": {"type": "range", "start": 2, "end": 4, "step": 2}
        },
        "computed_fields": [
            {
                "name": "momentum",
                "op": "indicator.momentum",
                "source": "close",
                "period": {"param_ref": "lookback"},
            }
        ],
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "selection": {
            "eligible": {"field": "close", "op": "gt", "value": 0},
            "rank_by": "momentum",
            "rank_order": "desc",
            "top_n": 1,
        },
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }
    wfa_config = {
        "windowing": {"train_size": 35, "test_size": 10, "step_size": 20},
        "optimizer": {"objectives": ["sharpe"]},
    }

    result = _wfa_runner(
        runner_mod,
        market_data=_market_data(),
        strategy_config=_canonical_strategy_config(strategy_config),
        wfa_config=wfa_config,
    ).run()

    assert result.metadata["workflow"] == "walk_forward_analysis"
    assert result.metadata["row_contract"] == "selected_optimum_per_window"
    assert result.metadata["candidate_count"] == 2
    assert result.metadata["candidate_budget_policy"] == "full_grid"
    assert result.metadata["candidate_budget_method"] == "full_grid"
    assert result.metadata["candidate_budget_seed"] is None
    assert result.selected_optimum["wfa_row_type"].unique().tolist() == [
        "selected_optimum"
    ]
    assert result.selected_optimum.groupby(["window_id", "objective"]).size().max() == 1
    assert set(result.selected_optimum["candidate_count"].unique().tolist()) == {2}
    assert set(
        result.selected_optimum["candidate_budget_policy"].unique().tolist()
    ) == {"full_grid"}
    assert set(
        result.selected_optimum["candidate_budget_method"].unique().tolist()
    ) == {"full_grid"}
    assert result.selected_optimum["candidate_budget_seed"].isna().all()
    assert {"accepted", "review_status", "acceptance_reasons", "oos_is_ratio"}.issubset(
        result.selected_optimum.columns
    )
    assert "oos_portfolio_json" in result.selected_optimum.columns
    assert {
        "is_risk_gate_event_count",
        "oos_risk_gate_event_count",
        "oos_risk_gate_summary_json",
    }.issubset(result.selected_optimum.columns)
    assert set(
        result.selected_optimum["oos_risk_gate_event_count"].unique().tolist()
    ) == {0}
    portfolio_snapshot = json.loads(
        result.selected_optimum["oos_portfolio_json"].iloc[0]
    )
    assert portfolio_snapshot["asset_count"] == 2
    assert portfolio_snapshot["allocation"]
    assert portfolio_snapshot["contribution"]
    assert portfolio_snapshot["risk_gate_event_count"] == 0
    assert set(result.candidate_diagnostics["wfa_row_type"].unique().tolist()) == {
        "candidate_diagnostic"
    }
    assert result.window_backtests
    first_window_backtest = result.window_backtests[0]
    assert first_window_backtest["backtest_id"].startswith("wfa_window_001_sharpe_")
    assert first_window_backtest["oos_result"].strategy_id.startswith(
        "unified_wfa_probe:walk_forward_analysis:lookback_"
    )
    assert (
        first_window_backtest["oos_result"].config["metadata"]["candidate_id"]
        == first_window_backtest["oos_result"].strategy_id
    )
    assert (
        first_window_backtest["oos_result"].config["metadata"]["backtest_id"]
        == first_window_backtest["backtest_id"]
    )
    assert (
        first_window_backtest["oos_result"].config["metadata"]["source_workflow"]
        == "walk_forward_analysis"
    )
    assert first_window_backtest["oos_result"].config["metadata"]["wfa_window_id"] == 1
    assert (
        first_window_backtest["oos_result"].config["engine_run_scope"]
        == "validation_test_window"
    )
    assert first_window_backtest["oos_result"].config["engine_request_id"]
    assert len(first_window_backtest["oos_result"].config["engine_request_hash"]) == 64


@pytest.mark.parametrize("alias,top_level", [("max_candidates",False),("candidate_limit",False),("n_trials",False),("max_candidates",True),("candidate_limit",True),("n_trials",True)])
def test_unified_portfolio_wfa_legacy_budget_aliases_keep_full_grid(alias, top_level, monkeypatch):
    runner_mod = importlib.import_module("validation_workflow.UnifiedPortfolioWFARunner_validation_workflow")
    runner = runner_mod.UnifiedPortfolioWFARunner.__new__(runner_mod.UnifiedPortfolioWFARunner)
    runner.strategy_config = {"metadata": {"strategy_id": "budget_probe"}, "parameter_domains": {"lookback": [2, 4, 6, 8, 10]}}
    runner.wfa_config = {"optimizer": {"random_seed": 7, **({} if top_level else {alias: 2})}, **({alias: 2} if top_level else {})}
    runner.workflow_id = "walk_forward_analysis"
    runner.objectives = ["sharpe"]
    runner._warmup_projection_evidence = []
    window = {"train_start": 1, "train_end": 2, "test_start": 3, "test_end": 4}
    monkeypatch.setattr(runner, "_windows", lambda: [window])
    monkeypatch.setattr(runner, "_required_warmup_sessions", lambda _: {"required_execution_sessions": 0})
    monkeypatch.setattr(runner, "_slice_market_data", lambda *a, **k: {"close": pd.DataFrame({"x": [1]})})
    monkeypatch.setattr(runner, "_evaluation_session_count", lambda *a: 1)
    monkeypatch.setattr(runner, "_evaluation_decision_bar_count", lambda *a, **k: 1)
    seen, diagnostics = [], []
    def train(**kwargs):
        seen.extend(c["params"]["lookback"] for c in kwargs["candidates"])
        return ([{"candidate": c, "metrics": {}, "viability": {}} for c in kwargs["candidates"]], "mock")
    monkeypatch.setattr(runner, "_run_train_candidates", train)
    monkeypatch.setattr(runner, "_candidate_row", lambda **kw: diagnostics.append(kw["candidate"]["params"]["lookback"]) or {})
    def stop(*args):
        raise RuntimeError("mock-stop-before-selection")
    monkeypatch.setattr(runner, "_select_candidate", stop)
    with pytest.raises(RuntimeError, match="mock-stop-before-selection"):
        runner.run()
    assert seen == [2, 4, 6, 8, 10]
    assert diagnostics == seen
    candidates = runner._candidate_configs()
    metadata = runner._candidate_budget_metadata(candidates, candidates)
    assert metadata["candidate_budget"] is None
    assert metadata["candidate_budget_applied"] is False
    assert metadata["candidate_budget_policy"] == metadata["candidate_budget_method"] == "full_grid"
    assert metadata["candidate_budget_seed"] is None



def _canonical_strategy_config(body: dict) -> dict:
    config = dict(body)
    metadata = config.get("metadata")
    if not isinstance(metadata, dict) or not str(metadata.get("strategy_id") or ""):
        raise AssertionError("Canonical WFA test config requires metadata.strategy_id")
    universe = (
        config.get("universe") if isinstance(config.get("universe"), dict) else {}
    )
    symbols = [str(item) for item in universe.get("symbols", [])]
    domains = config.get("parameter_domains")
    has_domains = isinstance(domains, dict) and bool(domains)
    has_decision_logic = bool(config.get("selection") or config.get("signals"))
    platform = {
        "strategy_mode_id": "multi_asset_portfolio",
        "strategy_profile_id": (
            "selection_timing_portfolio"
            if has_decision_logic
            else "allocation_portfolio"
        ),
        "workflow_id": (
            "walk_forward_analysis" if has_domains else "rolling_validation"
        ),
    }
    if len(symbols) == 1 and config.get("signals"):
        platform["strategy_preset_id"] = "single_asset_signal"

    config["schema_version"] = "strategy_run"
    config["platform"] = platform
    config.setdefault(
        "data",
        _typed_daily_data(),
    )
    config.setdefault("computed_fields", [])
    config.setdefault("signals", {})
    config.setdefault("selection", {})
    config.setdefault("allocation", {})
    config.setdefault("rebalance", {})
    config.setdefault("fill_model", {})
    config.setdefault(
        "risk",
        {
            "max_positions": max(1, len(symbols)),
            "max_gross_exposure": 1.0,
            "allow_short": False,
        },
    )
    config.setdefault("parameter_domains", {})
    config.setdefault("outputs", {"equity_curve": True})
    return config


def test_unified_portfolio_wfa_rejects_legacy_strategy_frequency():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "subdaily_wfa_probe"},
        "data": {"provider": "yfinance", "frequency": "1h"},
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {},
        "selection": {},
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    with pytest.raises(ValueError, match="legacy frequency fields"):
        _wfa_runner(
            runner_mod,
            market_data=_market_data(),
            strategy_config=_canonical_strategy_config(strategy_config),
            wfa_config={},
        )


@pytest.mark.parametrize(
    ("decision_unit", "periods", "train_size", "test_size", "min_warmup_sessions"),
    [
        ("week", 60, 20, 10, 5),
        ("month", 260, 80, 50, 40),
    ],
)
@pytest.mark.golden
def test_calendar_decision_wfa_warmup_spans_completed_periods_and_runs(
    decision_unit: str,
    periods: int,
    train_size: int,
    test_size: int,
    min_warmup_sessions: int,
):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    typed_data = _typed_daily_data()
    execution = typed_data["bar_time"]["streams"][0]
    decision = json.loads(json.dumps(execution))
    decision["stream_id"] = f"decision_1{decision_unit[0]}"
    decision["role"] = "decision"
    decision["source"] = {
        "kind": "derived",
        "parent_stream_id": execution["stream_id"],
        "aggregation_engine": "shared_rust",
        "empty_bar_policy": "omit",
        "partial_first_bar_policy": "omit",
        "partial_final_bar_policy": "emit",
    }
    decision["bar_spec"] = {
        **decision["bar_spec"],
        "step": 1,
        "unit": decision_unit,
        "alignment": "calendar_period_start",
    }
    typed_data["bar_time"]["streams"].append(decision)
    typed_data["stream_binding"] = {
        "execution_stream_id": execution["stream_id"],
        "decision_stream_id": decision["stream_id"],
    }
    calendar = xcals.get_calendar("XNYS")
    dates = pd.DatetimeIndex(
        calendar.sessions_in_range("2024-01-02", "2025-12-31")[:periods]
    ).tz_localize(None)
    close = pd.DataFrame(
        {"AAA": [100.0 + index * 0.2 for index in range(len(dates))]},
        index=dates,
    )
    strategy_config = _canonical_strategy_config(
        {
            "metadata": {"strategy_id": f"{decision_unit}_warmup_probe"},
            "data": typed_data,
            "universe": {"symbols": ["AAA"]},
            "computed_fields": [
                {
                    "name": f"{decision_unit}_sma",
                    "op": "indicator.sma",
                    "source": "close",
                    "period": {"param_ref": "fast"},
                }
            ],
            "signals": {
                "entry": {
                    "field": "close",
                    "op": "gt",
                    "right_field": f"{decision_unit}_sma",
                },
                "exit": {
                    "field": "close",
                    "op": "le",
                    "right_field": f"{decision_unit}_sma",
                },
            },
            "allocation": {"method": "position_state", "target_weight": 1.0},
            "parameter_domains": {"fast": [2, 3]},
            "fill_model": {
                "timing": "timeline",
                "actions": [
                    {
                        "signal": "entry",
                        "offset_bars": 1,
                        "price": "open",
                        "action": "enter",
                    },
                    {
                        "signal": "exit",
                        "offset_bars": 1,
                        "price": "open",
                        "action": "exit",
                    },
                ],
                "cost": {"transaction_cost": 0.0, "slippage": 0.0},
            },
        }
    )
    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=strategy_config,
        wfa_config={
            "windowing": {
                "train_size": train_size,
                "test_size": test_size,
                "step_size": test_size,
            },
            "optimizer": {"objectives": ["total_return"]},
        },
    )
    first_window = runner._windows()[0]  # pylint: disable=protected-access
    warmup = runner._required_warmup_sessions(  # pylint: disable=protected-access
        first_window["test_start"]
    )

    assert warmup["projection_method"] == f"calendar_{decision_unit}_span"
    assert warmup["strategy_max_lookback_bars"] == 3
    assert warmup["available_decision_bars_or_periods"] >= 3
    assert warmup["required_execution_sessions"] >= min_warmup_sessions
    assert warmup["complete"] is True

    result = runner.run()
    first_oos = result.window_backtests[0]["oos_result"]
    trades = first_oos.rebalance_trades
    test_start = pd.Timestamp(result.selected_optimum.iloc[0]["test_start"])
    test_end = pd.Timestamp(result.selected_optimum.iloc[0]["test_end"])

    assert execution["bar_spec"]["unit"] == "day"
    assert decision["bar_spec"]["unit"] == decision_unit
    assert result.metadata["annualization"]["basis"] == "session_close_projection"
    assert result.metadata["warmup_projection"][1]["projection_method"] == (
        f"calendar_{decision_unit}_span"
    )
    assert result.metadata["train_backend_counts"] == {
        "signal_rust_engine_request_batch": len(result.window_backtests)
    }
    assert result.metadata["derived_bar_cache_evidence"][0]["enabled"] is True
    assert result.metadata["derived_bar_cache_evidence"][0]["build_count"] == 1
    assert result.metadata["derived_bar_cache_evidence"][0]["candidate_count"] == 2
    assert trades.empty is False
    fill_times = pd.to_datetime(trades["Time"], utc=True)
    assert fill_times.min() > test_start.tz_localize("UTC")
    assert fill_times.max() <= test_end.tz_localize("UTC")


@pytest.mark.parametrize("derived_decision", [False, True])
def test_unified_portfolio_wfa_accepts_typed_subdaily_without_normalizing_timestamps(
    derived_decision: bool,
):
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    typed_data = _typed_daily_data()
    execution = typed_data["bar_time"]["streams"][0]
    execution["stream_id"] = "execution_1m"
    execution["bar_spec"]["unit"] = "minute"
    typed_data["stream_binding"] = {
        "execution_stream_id": "execution_1m",
        "decision_stream_id": "execution_1m",
    }
    if derived_decision:
        decision = json.loads(json.dumps(execution))
        decision["stream_id"] = "decision_5m"
        decision["role"] = "decision"
        decision["source"] = {
            "kind": "derived",
            "parent_stream_id": "execution_1m",
            "aggregation_engine": "shared_rust",
            "empty_bar_policy": "omit",
            "partial_first_bar_policy": "omit",
            "partial_final_bar_policy": "omit",
        }
        decision["bar_spec"]["step"] = 5
        typed_data["bar_time"]["streams"].append(decision)
        typed_data["stream_binding"]["decision_stream_id"] = "decision_5m"
    close = pd.DataFrame(
        {"AAA": [100.0], "BBB": [105.0]},
        index=pd.DatetimeIndex(["2024-01-02T14:31:00Z"], name="Time"),
    )
    strategy_config = _canonical_strategy_config(
        {
            "metadata": {"strategy_id": "typed_subdaily_wfa_probe"},
            "data": typed_data,
            "universe": {"symbols": ["AAA", "BBB"]},
            "parameter_domains": {},
            "selection": {},
            "allocation": {"method": "equal_weight", "position_limit": 1.0},
            "rebalance": {"trigger": {"op": "calendar.every_session"}},
            "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
        }
    )

    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=strategy_config,
        wfa_config={},
    )
    sliced = runner._slice_market_data(  # pylint: disable=protected-access
        pd.Timestamp("2024-01-02"),
        pd.Timestamp("2024-01-02"),
    )

    assert sliced["close"].index.equals(close.index)
    assert sliced["close"].index[0] == pd.Timestamp("2024-01-02T14:31:00Z")


def test_stock_margin_wfa_timeline_control_keeps_prelisting_history():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    runner = object.__new__(runner_mod.UnifiedPortfolioWFARunner)
    index = pd.date_range("2024-01-01", periods=4, tz="UTC", name="Time")
    runner.execution_timeline = pd.DataFrame(
        {"session_label": ["2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04"]},
        index=index,
    )
    runner._ordered_session_labels = list(runner.execution_timeline["session_label"])
    runner.market_data = {"timeline": runner.execution_timeline[["session_label"]].copy()}
    sliced = runner._slice_market_data(pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-04"), warmup_sessions=2)
    assert list(sliced) == ["timeline"]
    assert runner._control_frame(sliced).index.equals(index)
    assert list(sliced["timeline"]["session_label"]) == runner._ordered_session_labels


@pytest.mark.parametrize(("start", "expected_history"), [
    ("2023-04-27", "2022-03-31"),
    ("2023-05-01", "2022-04-29"),
])
def test_calendar_return_warmup_includes_thirteen_completed_month_ends(start, expected_history):
    runner_mod = importlib.import_module("validation_workflow.UnifiedPortfolioWFARunner_validation_workflow")
    runner = object.__new__(runner_mod.UnifiedPortfolioWFARunner)
    runner.strategy_config = {"computed_fields": [{"op": "indicator.calendar_return", "sampling": "month_end",
                                                   "start_lag": 12, "end_lag": 1}]}
    runner._ordered_session_labels = [x.strftime("%Y-%m-%d") for x in pd.bdate_range("2022-01-03", "2023-06-30")]
    runner._bound_decision_stream = lambda: {"stream_id": "daily", "source": {"kind": "external"}, "bar_spec": {"unit": "day"}}
    projection = runner._required_warmup_sessions(pd.Timestamp(start))
    pos = runner._ordered_session_labels.index(start)
    assert runner._ordered_session_labels[pos - projection["required_execution_sessions"]] == expected_history
    assert projection["required_completed_month_ends"] == 13
    assert projection["complete"] is True


def test_subdaily_wfa_windows_use_sessions_and_slice_preserves_warmup_events():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    typed_data = _typed_daily_data()
    execution = typed_data["bar_time"]["streams"][0]
    execution["stream_id"] = "execution_1m"
    execution["bar_spec"]["unit"] = "minute"
    decision = json.loads(json.dumps(execution))
    decision["stream_id"] = "decision_5m"
    decision["role"] = "decision"
    decision["source"] = {
        "kind": "derived",
        "parent_stream_id": "execution_1m",
        "aggregation_engine": "shared_rust",
        "empty_bar_policy": "omit",
        "partial_first_bar_policy": "omit",
        "partial_final_bar_policy": "emit",
    }
    decision["bar_spec"]["step"] = 5
    typed_data["bar_time"]["streams"].append(decision)
    typed_data["stream_binding"] = {
        "execution_stream_id": "execution_1m",
        "decision_stream_id": "decision_5m",
    }
    session_labels = _xnys_sessions("2024-01-02", 6).strftime("%Y-%m-%d")
    timestamps = pd.DatetimeIndex(
        [
            pd.Timestamp(f"{session_label}T14:31:00Z") + pd.Timedelta(minutes=minute)
            for session_label in session_labels
            for minute in range(6)
        ],
        name="Time",
    )
    close = pd.DataFrame(
        {"AAA": [100.0 + index * 0.1 for index in range(len(timestamps))]},
        index=timestamps,
    )
    strategy_config = _canonical_strategy_config(
        {
            "metadata": {"strategy_id": "typed_subdaily_window_probe"},
            "data": typed_data,
            "universe": {"symbols": ["AAA"]},
            "computed_fields": [
                {
                    "name": "fast",
                    "op": "indicator.sma",
                    "source": "close",
                    "period": 2,
                }
            ],
            "signals": {
                "entry": {"field": "close", "op": "gt", "right_field": "fast"},
                "exit": {"field": "close", "op": "le", "right_field": "fast"},
            },
            "allocation": {"method": "position_state", "target_weight": 1.0},
            "fill_model": {
                "timing": "timeline",
                "actions": [
                    {
                        "signal": "entry",
                        "offset_bars": 1,
                        "price": "open",
                        "action": "enter",
                    },
                    {
                        "signal": "exit",
                        "offset_bars": 1,
                        "price": "open",
                        "action": "exit",
                    },
                ],
                "cost": {"transaction_cost": 0.0, "slippage": 0.0},
            },
        }
    )
    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close},
        strategy_config=strategy_config,
        wfa_config={
            "windowing": {"train_size": 3, "test_size": 2, "step_size": 2},
            "optimizer": {"objectives": ["total_return"]},
        },
    )

    windows = runner._windows()  # pylint: disable=protected-access
    warmup = runner._required_warmup_sessions(  # pylint: disable=protected-access
        windows[0]["test_start"]
    )
    test_slice = runner._slice_market_data(  # pylint: disable=protected-access
        windows[0]["test_start"],
        windows[0]["test_end"],
        warmup_sessions=2,
    )

    assert len(windows) == 1
    assert warmup["projection_method"] == "typed_intraday_bar_capacity"
    assert warmup["strategy_max_lookback_bars"] == 2
    assert warmup["required_execution_sessions"] == 1
    assert warmup["complete"] is True
    assert len(test_slice["close"]) == 24
    assert test_slice["close"].index.is_unique
    assert test_slice["close"].index[0] == pd.Timestamp("2024-01-03T14:31:00Z")
    assert test_slice["close"].index[-1] == pd.Timestamp("2024-01-08T14:36:00Z")


@pytest.mark.parametrize('source_kind,step', [('external', 1), ('derived', 1), ('derived', 2)])
def test_minute_wfa_counts_decision_bars_not_sessions(source_kind, step):
    mod = importlib.import_module('validation_workflow.UnifiedPortfolioWFARunner_validation_workflow')
    runner = mod.UnifiedPortfolioWFARunner.__new__(mod.UnifiedPortfolioWFARunner)
    labels = pd.date_range('2024-01-01', periods=30, freq='D').strftime('%Y-%m-%d').tolist()
    execution = {'stream_id': 'execution_1m', 'role': 'execution', 'source': {'kind': 'external'}, 'bar_spec': {'unit': 'minute', 'step': 1}}
    decision = copy.deepcopy(execution)
    if source_kind == 'derived':
        decision.update(stream_id='decision', role='decision', source={'kind': 'derived', 'parent_stream_id': 'execution_1m', 'partial_final_bar_policy': 'omit'})
        decision['bar_spec']['step'] = step
    runner.strategy_config = {'data': {'bar_time': {'streams': [execution, decision]}, 'stream_binding': {'execution_stream_id': 'execution_1m', 'decision_stream_id': decision['stream_id']}}, 'computed_fields': [{'period': 200}]}
    runner.execution_timeline = pd.DataFrame({'session_label': [label for label in labels for _ in range(20)]})
    runner._ordered_session_labels = labels
    runner._evaluation_session_labels = labels
    runner.market_data_bundle = SimpleNamespace(read_manifest=lambda: {'execution_stream': execution})
    runner.wfa_config = {'windowing': {'size_mode': 'auto', 'target_window_count': 2}}
    start, end = pd.Timestamp(labels[2]), pd.Timestamp(labels[19])
    assert runner._evaluation_decision_bar_count(start, end) == 18 * (20 // step)
    warmup = runner._required_warmup_sessions(start)
    assert warmup['required_execution_sessions'] == 2
    assert warmup['available_decision_bars_or_periods'] == 40 // step
    assert warmup['complete'] is False
    runner._windows()
    assert runner._last_windowing_metadata['auto_indicators']['min_train_size'] == (20 if step == 1 else None)
    runner.wfa_config = {'windowing': {'size_mode': 'manual_size', 'train_size': 18, 'test_size': 2}}
    windows = runner._windows()
    assert windows[0]['train_start'] == pd.Timestamp(labels[0])
    assert windows[0]['train_end'] == pd.Timestamp(labels[17])
    # A shorter session changes only its actual contribution; pre-window rows stay excluded.
    runner.execution_timeline = runner.execution_timeline.drop(runner.execution_timeline.index[40:50])
    assert runner._evaluation_decision_bar_count(start, end) == (350 // step)


def test_daily_wfa_retains_session_count_and_auto_lookback():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    daily = {'stream_id': 'daily', 'source': {'kind': 'external'}, 'bar_spec': {'unit': 'day', 'step': 1}}
    runner.strategy_config = {'data': {'bar_time': {'streams': [daily]}, 'stream_binding': {'decision_stream_id': 'daily'}}}
    runner._evaluation_session_labels = pd.date_range('2024-01-01', periods=18).strftime('%Y-%m-%d').tolist()
    assert runner._evaluation_decision_bar_count(pd.Timestamp('2024-01-01'), pd.Timestamp('2024-01-18')) == 18
    assert runner._lookback_train_sessions(400) == 400


def test_minute_lookback_filter_uses_training_bars_for_full_and_compact(monkeypatch):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints = {'enabled': True, 'max_lookback_fraction_of_train': .6}
    monkeypatch.setattr(runner, '_strategy_max_lookback_days', lambda *args: 200)
    monkeypatch.setattr(runner, '_portfolio_snapshot', lambda _: {'active_rebalance_count': 0})
    monkeypatch.setattr(runner, '_exposure_ratio', lambda _: 0.0)
    monkeypatch.setattr(runner, '_nonzero_return_days', lambda _: 0)
    candidate = {'candidate_id': 'probe:walk_forward_analysis:fixed', 'config': {}, 'params': {}}
    full = runner._candidate_viability(candidate=candidate, train_result=SimpleNamespace(equity_curve=pd.DataFrame()), train_size=360)
    row = {'strategy_id': candidate['candidate_id'], 'cagr': .1, 'max_drawdown': -.1, 'total_return': .1, 'sharpe': 1.0, 'exposure_ratio': 0.0}
    compact = runner._compact_train_item(candidate=candidate, row=row, train_size=360)['viability']
    assert full['passed'] and compact['passed']
    assert not runner._candidate_viability(candidate=candidate, train_result=SimpleNamespace(equity_curve=pd.DataFrame()), train_size=18)['passed']


def test_unified_portfolio_wfa_rejects_subdaily_market_data_index_spacing():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    strategy_config = {
        "metadata": {"strategy_id": "subdaily_wfa_index_probe"},
        "data": _typed_daily_data("yfinance"),
        "universe": {"symbols": ["AAA", "BBB"]},
        "parameter_domains": {},
        "selection": {},
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}},
    }

    with pytest.raises(ValueError, match="index spacing"):
        _wfa_runner(
            runner_mod,
            market_data=_intraday_market_data(),
            strategy_config=_canonical_strategy_config(strategy_config),
            wfa_config={},
        )


def test_wfa_equity_contract_rejects_missing_contribution_column():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    equity = pd.DataFrame(
        {
            "Session_label": ["2024-01-02", "2024-01-03"],
            "Equity_value": [100.0, 101.0],
            "Portfolio_return": [0.0, 0.01],
            "Turnover": [0.0, 1.0],
            "Trade_cost": [0.0, 0.1],
            "Gross_exposure": [1.0, 1.0],
            "Selected_count": [1, 1],
            "Weight_AAA": [1.0, 1.0],
        }
    )

    with pytest.raises(ValueError, match="missing Contribution columns"):
        runner_mod.UnifiedPortfolioWFARunner._validated_equity_contract(equity)


def _market_data():
    calendar = xcals.get_calendar("XNYS")
    dates = pd.DatetimeIndex(
        calendar.sessions_in_range("2023-01-01", "2023-06-30")[:90]
    ).tz_localize(None)
    close = pd.DataFrame(
        {
            "AAA": [100.0 + idx * 0.4 for idx in range(len(dates))],
            "BBB": [
                130.0 - idx * 0.15 + max(0, idx - 45) * 0.8 for idx in range(len(dates))
            ],
        },
        index=dates,
    )
    return {"close": close}


def _xnys_sessions(start: str, periods: int) -> pd.DatetimeIndex:
    calendar = xcals.get_calendar("XNYS")
    start_timestamp = pd.Timestamp(start)
    sessions = calendar.sessions_in_range(
        start_timestamp,
        start_timestamp + pd.DateOffset(years=2),
    )
    if len(sessions) < periods:
        raise AssertionError("XNYS fixture range does not contain enough sessions")
    return pd.DatetimeIndex(sessions[:periods]).tz_localize(None)


def test_wfa_equity_contract_rejects_nan_instead_of_treating_it_as_zero():
    runner_mod = importlib.import_module(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow"
    )
    equity = pd.DataFrame(
        {
            "Session_label": ["2024-01-02", "2024-01-03"],
            "Equity_value": [100.0, 101.0],
            "Portfolio_return": [0.0, 0.01],
            "Turnover": [0.0, float("nan")],
            "Trade_cost": [0.0, 0.1],
            "Gross_exposure": [1.0, 1.0],
            "Selected_count": [1, 1],
            "Weight_AAA": [1.0, 1.0],
            "Contribution_AAA": [0.0, 0.01],
        }
    )

    with pytest.raises(ValueError, match="invalid numeric values in Turnover"):
        runner_mod.UnifiedPortfolioWFARunner._validated_equity_contract(equity)


def test_cash_wfa_native_train_item_uses_verified_metrics_and_constraints():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner=object.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints={"enabled":True,"min_is_active_rebalances":2,"min_is_exposure_ratio":0.5,"min_is_nonzero_return_days":2,"max_lookback_fraction_of_train":0.9}
    candidate={"candidate_id":"cash:walk_forward_analysis:base","config":{},"params":{}}
    perf={"candidate_id":candidate["candidate_id"],"time_unit":252,"risk_free_rate":0.04,"metrics":{"Annualization":{"schema_version":"metrics_annualization.v1","periods_per_year":252,"risk_free_rate_annual":0.04},"Total_return":0.2,"Sharpe":1.1,"Calmar":0.7,"Max_drawdown":-0.1},"wfa_viability":{"schema_version":"cash_wfa_viability.v1","active_executed_session_count":2,"exposure_ratio":0.75,"nonzero_return_days":2,"scored_session_count":4,"exposed_session_count":3,"activity_semantics":"distinct_scored_sessions_with_executed_fills","exposure_semantics":"session_close_position_or_executed_fill","returns_semantics":"native_session_close_returns_excluding_first_anchor"}}
    child={"Backtest_id":candidate["candidate_id"],"cash_performance":perf}
    item=runner._cash_train_item(candidate,child,10)
    assert item["metrics"]=={"total_return":0.2,"sharpe":1.1,"calmar":0.7,"max_drawdown":-0.1}
    assert item["viability"]["passed"] and item["cash_child"] is child
    bad=copy.deepcopy(child)
    bad["cash_performance"]["wfa_viability"].pop("nonzero_return_days")
    with pytest.raises(ValueError,match="viability"):
        runner._cash_train_item(candidate,bad,10)
    bad=copy.deepcopy(child)
    bad["cash_performance"]["wfa_viability"]["active_executed_session_count"]=1
    assert not runner._cash_train_item(candidate,bad,10)["viability"]["passed"]
    flat=copy.deepcopy(child)
    flat["cash_performance"]["metrics"].update(Total_return=0.0,Sharpe=None,Calmar=None,Max_drawdown=0.0)
    flat_item=runner._cash_train_item(candidate,flat,10)
    assert flat_item["metrics"]["sharpe"] is None and flat_item["metrics"]["calmar"] is None
    candidate['config'] = {'computed_fields': [{'period': 200}]}
    runner.selection_constraints['max_lookback_fraction_of_train'] = .6
    assert runner._cash_train_item(candidate, child, 360)['viability']['passed']
    assert not runner._cash_train_item(candidate, child, 18)['viability']['passed']
    bad=copy.deepcopy(child)
    bad["cash_performance"]["wfa_viability"]["nonzero_return_days"]=5
    with pytest.raises(ValueError,match="viability"):
        runner._cash_train_item(candidate,bad,10)


def test_calendar_return_gate_uses_scored_sessions_not_warmup():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner._ordered_session_labels = [x.strftime("%Y-%m-%d") for x in pd.bdate_range("2021-01-01", "2024-02-01")]
    runner.selection_constraints = {"enabled": True, "min_is_active_rebalances": 0, "min_is_exposure_ratio": 0,
                                    "min_is_nonzero_return_days": 0, "max_lookback_fraction_of_train": .45}
    candidate = {"candidate_id": "cash:walk_forward_analysis:base", "params": {"lag": 12}, "config": {
        "computed_fields": [{"op": "indicator.calendar_return", "sampling": "month_end", "start_lag": {"param_ref": "lag"}}]}}
    perf = {"candidate_id": candidate["candidate_id"], "time_unit": 252, "risk_free_rate": .04,
            "metrics": {"Annualization": {"schema_version": "metrics_annualization.v1", "periods_per_year": 252, "risk_free_rate_annual": .04},
                        "Total_return": .2, "Sharpe": 1.1, "Calmar": .7, "Max_drawdown": -.1},
            "wfa_viability": {"schema_version": "cash_wfa_viability.v1", "active_executed_session_count": 2,
                "exposure_ratio": .5, "nonzero_return_days": 2, "scored_session_count": 300, "exposed_session_count": 150,
                "activity_semantics": "distinct_scored_sessions_with_executed_fills", "exposure_semantics": "session_close_position_or_executed_fill",
                "returns_semantics": "native_session_close_returns_excluding_first_anchor"}}
    child = {"Backtest_id": candidate["candidate_id"], "cash_performance": perf,
             "native_request": {"workflow": {"run_scope": "validation_train_window", "window": {"start": "2022-01-03", "end": "2023-12-29"}}}}
    item = runner._cash_train_item(candidate, child, 1000)
    assert item["viability"]["max_lookback"] > 200
    assert "lookback_fraction_above_0.45" in item["viability"]["reasons"]


def test_perpetual_native_wfa_selection_projection_and_gates(monkeypatch):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints = {'enabled': True, 'min_is_active_rebalances': 2, 'min_is_exposure_ratio': .5, 'min_is_nonzero_return_days': 2, 'max_lookback_fraction_of_train': 0}
    native = {'schema_version': 'perpetual_wfa_viability.v1', 'active_executed_session_count': 5, 'exposed_session_count': 7, 'scored_session_count': 9, 'exposure_ratio': 7 / 9, 'nonzero_return_days': 7, 'activity_semantics': 'distinct_scored_sessions_with_executed_fills', 'exposure_semantics': 'session_close_position_or_executed_fill', 'returns_semantics': 'native_session_close_returns_excluding_first_anchor'}
    summary = {'actual_fills': 5, 'valuation_boundary_contract': 'source_cut_before_later_open.v1', 'wfa_viability': native}
    full = SimpleNamespace(account_model='usdt_perpetual', native_result={'summary': summary}, artifact_paths={}, fills=[1]*5)
    compact = SimpleNamespace(account_model='usdt_perpetual', result_materialization='summary_only', native_summary=summary)
    candidate = {'candidate_id': 'probe:walk_forward_analysis:fixed', 'config': {}, 'params': {}}
    first = runner._candidate_viability(candidate=candidate, train_result=full, train_size=9)
    second = runner._candidate_viability(candidate=candidate, train_result=compact, train_size=9)
    assert first == second and first['passed']
    assert (first['active_rebalance_count'], first['exposure_ratio'], first['nonzero_return_days']) == (5, 7/9, 7)
    assert runner._portfolio_snapshot(full)['active_rebalance_count'] == 5
    runner._metrics_annualization = {}
    performance = {'periods_per_year': 365, 'risk_free_rate_annual': .04, 'valuation_projection': 'last_account_equity_per_source_session_with_opening_cash_anchor.v1'}
    row = {'strategy_id': candidate['candidate_id'], 'result_type': 'usdt_perpetual', '_native_summary': summary, '_native_performance': performance, 'total_return': .1, 'sharpe': 1.0, 'calmar': .5, 'max_drawdown': -.2}
    assert runner._compact_train_item(candidate=candidate, row=row, train_size=9)['viability'] == first
    monkeypatch.setattr(runner, '_metrics', lambda *args, **kwargs: {})
    full.equity_curve = pd.DataFrame()
    assert runner._train_item(candidate=candidate, train_result=full, train_size=9, evaluation_start=None, evaluation_end=None)['viability'] == first
    for key, threshold, reason in [('min_is_active_rebalances', 6, 'is_active_rebalances_below_6'), ('min_is_exposure_ratio', .9, 'is_exposure_ratio_below_0.9'), ('min_is_nonzero_return_days', 8, 'is_nonzero_return_days_below_8')]:
        runner.selection_constraints.update(min_is_active_rebalances=0, min_is_exposure_ratio=0, min_is_nonzero_return_days=0)
        runner.selection_constraints[key] = threshold
        assert reason in runner._candidate_viability(candidate=candidate, train_result=full, train_size=9)['reasons']
    legacy = SimpleNamespace(account_model='usdt_perpetual', result_materialization='summary_only', native_summary={'actual_fills': 0})
    with pytest.raises(ValueError, match='native.*evidence'):
        runner._candidate_viability(candidate=candidate, train_result=legacy, train_size=9)
    runner.selection_constraints['enabled'] = False
    assert runner._candidate_viability(candidate=candidate, train_result=legacy, train_size=9)['active_rebalance_count'] is None
    zero = copy.deepcopy(summary)
    zero['actual_fills'] = 0
    zero['wfa_viability'].update(active_executed_session_count=0, exposed_session_count=0, exposure_ratio=0.0, nonzero_return_days=0)
    compact.native_summary = zero
    assert runner._candidate_viability(candidate=candidate, train_result=compact, train_size=9)['active_rebalance_count'] == 0
    for mutate in ('marker', 'schema', 'semantics', 'count', 'ratio', 'ratio_type', 'missing'):
        bad = copy.deepcopy(summary)
        if mutate == 'marker':
            bad.pop('valuation_boundary_contract')
        if mutate == 'schema':
            bad['wfa_viability']['schema_version'] = 'wrong'
        if mutate == 'semantics':
            bad['wfa_viability']['exposure_semantics'] = 'wrong'
        if mutate == 'count':
            bad['wfa_viability']['active_executed_session_count'] = True
        if mutate == 'ratio':
            bad['wfa_viability']['exposure_ratio'] = .1
        if mutate == 'ratio_type':
            bad['wfa_viability']['exposure_ratio'] = str(7 / 9)
        if mutate == 'missing':
            bad.pop('wfa_viability')
        compact.native_summary = bad
        with pytest.raises(ValueError):
            runner._portfolio_snapshot(compact)
    runner._validate_perpetual_selection_requirements({'enabled': True, 'min_is_active_rebalances': 1}, False)
    with pytest.raises(ValueError, match='as-of'):
        runner._validate_perpetual_selection_requirements({}, True)



def test_cash_wfa_training_processes_all_chunks_without_replaying_selected(monkeypatch,tmp_path):
    import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as mod
    from types import SimpleNamespace
    runner=object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir=tmp_path
    runner.market_data_bundle=object()
    runner.selection_constraints={"enabled":False}
    runner._cash_train_batches=[]
    candidates=[{"candidate_id":f"cash:walk_forward_analysis:a_{v}","config":{},"params":{"a":v}} for v in range(5)]
    monkeypatch.setattr(runner,"_rust_batch_chunk_size",lambda **_:2)
    monkeypatch.setattr(runner,"_candidate_engine_config",lambda c,**_: {"strategy_id":c["candidate_id"]})
    monkeypatch.setattr(runner,"_candidate_engine_request",lambda c,**_: {"id":c["candidate_id"],"request_hash":c["candidate_id"]})
    checked=[]
    monkeypatch.setattr(mod,"preflight_execution_capability",lambda request,**kw:checked.append(kw["candidate_count"]))
    batches=[]
    from dataclasses import dataclass
    @dataclass
    class Record:
        value: int = 1
    class Bridge:
        def try_run_rust_matrix_batch(self,**kw):
            batches.append(kw)
            return ([{"Backtest_id":v["candidate_id"],"engine_request_hash":v["candidate_id"],"cash_performance":{},"cash_native_validation":{},"cash_ledger_result":Record(),"cash_valuation_result":Record()} for v in kw["variants"]],[{} for _ in kw["variants"]],[])
    monkeypatch.setattr(mod,"UnifiedBacktestRunnerBacktester",Bridge)
    monkeypatch.setattr(runner,"_cash_train_item",lambda c,child,size:{"candidate":c,"cash_child":child,"train_result":None})
    items,backend=runner._run_cash_train_candidates(candidates,{},10,1,None,None)
    assert checked==[2,2,1] and [len(b["variants"]) for b in batches]==[2,2,1]
    assert [i["candidate"]["candidate_id"] for i in items]==[c["candidate_id"] for c in candidates]
    assert all(runner._train_retention(item)=="full" for item in items)
    assert runner._train_retention({"native_summary_only":True})=="summary_only"
    assert len({b["export_config"]["output_dir"] for b in batches})==3 and backend=="rust_cash_account"
    monkeypatch.setattr(runner,"_cash_result_adapter",lambda child:SimpleNamespace(cash_child=child))
    selected=runner._materialize_selected_train_result(selected=items[0],train_data={},train_size=10,window_id=1,evaluation_start=None,evaluation_end=None)
    assert selected["train_result"].cash_child==items[0]["cash_child"] and len(batches)==3
def test_allocation_search_batch_uses_exact_candidate_requests():
    import copy
    import json
    from pathlib import Path
    import pytest
    from backtester.PerpetualBenchmark_backtester import primary_config
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search, materialize_wfa_allocation_candidate
    from backtester.EngineRequest_backtester import build_engine_request, strategy_run_from_engine_request, engine_request_hash
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    root = Path(__file__).resolve().parents[1]
    base = primary_config(json.loads((root / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json").read_text(encoding="utf-8")))
    search = {"target": "allocation", "candidates": [
        {"id": "baseline", "weights": {"VTI": .3, "AVUV": .1, "VXUS": .2, "SGOL": .2, "DBMF": .2}},
        {"id": "equal", "weights": {"VTI": .2, "AVUV": .2, "VXUS": .2, "SGOL": .2, "DBMF": .2}}]}
    template, checked = prepare_wfa_allocation_search(base, search)
    template["platform"]["workflow_id"] = "walk_forward_analysis"
    requests, variants = [], []
    for name in ("baseline", "equal"):
        config = materialize_wfa_allocation_candidate(template, checked, name)
        params = {"allocation_profile": name}
        request = build_engine_request(config, run_scope="validation_train_window", resolved_parameters=params,
            window={"history_start": "2020-01-01", "start": "2021-01-01", "end": "2021-12-31"})
        candidate_id = request["strategy"]["strategy_id"]
        portfolio = UnifiedBacktestRunnerBacktester._portfolio_config_from_normalized(strategy_run_from_engine_request(request))
        portfolio.update(strategy_id=candidate_id, resolved_params=params, engine_request_id=request["request_id"],
                         engine_request_hash=request["request_hash"], _allocation_search_request=request,
                         _allocation_search_target={"target": "allocation"})
        requests.append(request)
        variants.append({"candidate_id": candidate_id, "config": portfolio})
    runner = UnifiedBacktestRunnerBacktester()
    actual = runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=variants)
    assert actual == requests and actual[0]["request_hash"] != actual[1]["request_hash"]
    assert actual[0]["strategy"]["decision_plan"]["allocation"]["weights"] != actual[1]["strategy"]["decision_plan"]["allocation"]["weights"]
    changed = copy.deepcopy(variants)
    changed[1]["config"]["allocation"]["weights"]["VTI"] = .9
    with pytest.raises(ValueError, match="differs beyond weights"):
        runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=changed)
    changed = copy.deepcopy(variants)
    altered = changed[1]["config"]["_allocation_search_request"]
    altered["data_requirements"]["start_date"] = "2010-01-01"
    altered["request_hash"] = engine_request_hash(altered)
    changed[1]["config"]["engine_request_hash"] = altered["request_hash"]
    with pytest.raises(ValueError):
        runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=changed)
    changed = copy.deepcopy(variants)
    for item in changed:
        item["config"]["_allocation_search_request"] = None
    with pytest.raises(ValueError, match="exact request or target is invalid"):
        runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=changed)


def test_allocation_search_pair_materialization_and_exact_action_requests():
    import copy
    import json
    from pathlib import Path
    import pytest
    from backtester.PerpetualBenchmark_backtester import primary_config
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search
    from backtester.EngineRequest_backtester import build_engine_request, strategy_run_from_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner

    root = Path(__file__).resolve().parents[1]
    base = primary_config(json.loads((root / "backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json").read_text(encoding="utf-8")))
    search = {"target": "action", "action_index": 0, "candidates": [
        {"id": "full", "weights": {"SPY": 1, "QQQ": -1}}, {"id": "half", "weights": {"SPY": .5, "QQQ": -.5}}]}
    template, checked = prepare_wfa_allocation_search(base, search)
    template["platform"]["workflow_id"] = "walk_forward_analysis"
    wfa = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    wfa.strategy_config = template
    wfa.workflow_id = "walk_forward_analysis"
    wfa.source_context = {"allocation_search": checked}
    candidates = wfa._candidate_configs()
    assert [item["config"]["fill_model"]["actions"][0]["weights"]["SPY"] for item in candidates] == [1, .5]
    requests, variants = [], []
    for candidate in candidates:
        request = build_engine_request(candidate["config"], run_scope="validation_train_window", resolved_parameters=candidate["params"],
            window={"history_start": "2020-01-01", "start": "2021-01-01", "end": "2021-12-31"})
        portfolio = UnifiedBacktestRunnerBacktester._portfolio_config_from_normalized(strategy_run_from_engine_request(request))
        portfolio.update(strategy_id=candidate["candidate_id"], resolved_params=candidate["params"], engine_request_id=request["request_id"],
                         engine_request_hash=request["request_hash"], _allocation_search_request=request,
                         _allocation_search_target={"target": "action", "action_index": 0})
        requests.append(request)
        variants.append({"candidate_id": candidate["candidate_id"], "config": portfolio})
    runner = UnifiedBacktestRunnerBacktester()
    assert runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=variants) == requests
    altered = copy.deepcopy(variants)
    altered[1]["config"]["execution"]["actions"][0]["weights"]["SPY"] = .8
    with pytest.raises(ValueError, match="differs beyond weights"):
        runner._resolved_engine_requests_for_variants(engine_request=requests[0], variants=altered)


def test_allocation_search_does_not_change_fixed_or_scalar_candidate_ids():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    wfa = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    wfa.workflow_id = "walk_forward_analysis"
    wfa.source_context = {}
    wfa.strategy_config = {"metadata": {"strategy_id": "example"}, "parameter_domains": {}}
    assert wfa._candidate_configs()[0]["candidate_id"] == "example:walk_forward_analysis:fixed"
    wfa.strategy_config["parameter_domains"] = {"length": {"type": "set", "values": [10, 20]}}
    assert [item["candidate_id"] for item in wfa._candidate_configs()] == [
        "example:walk_forward_analysis:length_10", "example:walk_forward_analysis:length_20"]


def test_saved_bound_cash_wfa_keeps_prestart_history_out_of_scoring():
    """Focused saved-bundle regression; does not run financial execution."""
    from dataloader.market_data_bundle import MarketDataBundleV3
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    rid = "20261103_90ad8ecd0649"
    root = _REPO_ROOT / "outputs/app"
    registry_path = root / "run_registry" / f"{rid}.json"
    if not registry_path.exists():
        pytest.skip("saved acceptance bundle unavailable")
    registry = json.loads(registry_path.read_text(encoding="utf8"))
    snapshot = root / "run_snapshots" / rid
    manifest = snapshot / "market_data_bundle" / registry["market_data_bundle_id"] / "manifest.json"
    bundle = MarketDataBundleV3.open(manifest)
    request = json.loads((snapshot / "bound_engine_request.json").read_text(encoding="utf8"))
    config = ConfigLoader().load_config(str(_REPO_ROOT / "backtester/contracts/strategy/examples/wfa-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"))
    workflow = copy.deepcopy(config.wfa_config)
    workflow["windowing"] = {"mode":"rolling", "size_mode":"auto", "target_window_count":2, "train_ratio":.5, "test_ratio":.25}
    runner = UnifiedPortfolioWFARunner(market_data_bundle=bundle, strategy_config=config.backtester_config["strategy_run_config"], wfa_config=workflow,
        bound_source_context={"engine_request":request, "bundle_id":bundle.bundle_id, "content_hash":bundle.content_hash})
    windows = runner._windows()
    assert runner._ordered_session_labels[0] == "2020-12-24"
    assert runner._evaluation_session_labels[0] == "2021-01-04"
    assert runner._evaluation_interval_metadata["warmup_excluded_from_scoring"] is True
    assert len(windows) == 2 and windows[0]["test_end"] < windows[1]["test_start"]
    sliced = runner._slice_market_data(windows[0]["train_start"], windows[0]["train_end"], warmup_sessions=1)
    assert str(runner.execution_timeline.loc[sliced["close"].index, "session_label"].iloc[0]) == "2020-12-31"


def test_c1_native_null_and_selection_outcomes(monkeypatch):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints = {'enabled':False}
    runner._metrics_annualization = {}
    monkeypatch.setattr(runner, '_candidate_viability', lambda **_: {'passed':True})
    candidate = {'candidate_id':'probe:walk_forward_analysis:fixed','params':{},'config':{}}
    row = {'strategy_id':candidate['candidate_id'],'result_type':'usdt_perpetual','_native_summary':{},
        '_native_performance':{'periods_per_year':365,'risk_free_rate_annual':.04,'valuation_projection':'native'},
        'total_return':0.0,'sharpe':None,'calmar':None,'max_drawdown':0.0}
    item = runner._compact_train_item(candidate=candidate,row=row,train_size=9)
    assert item['metrics']['sharpe'] is None and item['metrics']['calmar'] is None
    for value in ('bad',float('nan'),float('inf'),True):
        with pytest.raises(ValueError):
            runner._compact_train_item(candidate=candidate,row={**row,'sharpe':value},train_size=9)
    good={'candidate':candidate,'metrics':{'sharpe':1.0},'viability':{'passed':True}}
    assert runner._select_candidate([item,good],'sharpe')['metrics']['sharpe']==1.0
    with pytest.raises(Exception, match='no_rankable_candidates') as exc:
        runner._select_candidate([item], 'sharpe')
    assert exc.type.__name__ == '_NoSelectionOutcome'
    with pytest.raises(ValueError, match='missing sharpe'):
        runner._native_perpetual_metrics({'Total_return':0.,'Calmar':None,'Max_drawdown':0.}, {'total_return':'Total_return','sharpe':'Sharpe','calmar':'Calmar','max_drawdown':'Max_drawdown'})


def test_c1_skips_rejected_window_and_fixed_policy_runs_without_ranking(monkeypatch):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner=object.__new__(UnifiedPortfolioWFARunner)
    runner.workflow_id='walk_forward_analysis'
    runner.objectives=['sharpe']
    runner.selection_constraints={'enabled':True}
    runner.wfa_config={}
    for attr,value in {'_warmup_projection_evidence':[],'_derived_bar_cache_evidence':[],'_last_windowing_metadata':{},'_evaluation_interval_metadata':{},'_metrics_annualization':{},'_candidate_artifact_indexes':[],'_native_train_batches':[],'_cash_train_batches':[],'source_context':{}}.items():
        setattr(runner,attr,value)
    runner.market_data_bundle=SimpleNamespace(bundle_id='bundle',content_hash='seal',manifest_path='manifest')
    windows=[{'train_start':n,'train_end':n,'test_start':n,'test_end':n} for n in (1,2)]
    candidate={'candidate_id':'probe:walk_forward_analysis:fixed','params':{},'config':{}}
    def viability(passed): return {'passed':passed,'reasons':['passed' if passed else 'is_exposure_ratio_below_0.05'],'active_rebalance_count':1,'exposure_ratio':.1 if passed else 61/1454,'nonzero_return_days':1,'max_lookback':1}
    monkeypatch.setattr(runner,'_windows',lambda:windows)
    monkeypatch.setattr(runner,'_candidate_configs',lambda:[candidate])
    monkeypatch.setattr(runner,'_candidate_budget_metadata',lambda *a:{})
    monkeypatch.setattr(runner,'_required_warmup_sessions',lambda _: {'required_execution_sessions':0})
    monkeypatch.setattr(runner,'_slice_market_data',lambda *a,**k:{'close':pd.DataFrame({'x':[1]})})
    monkeypatch.setattr(runner,'_evaluation_decision_bar_count',lambda *a:1)
    def train(**kw):
        result=SimpleNamespace(equity_curve=pd.DataFrame({'v':[1]}),validation_report={})
        return ([{'candidate':candidate,'metrics':{'sharpe':None if kw['window_id']==1 else 1.0},'viability':viability(kw['window_id']!=1),'train_result':result}], 'mock')
    monkeypatch.setattr(runner,'_run_train_candidates',train)
    monkeypatch.setattr(runner,'_candidate_row',lambda **k:{'window_id':k['window_id'],'viability':k['viability']})
    monkeypatch.setattr(runner,'_materialize_selected_train_result',lambda **k:k['selected'])
    calls=[]
    def oos(**kw):
        calls.append(kw['evaluation_start'])
        return {'result':SimpleNamespace(equity_curve=pd.DataFrame({'v':[1]})), 'metrics':{'sharpe':1.0}}
    monkeypatch.setattr(runner,'_oos_result_for_candidate',oos)
    monkeypatch.setattr(runner,'_window_backtest_id',lambda **kw:'mock')
    monkeypatch.setattr(runner,'_tag_window_backtest_result',lambda *a,**k:None)
    monkeypatch.setattr(runner,'_portfolio_snapshot',lambda _:{})
    monkeypatch.setattr(runner,'_selected_row',lambda **kw:{'window_id':kw['window_id'],'objective':kw['objective']})
    output=runner.run()
    assert calls==[2] and list(output.selected_optimum.window_id)==[2]
    assert output.metadata['selection_outcomes'][0]['reason']=='no_eligible_candidates'
    windows[:]=[windows[0]]
    calls.clear()
    rejected=runner.run()
    assert rejected.selected_optimum.empty and not calls and not rejected.candidate_diagnostics.empty
    assert {'window_id','objective','linked_backtest_run_id','linked_backtest_id'} <= set(rejected.selected_optimum.columns)
    runner.workflow_id='rolling_validation'
    runner.selection_constraints={'enabled':True}
    calls.clear()
    output=runner.run()
    assert calls==[1] and output.metadata['selection_outcomes'][0]['status']=='fixed_policy'
    assert runner._acceptance(objective='sharpe',train_metrics={'sharpe':None},oos_metrics={'sharpe':1.0})['review_status']=='Review'
    monkeypatch.setattr(runner,'_risk_gate_summary',lambda _: {'event_count':0})
    selected={'candidate':candidate,'metrics':{'sharpe':None},'viability':viability(False),'train_result':None,'fixed_policy':True}
    actual=UnifiedPortfolioWFARunner._selected_row(runner,window_id=1,window=windows[0],objective='sharpe',selected=selected,test_result=None,oos_metrics={'sharpe':1.0},candidate_count=1,total_candidate_count=1,candidate_budget_metadata={},workflow='rolling_validation')
    assert actual['selection_rank'] is None and actual['selection_metric'] is None and actual['selection_source']=='fixed_policy' and actual['review_status']=='Review'


def test_cash_native_summary_is_preserved_and_bound_to_projection(monkeypatch,tmp_path):
    import hashlib
    from tests.test_zero_fill_portfolio_contract import zero_portfolio
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    payload=zero_portfolio()
    summary={'available':True,'completed_count':0,'winning_count':0,'open_count':0,'completed_net_realized_atoms':'0','net_source':'original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1'}
    payload['trade_summary']=summary
    events=tmp_path/'events.bin'
    events.write_bytes(b'events')
    financial_hash=hashlib.sha256(events.read_bytes()).hexdigest()
    artifacts={'financial_events':{'schema_version':'cash_financial_events.v1','path':str(events),'sha256':financial_hash}}
    for key in ('fill_lineage','execution_projection'):
        path=tmp_path/f'{key}.parquet'
        pd.DataFrame({'record_kind':pd.Series([],dtype='str')}).to_parquet(path)
        manifest=tmp_path/f'{key}.json'
        value={'schema_version':f'cash_{key}.v1','run_id':'run','candidate_id':'candidate','input_key':'seal','financial_artifact_sha256':financial_hash}
        if key=='execution_projection':
            value['trade_summary']=summary
        manifest.write_text(json.dumps(value))
        artifacts[key]={'schema_version':f'cash_{key}.v1','path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'row_count':0,'manifest_path':str(manifest),'manifest_sha256':hashlib.sha256(manifest.read_bytes()).hexdigest()}
    payload['artifacts']=artifacts
    ledger=CashLedgerOnlyResult.from_rust_result(payload,expected_candidate_id='candidate')
    assert ledger.trade_summary==summary
    UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=ledger,output_root=tmp_path,expected_run_id='run')
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner=object.__new__(UnifiedPortfolioWFARunner)
    snapshot=runner._portfolio_snapshot(SimpleNamespace(account_model='cash_spot',cash_child={'cash_ledger_result':ledger,'cash_performance':{}}))
    assert snapshot['native_trade_summary']['completed_count']==0 and snapshot['native_trade_summary']['winning_count']==0
    assert CashLedgerOnlyResult.from_rust_result({k:v for k,v in payload.items() if k != 'trade_summary'},expected_candidate_id='candidate').trade_summary is None
    bad=copy.deepcopy(payload)
    bad['trade_summary']['completed_count']=1
    ledger=CashLedgerOnlyResult.from_rust_result(bad,expected_candidate_id='candidate')
    with pytest.raises(RuntimeError,match='trade summary'):
        UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=ledger,output_root=tmp_path,expected_run_id='run')


def test_wfa_contract_objectives_metadata_and_real_acceptance():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    cls = UnifiedPortfolioWFARunner
    runner = object.__new__(cls)
    runner.workflow_id = 'walk_forward_analysis'
    runner.wfa_config = {'optimizer': {'objectives': [' Sharpe ', 'CALMAR', 'total_return']},
        'acceptance': {'max_drawdown_floor':None, 'min_profit_factor':None, 'min_win_rate':None, 'min_trade_count':None,
                       'min_oos_sharpe':.4, 'min_oos_calmar':.5, 'min_oos_is_ratio':.6}}
    runner.objectives = runner._objectives()
    assert runner.objectives == ['sharpe', 'calmar', 'total_return']
    for name, label in [('sharpe','Sharpe'), ('calmar','Calmar'), ('total_return','Total Return')]:
        assert cls._objective_metric_key(name) == name
        assert cls._objective_label(name) == label
    assert runner._acceptance(objective='sharpe', train_metrics={'sharpe':1}, oos_metrics={'sharpe':.8})['accepted']
    assert not runner._acceptance(objective='sharpe', train_metrics={'sharpe':1}, oos_metrics={'sharpe':.3})['accepted']
    assert not runner._acceptance(objective='calmar', train_metrics={'calmar':1}, oos_metrics={'calmar':.4})['accepted']
    assert not runner._acceptance(objective='calmar', train_metrics={'calmar':1}, oos_metrics={'calmar':.55})['accepted']
    assert runner._acceptance(objective='calmar', train_metrics={'calmar':1}, oos_metrics={'calmar':.8})['accepted']
    runner.objectives = ['sharpe']
    metadata = runner._effective_acceptance_config()
    assert set(metadata) == {'min_oos_sharpe', 'min_oos_is_ratio'}


def test_wfa_contract_unknown_metric_never_defaults_to_sharpe():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    with pytest.raises(ValueError, match='sortino'):
        UnifiedPortfolioWFARunner._objective_metric_key('sortino')

@pytest.mark.parametrize("windowing", [
    {"mode": "expanding"}, {"size_mode": "mystery"},
    {"size_mode": "manual_size", "train_size": 10},
    {"size_mode": "manual_ratio", "train_ratio": 0.5},
])
def test_wfa_invalid_windowing_rejected(windowing):
    from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
    with pytest.raises(ValueError):
        validate_unified_wfa_config({"windowing": windowing})

@pytest.mark.parametrize("optimizer", [
    {"type": "random"},
    {"objectives": ["sharpe"], "primary_objective": "calmar"},
])
def test_wfa_invalid_optimizer_rejected(optimizer):
    from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
    with pytest.raises(ValueError):
        validate_unified_wfa_config({"optimizer": optimizer})


def test_wfa_manual_window_does_not_silently_shrink():
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner._evaluation_session_labels = pd.date_range("2023-01-01", periods=10).strftime("%Y-%m-%d").tolist()
    runner.wfa_config = {"windowing": {"train_size": 9, "test_size": 3}}
    runner.strategy_config = {}
    with pytest.raises(ValueError, match="insufficient"):
        runner._windows()


def test_wfa_selects_from_is_not_oos(monkeypatch):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.workflow_id = "walk_forward_analysis"
    runner.objectives = ["sharpe"]
    runner.selection_constraints = {"enabled": False}
    runner.wfa_config = {}
    for attr, value in {"_warmup_projection_evidence": [], "_derived_bar_cache_evidence": [], "_last_windowing_metadata": {}, "_evaluation_interval_metadata": {}, "_metrics_annualization": {}, "_candidate_artifact_indexes": [], "_native_train_batches": [], "_cash_train_batches": [], "source_context": {}}.items():
        setattr(runner, attr, value)
    runner.market_data_bundle = SimpleNamespace(bundle_id="bundle", content_hash="seal", manifest_path="manifest")
    candidates = [{"candidate_id": name, "params": {"name": name}, "config": {}} for name in ("A", "B")]
    windows = [{"train_start": n, "train_end": n, "test_start": n, "test_end": n} for n in (1, 2)]
    monkeypatch.setattr(runner, "_windows", lambda: windows)
    monkeypatch.setattr(runner, "_candidate_configs", lambda: candidates)
    monkeypatch.setattr(runner, "_candidate_budget_metadata", lambda *a: {})
    monkeypatch.setattr(runner, "_required_warmup_sessions", lambda _: {"required_execution_sessions": 0})
    monkeypatch.setattr(runner, "_slice_market_data", lambda *a, **k: {"close": pd.DataFrame({"x": [1]})})
    monkeypatch.setattr(runner, "_evaluation_decision_bar_count", lambda *a: 1)
    def train(**kw):
        scores = (2, 1) if kw["window_id"] == 1 else (1, 2)
        return ([{"candidate": c, "metrics": {"sharpe": score}, "viability": {"passed": True}, "train_result": SimpleNamespace(equity_curve=pd.DataFrame({"v": [1]}), validation_report={})} for c, score in zip(candidates, scores)], "mock")
    monkeypatch.setattr(runner, "_run_train_candidates", train)
    monkeypatch.setattr(runner, "_candidate_row", lambda **k: {})
    monkeypatch.setattr(runner, "_materialize_selected_train_result", lambda **k: k["selected"])
    oos_sign = [1]
    monkeypatch.setattr(runner, "_oos_result_for_candidate", lambda **kw: {"result": SimpleNamespace(equity_curve=pd.DataFrame({"v": [1]})), "metrics": {"sharpe": oos_sign[0] * (10 if kw["candidate"]["candidate_id"] == "B" else 1)}})
    monkeypatch.setattr(runner, "_window_backtest_id", lambda **kw: "mock")
    monkeypatch.setattr(runner, "_tag_window_backtest_result", lambda *a, **k: None)
    monkeypatch.setattr(runner, "_portfolio_snapshot", lambda _: {})
    monkeypatch.setattr(runner, "_selected_row", lambda **kw: {"winner": kw["selected"]["candidate"]["candidate_id"]})
    first = runner.run()
    oos_sign[0] = -1
    second = runner.run()
    assert first.selected_optimum.winner.tolist() == second.selected_optimum.winner.tolist() == ["A", "B"]
    assert first.metadata["research_mode"] == "is_optimization"
