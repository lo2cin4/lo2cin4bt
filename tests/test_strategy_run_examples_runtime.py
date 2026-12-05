import copy
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace
from tempfile import TemporaryDirectory, gettempdir
from runtime_contracts.windows_path_io import io_path

import pandas as pd
import exchange_calendars as xcals  # type: ignore[import-untyped]
import pytest


_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


from backtester.EngineRequest_backtester import build_engine_request  # noqa: E402
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config  # noqa: E402
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester  # noqa: E402
from dataloader.market_data_loader import market_data_spec_from_requirements  # noqa: E402


from tests.support.weight_baseline_fixtures import load_weight_config, run_weight_config
from tests.support.public_example_fixtures import daily_quotes, next_open_quotes, seal_v3_bundle_for_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    ExecutionCapabilityPreflightError, preflight_execution_capability,
)
from backtester.StrategyRunConfig_backtester import normalize_wfa_run_config


def _load_example(name: str) -> dict:
    path = _REPO_ROOT / "backtester" / "contracts" / "strategy" / "examples" / name
    return json.loads(path.read_text(encoding="utf-8"))


def _with_full_matrix_retention(config: dict) -> dict:
    out = copy.deepcopy(config)
    out.setdefault("fill_model", {})["matrix_result_retention"] = 10000
    out["fill_model"]["matrix_workers"] = 1
    return out


def _with_bounded_matrix(config: dict, *, values_per_axis: int = 2) -> dict:
    if _run_full_example_matrix():
        return _with_full_matrix_retention(config)
    out = _with_full_matrix_retention(config)
    bounded_domains = {}
    for name, spec in dict(out.get("parameter_domains") or {}).items():
        values = _domain_values(spec)[:values_per_axis]
        bounded_domains[name] = {"type": "set", "values": values}
    out["parameter_domains"] = bounded_domains
    return out


def _run_full_example_matrix() -> bool:
    return os.getenv("LO2CIN4BT_TEST_FULL_EXAMPLE_MATRIX", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "full",
    }


def _domain_values(spec) -> list:
    if isinstance(spec, list):
        return list(spec)
    if not isinstance(spec, dict):
        return []
    if isinstance(spec.get("values"), list):
        return list(spec["values"])
    if str(spec.get("type", "")).lower() == "range" or {"start", "end"}.issubset(
        spec.keys()
    ):
        start = int(spec.get("start"))
        end = int(spec.get("end"))
        step = int(spec.get("step") or 1)
        if step == 0:
            return []
        if start <= end and step > 0:
            return list(range(start, end + 1, step))
        if start >= end and step < 0:
            return list(range(start, end - 1, step))
    return []


def _frames_for_symbols(
    symbols: list[str],
    *,
    periods: int = 420,
    official_sessions: bool = False,
    calendar_id: str = "XNYS",
) -> dict[str, pd.DataFrame]:
    if official_sessions:
        if calendar_id == "CRYPTO_24_7":
            dates = pd.date_range("2020-01-02", periods=periods, freq="D")
        else:
            calendar = xcals.get_calendar(calendar_id)
            dates = pd.DatetimeIndex(
                calendar.sessions_in_range("2020-01-02", "2025-12-31")[:periods]
            ).tz_localize(None)
    else:
        dates = pd.date_range("2020-01-02", periods=periods, freq="B")
    close_values = {}
    for index, symbol in enumerate(symbols):
        if len(symbols) == 1:
            close_values[symbol] = [
                100.0 + row * 0.03 + (row % 41) * 0.6 - (row % 17) * 0.25
                for row in range(len(dates))
            ]
        else:
            base = 100.0 + 15.0 * index
            close_values[symbol] = [
                base
                + row * (0.04 + 0.01 * index)
                + ((row + index * 7) % 31) * 0.11
                + (row % 13) * 0.03
                for row in range(len(dates))
            ]
    close = pd.DataFrame(close_values, index=dates)
    return {
        "open": close * 0.995,
        "high": close * 1.01,
        "low": close * 0.99,
        "close": close,
        "volume": pd.DataFrame(1_000_000, index=dates, columns=close.columns),
    }


def _assert_portfolio_results_equal(left, right) -> None:
    assert len(left["portfolio_results"]) == len(right["portfolio_results"])
    for left_result, right_result in zip(
        left["portfolio_results"], right["portfolio_results"]
    ):
        assert left_result.config.get("resolved_params") == right_result.config.get(
            "resolved_params"
        )
        for table_name in (
            "equity_curve",
            "holdings",
            "rebalance_audit",
            "rebalance_trades",
        ):
            pd.testing.assert_frame_equal(
                getattr(left_result, table_name),
                getattr(right_result, table_name),
                check_dtype=False,
                rtol=1e-12,
                atol=1e-12,
            )


def _assert_full_result_bundle(result: dict, expected_candidates: int) -> None:
    equity_paths = [
        Path(path)
        for path in result.get("exported_files", [])
        if str(path).endswith("_equity_curve.parquet")
        and not str(path).endswith("_execution_equity_curve.parquet")
    ]
    metadata_paths = [
        Path(path)
        for path in result.get("exported_files", [])
        if str(path).endswith("_metadata.json")
    ]
    if not equity_paths:
        # The compact publication lists the canonical index once instead of
        # repeating every shared table path in the JSON/returned file list.
        index_paths = [
            Path(path) for path in result.get("exported_files", [])
            if str(path).endswith("_candidate_detail_index.parquet")
        ]
        assert len(index_paths) == 1
        index = pd.read_parquet(index_paths[0])
        assert index["candidate_id"].nunique() == expected_candidates
        assert set(index["schema_version"]) == {"candidate_detail_index.v1"}
        equity_paths = [
            Path(path) for path in index.loc[
                index["table_name"] == "equity_curve", "path"
            ].unique()
        ]
    assert len(equity_paths) == 1
    assert len(metadata_paths) == 1
    equity = pd.read_parquet(equity_paths[0], columns=["Backtest_id", "Equity_value"])
    assert equity["Backtest_id"].astype(str).nunique() == expected_candidates
    assert len(equity) >= expected_candidates
    metadata = json.loads(metadata_paths[0].read_text(encoding="utf-8"))
    assert metadata["schema_version"] == "canonical_result_bundle.v1"
    assert metadata["contract_id"] == "lo2cin4bt.canonical_result_bundle.v1"
    assert metadata["candidate_count"] == expected_candidates
    assert len(metadata["candidates"]) == expected_candidates


def _assert_next_open_timeline_config(config: dict) -> None:
    fill_model = config["fill_model"]
    assert fill_model["timing"] == "timeline"
    assert fill_model["actions"] == [
        {"signal": "entry", "offset_bars": 1, "price": "open", "action": "enter"},
        {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
    ]


def test_public_single_asset_examples_use_next_open_timeline_actions():
    for name in ("strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",):
        _assert_next_open_timeline_config(_load_example(name))


def test_matrix_result_retention_limits_exported_bundle_candidates(tmp_path):
    public_config = load_weight_config("qqq_sma_cross")
    config = _with_bounded_matrix(public_config)
    config.setdefault("fill_model", {})["matrix_result_retention"] = 2
    symbols = [str(item).upper() for item in config["universe"]["symbols"]]
    frames = _frames_for_symbols(symbols, official_sessions=True)
    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(config)
    portfolio_config["strategy_id"] = config["metadata"]["strategy_id"]
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=config,
    )
    request_config = copy.deepcopy(config)
    request_config["data"].pop("benchmark", None)
    engine_request = build_engine_request(request_config)
    from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

    market_data_bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=engine_request,
        output_root=tmp_path / "market_data_bundle",
    )

    retained_results, exported_files, matrix_summary = (
        runner._run_portfolio_variant_batch(
            variants=variants,
            market_data=frames,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            export_config={"output_dir": str(tmp_path)},
            run_id_base="retained_bundle_test",
            cache_dir=None,
            portfolio_config=portfolio_config,
        )
    )

    # Compact transport retains no full in-memory candidates; every result
    # remains in the canonical shared tables, regardless of the display limit.
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index

    assert retained_results == []
    assert matrix_summary["variant_count"] == len(variants) == 4
    assert matrix_summary["retained_result_count"] == 0
    assert matrix_summary["compact_result_count"] == 4
    metadata = matrix_summary["shared_artifact_metadata"]
    assert metadata["candidate_count"] == 4
    for row in matrix_summary["rows"]:
        indexed = load_candidate_detail_index(
            metadata, managed_root=tmp_path, candidate_id=row["backtest_id"]
        )
        assert indexed["tables"]["asset_ledger_summary"]["row_count"] == 1
    assert exported_files


def test_generic_timer_matrix_uses_rust_timeline_variant_matrix(tmp_path):
    bridge = __import__(
        "runtime_transport.rust_core_bridge", fromlist=["rust_core_available"]
    )
    if not bridge.rust_core_available():
        import pytest

        pytest.skip("Rust core is unavailable")

    dates = pd.DatetimeIndex(
        xcals.get_calendar("XNYS").sessions_in_range("2024-01-01", "2024-02-01")[:8]
    ).tz_localize(None)
    close = pd.DataFrame(
        {
            "SPY": [100.0, 101.0, 102.0, 103.0, 104.0, 105.0, 106.0, 107.0],
        },
        index=dates,
    )
    frames = {
        "open": close * 0.99,
        "high": close * 1.01,
        "low": close * 0.98,
        "close": close,
        "volume": pd.DataFrame(1_000_000, index=dates, columns=close.columns),
    }
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "calendar_event_portfolio",
            "workflow_id": "parameter_matrix",
        },
        "data": {
            "provider": "synthetic",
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
                        "source": {"kind": "external", "provider_id": "synthetic"},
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
        },
        "universe": {"symbols": ["SPY"]},
        "signals": {
            "entry": {"field": "close", "op": "gt", "value": 101.0},
            "conflict_policy": "reset_timer_on_reentry_signal",
        },
        "allocation": {"method": "fixed_weights", "weights": {"SPY": 0.0}},
        "rebalance": {"trigger": {"op": "calendar.first_session"}},
        "fill_model": {
            "timing": "timeline",
            "position_policy": {"on_entry_signal_while_holding": "reset_timer"},
            "matrix_result_retention": 1,
            "rust_batch_chunk_size": 2,
            "actions": [
                {
                    "signal": "rebalance",
                    "offset_bars": 0,
                    "price": "open",
                    "action": "set_target_weights",
                    "weights": {"SPY": 0.0},
                },
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "set_target_weights",
                    "weights": {"SPY": 1.0},
                },
                {
                    "signal": "entry",
                    "offset_bars": {"param_ref": "delay_bars"},
                    "price": "close",
                    "action": "set_target_weights",
                    "weights": {"SPY": 0.0},
                },
            ],
        },
        "parameter_domains": {"delay_bars": {"type": "set", "values": [2, 3]}},
        "metadata": {"strategy_id": "test_generic_timer_matrix"},
    }

    runner = UnifiedBacktestRunnerBacktester()
    normalized = normalize_strategy_run_config(copy.deepcopy(config))
    portfolio_config = runner._portfolio_config_from_normalized(normalized)
    portfolio_config["strategy_id"] = normalized["metadata"]["strategy_id"]
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=normalized,
    )
    engine_request = build_engine_request(normalized)
    from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

    market_data_bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=engine_request,
        output_root=tmp_path / "market_data_bundle",
    )
    portfolio_results, exported_files, matrix_summary = (
        runner._run_portfolio_variant_batch(
            variants=variants,
            market_data=frames,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            export_config={"output_dir": str(tmp_path), "rust_direct_artifacts": False},
            run_id_base="reset_timer_matrix_test",
            cache_dir=None,
            portfolio_config=portfolio_config,
        )
    )

    assert len(portfolio_results) == 2
    assert len(matrix_summary["rows"]) == 2
    assert matrix_summary["retained_result_count"] == 2
    assert matrix_summary["compact_result_count"] == 0
    # This admitted route is full materialization, not a top-N replay route.
    assert all(item.asset_ledger for item in portfolio_results)
    assert exported_files
    assert {
        item.validation_report.get("signal_producer") for item in portfolio_results
    } == {"rust_engine_request_reset_timer_batch_v1"}
    assert all(
        item.validation_report.get("accounting_fast_path")
        == "reset_timer_rust_engine_request_batch"
        for item in portfolio_results
    )
    assert all(
        item.validation_report.get("accounting_kernel") == "rust_timeline_v1"
        for item in portfolio_results
    )


def test_strategy_run_multi_asset_market_spec_preserves_external_features():
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "calendar_event_portfolio",
            "workflow_id": "single_backtest",
        },
        "metadata": {"strategy_id": "multi_asset_market_spec"},
        "data": {
            "provider": "yfinance",
            "start_date": "2024-01-01",
            "end_date": "2024-02-01",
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
                        "source": {"kind": "external", "provider_id": "yfinance"},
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
            "external_features": [
                {
                    "schema_version": "external_feature_time.v1",
                    "contract_id": "lo2cin4bt.external_feature_time.v1",
                    "feature_id": "market_breadth",
                    "source": {
                        "kind": "local_file",
                        "path": "workspace/datasets/MARKET_BREADTH_1D.csv",
                        "event_time_column": "time",
                        "available_time_column": "time",
                    },
                    "field": "close",
                    "bar_spec": {
                        "aggregation": "time",
                        "step": 1,
                        "unit": "day",
                        "price_type": "last",
                        "partial_final_bar_policy": "omit",
                    },
                    "calendar_id": "XNYS",
                    "timezone": "America/New_York",
                    "availability": {
                        "model": "explicit_column",
                        "lag": "PT0S",
                        "lag_semantics": "not_applicable_explicit_column",
                        "identity_component": "explicit_available_time",
                        "display_value": "Explicit available_timestamp column",
                        "event_time_field": "event_timestamp",
                        "available_time_field": "available_timestamp",
                        "max_age": "P1D",
                    },
                    "alignment": {
                        "destination_execution_stream_id": "execution_daily",
                        "destination_calendar_id": "XNYS",
                        "destination_timezone": "America/New_York",
                        "session_relation": "same_official_session_label",
                        "carry_policy": "forbidden",
                        "order_cutoff": {
                            "model": "explicit_utc_timestamp_evidence",
                            "timestamp_field": "order_cutoff_timestamp",
                            "destination_open_field": "destination_open_timestamp",
                            "comparison": "available_time <= order_cutoff < destination_session_open",
                        },
                        "close_action": "pre_scheduled_destination_session_close",
                        "missing_destination_close": "fail_run",
                    },
                    "validator_replay": {
                        "source": "raw_market_data_bundle_v3_tables",
                        "policy": "non_circular_recompute",
                        "evidence_fields": [
                            "source_row_id",
                            "value",
                            "event_timestamp",
                            "available_timestamp",
                            "source_session_label",
                            "destination_session_label",
                            "order_cutoff_timestamp",
                            "destination_open_timestamp",
                            "scheduled_close_timestamp",
                        ],
                    },
                }
            ],
        },
        "universe": {"symbols": ["SPY", "IEF"]},
        "signals": {
            "entry": {"field": "market_breadth", "op": "crosses_below", "value": 10}
        },
        "allocation": {"method": "fixed_weights", "weights": {"SPY": 1.0}},
        "rebalance": {"trigger": {"op": "calendar.first_session"}},
        "fill_model": {
            "timing": "timeline",
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "set_target_weights",
                    "weights": {"IEF": 1.0},
                }
            ],
        },
    }

    request = build_engine_request(copy.deepcopy(config))
    spec = market_data_spec_from_requirements(
        request["data_requirements"],
        request["strategy"]["stream_binding"],
    )

    assert spec["external_features"][0]["field"] == "close"


def test_qqq_sma_cross_weight_baseline_runs_all_variants_from_canonical_strategy_run(tmp_path):
    public_config = load_weight_config("qqq_sma_cross")
    config = _with_bounded_matrix(public_config)
    _assert_next_open_timeline_config(config)
    normalized = normalize_strategy_run_config(copy.deepcopy(config))
    assert normalized["computed_fields"] == config["computed_fields"]

    result = run_weight_config(config, tmp_path)

    assert len(result["portfolio_results"]) == (
        len(_domain_values(config["parameter_domains"]["short_ma"])) * len(_domain_values(config["parameter_domains"]["long_ma"]))
    )
    assert result["portfolio_results"][0].feature_cache["computed"] in {0, 2}
    assert (
        result["portfolio_results"][0].validation_report["execution_model"]
        == "unified_timeline_v1"
    )
    assert result["portfolio_results"][0].validation_report["accounting_backend"] in {
        "timeline",
        "rust_timeline",
    }
    assert (
        result["portfolio_results"][0].validation_report["accounting_fast_path"]
        == "signal_rust_engine_request_batch"
    )
    assert result["portfolio_results"][0].rebalance_trades.empty is False
    _assert_full_result_bundle(result, len(_domain_values(config["parameter_domains"]["short_ma"])) * len(_domain_values(config["parameter_domains"]["long_ma"])))


def test_single_asset_matrix_uses_rust_full_batch_for_all_candidates(monkeypatch, tmp_path):
    from runtime_transport import rust_core_bridge as bridge

    def forbidden_legacy_bridge(*args, **kwargs):
        raise AssertionError("canonical requests must not call the legacy signal bridge")

    monkeypatch.setattr(bridge, "run_signal_timeline_batch_via_cli", forbidden_legacy_bridge)
    config = _with_bounded_matrix(
        load_weight_config("qqq_sma_cross")
    )
    config["fill_model"]["matrix_result_retention"] = 2
    result = run_weight_config(config, tmp_path)
    # With direct artifacts disabled, all full results must survive hydration
    # and re-export. A UI retention preference must not erase source evidence.
    summary = result["portfolio_matrix_summary"]
    assert len(result["portfolio_results"]) == 4
    assert summary["variant_count"] == summary["row_count"] == 4
    assert summary["retained_result_count"] == 4
    assert summary["compact_result_count"] == 0
    assert summary["coverage"] == "all_candidates"
    assert all(item.asset_ledger for item in result["portfolio_results"])
    _assert_full_result_bundle(result, 4)


def test_matrix_result_retention_zero_keeps_summary_rows_only(tmp_path):
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index

    config = _with_bounded_matrix(
        load_weight_config("qqq_sma_cross")
    )
    config["fill_model"]["matrix_result_retention"] = 0
    managed = tmp_path / "export"
    result = run_weight_config(config, tmp_path, export_config={"output_dir": str(managed)})
    assert result["portfolio_result"] is None
    assert result["portfolio_results"] == []
    summary = result["portfolio_matrix_summary"]
    assert summary["variant_count"] == summary["row_count"] == 4
    assert summary["retained_result_count"] == 0
    assert summary["compact_result_count"] == 4
    assert all(row["result_materialization"] == "summary_only" for row in summary["rows"])
    assert result["exported_files"]
    for row in summary["rows"]:
        indexed = load_candidate_detail_index(
            summary["shared_artifact_metadata"],
            managed_root=managed, candidate_id=row["backtest_id"],
        )
        assert indexed["tables"]["asset_ledger_summary"]["row_count"] == 1


def test_unclassified_matrix_does_not_enter_summary_only_winner_replay(
    monkeypatch, tmp_path
):
    runner = UnifiedBacktestRunnerBacktester()
    variants = [
        {
            "suffix": str(index),
            "config": {
                "strategy_id": f"bounded_matrix:parameter_matrix:period_{index}",
                "resolved_params": {"period": index},
                "execution": {
                    "matrix_result_retention": 2,
                    "rust_batch_chunk_size": 3,
                },
            },
        }
        for index in range(10)
    ]
    calls = []

    def fake_rust_batch(**kwargs):
        chunk = list(kwargs["variants"])
        ids = [item["config"]["strategy_id"] for item in chunk]
        calls.append(ids)
        results = [
            SimpleNamespace(
                strategy_id=str(item["config"]["strategy_id"]),
                config=item["config"],
            )
            for strategy_id, item in zip(ids, chunk)
        ]
        rows = [
            {
                "strategy_id": str(item["config"]["strategy_id"]),
                "backtest_id": str(item["config"]["strategy_id"]),
                "semantic_combo": dict(item["config"]["resolved_params"]),
                "sharpe": float(item["config"]["resolved_params"]["period"]),
                "final_equity": 100.0,
                "total_return": 0.0,
                "cagr": 0.0,
            }
            for strategy_id, item in zip(ids, chunk)
        ]
        if kwargs.get("result_materialization") == "summary_only":
            return [], rows, []
        return results, rows, []

    monkeypatch.setattr(runner, "_try_run_portfolio_rust_batch", fake_rust_batch)
    monkeypatch.setattr(runner, "_export_portfolio_result_bundle", lambda **kwargs: [])

    retained, exported, summary = runner._run_portfolio_variant_batch(
        variants=variants,
        market_data={},
        export_config={"output_dir": str(tmp_path)},
        run_id_base="bounded_matrix",
        cache_dir=tmp_path,
        portfolio_config={},
        market_data_bundle=None,
        engine_request=None,
    )

    # No typed engine request was supplied: the admission gate cannot prove
    # summary-only support and must preserve all full candidate evidence.
    assert [len(chunk) for chunk in calls] == [10]
    expected_ids = {f"bounded_matrix:parameter_matrix:period_{i}" for i in range(10)}
    assert set(calls[0]) == {result.strategy_id for result in retained} == expected_ids
    assert exported == []
    assert summary["variant_count"] == summary["row_count"] == 10
    assert summary["retained_result_count"] == 10
    assert summary["compact_result_count"] == 0


def test_resolved_engine_requests_share_one_canonical_candidate_identity() -> None:
    runner = UnifiedBacktestRunnerBacktester()
    config = load_weight_config("qqq_sma_cross")
    request = build_engine_request(config)
    variants = [
        {
            "config": {
                "strategy_id": "legacy_python_underscore_id",
                "resolved_params": {"short_ma": 20, "long_ma": 120},
            },
            "suffix": "short_ma_20_long_ma_120",
        }
    ]

    resolved = runner._resolved_engine_requests_for_variants(
        engine_request=request,
        variants=variants,
    )[0]

    expected = (
        "qqq_daily_sma_cross_yfinance_example:parameter_matrix:long_ma_120_short_ma_20"
    )
    assert variants[0]["config"]["strategy_id"] == expected
    assert resolved["strategy"]["strategy_id"] == expected
    assert resolved["request_id"] == expected


def test_btcusdt_monthly_nth_weekday_same_session_weight_baseline_runs_full_matrix(tmp_path):
    config = _with_full_matrix_retention(
        load_weight_config("btc_calendar")
    )

    result = run_weight_config(config, tmp_path)

    assert len(result["portfolio_results"]) == 4
    assert result["portfolio_results"][0].feature_cache["computed"] == 0
    assert result["portfolio_results"][0].validation_report["status"] == "valid"
    assert (
        result["portfolio_results"][0].validation_report["execution_model"]
        == "unified_timeline_v1"
    )
    assert (
        result["portfolio_results"][0].validation_report["accounting_backend"]
        == "rust_timeline"
    )
    assert (
        result["portfolio_results"][0].validation_report["accounting_fast_path"]
        == "calendar_rust_engine_request_batch"
    )
    assert (
        result["portfolio_results"][0].validation_report["accounting_kernel"]
        == "rust_timeline_v1"
    )
    assert result["portfolio_matrix_summary"]["coverage"] == "all_candidates"
    assert result["portfolio_matrix_summary"]["compact_result_count"] == 0
    assert any(not item.rebalance_trades.empty for item in result["portfolio_results"])
    _assert_full_result_bundle(result, 4)


def test_vti_avuv_vxus_sgol_dbmf_yearly_rebalance_weight_baseline_runs(tmp_path):
    config = _with_full_matrix_retention(
        load_weight_config("fixed_allocation")
    )

    result = run_weight_config(config, tmp_path)
    portfolio_result = result["portfolio_results"][0]

    assert len(result["portfolio_results"]) == 1
    assert portfolio_result.feature_cache["computed"] == 0
    assert portfolio_result.validation_report["status"] == "valid"
    assert portfolio_result.rebalance_trades.empty is False
    assert float(portfolio_result.equity_curve["Equity_value"].iloc[-1]) > 0.0


def test_voo_gld_momentum_rotation_weight_baseline_runs(tmp_path):
    config = _with_full_matrix_retention(
        load_weight_config("momentum_rotation")
    )

    result = run_weight_config(config, tmp_path)
    portfolio_result = result["portfolio_results"][0]

    assert len(result["portfolio_results"]) == 1
    assert portfolio_result.feature_cache["computed"] == 2
    assert portfolio_result.validation_report["status"] == "valid"
    assert (
        portfolio_result.validation_report["execution_model"] == "unified_timeline_v1"
    )
    assert portfolio_result.validation_report["accounting_backend"] == "rust_daily_rank"
    assert (
        portfolio_result.validation_report["feature_producer"]
        == "rust_engine_request_daily_rank_v1"
    )
    assert (
        portfolio_result.validation_report["accounting_kernel"] == "rust_daily_rank_v1"
    )
    assert portfolio_result.rebalance_trades.empty is False
    assert float(portfolio_result.equity_curve["Equity_value"].iloc[-1]) > 0.0


def test_selection_timing_profile_weight_baseline_runs_with_authoring_defaults(tmp_path):
    config = load_weight_config("selection_timing")

    normalized = normalize_strategy_run_config(copy.deepcopy(config))
    result = run_weight_config(config, tmp_path)
    portfolio_result = result["portfolio_results"][0]

    assert normalized["platform"]["strategy_profile_id"] == "selection_timing_portfolio"
    assert normalized["allocation"]["method"] == "equal_weight"
    assert normalized["risk"]["max_positions"] == 2
    assert normalized["rebalance"]["trigger"]["op"] == "calendar.every_session"
    assert portfolio_result.validation_report["accounting_backend"] == "rust_daily_rank"
    assert portfolio_result.rebalance_trades.empty is False
    assert float(portfolio_result.equity_curve["Equity_value"].iloc[-1]) > 0.0


def test_pair_spread_profile_weight_baseline_runs_as_shared_timeline_portfolio(tmp_path):
    config = load_weight_config("pair_spread")

    normalized = normalize_strategy_run_config(copy.deepcopy(config))
    result = run_weight_config(config, tmp_path)
    portfolio_result = result["portfolio_results"][0]

    assert normalized["platform"]["strategy_profile_id"] == "pair_spread_portfolio"
    assert normalized["risk"]["allow_short"] is True
    assert portfolio_result.validation_report["status"] == "valid"
    assert (
        portfolio_result.validation_report["accounting_fast_path"]
        == "timeline_rust_engine_request_bundle"
    )
    assert portfolio_result.validation_report["profile_contract_kind"] == "pair_spread"
    assert (
        portfolio_result.validation_report["timeline_compile_kind"]
        == "explicit_actions"
    )
    assert portfolio_result.rebalance_trades.empty is False
    assert float(portfolio_result.equity_curve["Equity_value"].iloc[-1]) > 0.0


def test_multi_leg_event_profile_weight_baseline_runs_as_shared_timeline_portfolio(tmp_path):
    config = load_weight_config("multi_leg")

    normalized = normalize_strategy_run_config(copy.deepcopy(config))
    result = run_weight_config(config, tmp_path)
    portfolio_result = result["portfolio_results"][0]

    assert normalized["platform"]["strategy_profile_id"] == "multi_leg_event_portfolio"
    assert portfolio_result.validation_report["status"] == "valid"
    assert (
        portfolio_result.validation_report["accounting_fast_path"]
        == "timeline_rust_engine_request_bundle"
    )
    assert (
        portfolio_result.validation_report["profile_contract_kind"] == "multi_leg_event"
    )
    assert (
        portfolio_result.validation_report["timeline_compile_kind"]
        == "explicit_actions"
    )
    assert portfolio_result.rebalance_trades.empty is False
    assert float(portfolio_result.equity_curve["Equity_value"].iloc[-1]) > 0.0


def test_multi_leg_calendar_overlay_parameter_matrix_uses_grouped_engine_request_batch(
    tmp_path,
):
    config = _with_full_matrix_retention(
        load_weight_config("multi_leg")
    )
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["signals"]["entry"] = {
        "op": "calendar.nth_weekday_of_month",
        "months": [3, 6, 9, 12],
        "ordinal": {"param_ref": "month_week"},
        "weekday": {"param_ref": "weekday"},
    }
    config["parameter_domains"] = {
        "month_week": {"type": "set", "values": [1, 2]},
        "weekday": {"type": "set", "values": ["monday", "tuesday"]},
    }

    result = run_weight_config(config, tmp_path)

    assert len(result["portfolio_results"]) == 4
    assert len(result["portfolio_matrix_summary"]["rows"]) == 4
    assert all(
        item.validation_report["accounting_fast_path"]
        == "calendar_overlay_rust_engine_request_batch"
        for item in result["portfolio_results"]
    )
    assert all(
        item.validation_report["timeline_producer"]
        == "rust_engine_request_calendar_overlay_batch_v1"
        for item in result["portfolio_results"]
    )
    assert all(
        item.validation_report["status"] == "valid"
        for item in result["portfolio_results"]
    )


def test_daily_rank_parameter_matrix_uses_grouped_engine_request_batch(tmp_path):
    config = _with_full_matrix_retention(
        load_weight_config("momentum_rotation")
    )
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["computed_fields"][0]["period"] = {"param_ref": "momentum_period"}
    config["computed_fields"][1]["period"] = 2
    config["parameter_domains"] = {
        "momentum_period": {"type": "set", "values": [1, 2]},
    }
    symbols = [str(item).upper() for item in config["universe"]["symbols"]]
    frames = _frames_for_symbols(symbols, periods=20, official_sessions=True)
    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(config)
    portfolio_config["strategy_id"] = config["metadata"]["strategy_id"]
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=config,
    )
    request_config = copy.deepcopy(config)
    request_config["data"].pop("benchmark", None)
    engine_request = build_engine_request(request_config)
    from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

    market_data_bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=engine_request,
        output_root=tmp_path / "market_data_bundle",
    )

    results, rows, exported = runner._try_run_grouped_engine_request_batch(
        variants=variants,
        market_data_bundle=market_data_bundle,
        engine_request=engine_request,
        cache_dir=None,
        export_config={"output_dir": str(tmp_path / "result")},
        run_id_base="daily_rank_engine_request_batch_test",
    )

    assert len(results) == len(rows) == len(variants) == 2
    assert all(
        result.validation_report["accounting_fast_path"]
        == "daily_rank_rust_engine_request_batch"
        for result in results
    )
    assert all(
        result.validation_report["feature_producer"]
        == "rust_engine_request_daily_rank_batch_v1"
        for result in results
    )
    _assert_full_result_bundle({"exported_files": exported}, len(variants))


def test_execution_weight_parser_rejects_invalid_values() -> None:
    runner = UnifiedBacktestRunnerBacktester()

    with pytest.raises(ValueError, match="must be numeric"):
        runner._normalized_weight_map({"QQQ": "invalid"})
    with pytest.raises(ValueError, match="must be finite"):
        runner._normalized_weight_map({"QQQ": float("nan")})


EXAMPLES = _REPO_ROOT / "backtester/contracts/strategy/examples"
PUBLIC_STRATEGIES = sorted(EXAMPLES.glob("strategy-run-*.json"))
PUBLIC_WFA = sorted(EXAMPLES.glob("wfa-run-*.json"))


@pytest.mark.parametrize("path", PUBLIC_WFA, ids=lambda path: path.stem)
def test_public_wfa_wrapper_contract(path, tmp_path):
    config = json.loads(path.read_text(encoding="utf-8"))
    normalize_wfa_run_config(copy.deepcopy(config))
    linked = _REPO_ROOT / config["strategy_run_path"]
    relative = Path(config["strategy_run_path"])
    if relative.parent == Path("workspace/runs"):
        # Installed wrappers reference a workspace copy. Materialize the
        # shipped example in an isolated workspace, independent of user edits.
        import shutil
        linked = tmp_path / relative
        linked.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(EXAMPLES / relative.name, linked)
    else:
        assert linked.resolve().is_relative_to(EXAMPLES.resolve())
    assert linked.is_file()
    build_engine_request(json.loads(linked.read_text(encoding="utf-8")))


@pytest.mark.parametrize("path", PUBLIC_STRATEGIES, ids=lambda path: path.stem)
def test_public_strategy_execution_contract(path, record_property):
    config = json.loads(path.read_text(encoding="utf-8"))
    request = build_engine_request(config)
    preflight_execution_capability(request)
    # A tradable benchmark is a separate account. The strategy bundle retains
    # every declared reference stream, including the descriptive benchmark.
    with TemporaryDirectory(prefix="pe-", dir=io_path(Path(gettempdir()).resolve())) as scratch:
        root = Path(gettempdir()) / Path(scratch).name
        timing = request["simulation"].get("cash_quantity_capability", {}).get("execution_timing", {})
        source = next_open_quotes(request) if timing.get("mode") == "next_bar_open_proxy" else daily_quotes
        bundle = seal_v3_bundle_for_request(request, source, root / "bundle")
        result = UnifiedBacktestRunnerBacktester().run(
            engine_request=request, market_data_bundle=bundle,
            export_config={"output_dir": str(root / "results"), "rust_direct_artifacts": True},
        )
        if "perpetual_execution_spec" in request["simulation"]:
            reports = result["perpetual_result_validations"]
            assert len(reports) == request["workflow"]["combo_guard"]["selected_count"]
            assert all(report["status"] == "valid" and report["result_hash"] for report in reports)
            assert Path(result["validated_canonical_bundle_path"]).is_file()
            return
        children = result.get("cash_matrix_results", [result])
        trades = {}
        record_property("candidate_count", len(children))
        record_property("source_bundle_id", bundle.read_manifest()["bundle_id"])
        if "execution_counts" in result:
            assert len(children) == result["execution_counts"]["selected_count"]
        assert children
        for child in children:
            assert child["cash_native_validation"]["status"] == "valid"
            assert child["cash_native_validation"]["result_hash"]
            ledger = child["cash_ledger_result"]
            record = ledger.artifacts["financial_events"]
            assert Path(record["path"]).is_file()
            assert record["schema_version"] == "cash_financial_events.v1"
            assert ledger.strategy_id == child["Backtest_id"]
            assert ledger.source_bundle_id == bundle.read_manifest()["bundle_id"]
            if timing.get("mode") == "next_bar_open_proxy":
                events = pd.read_parquet(record["path"], columns=["event_kind", "canonical_payload"],
                                         filters=[("event_kind", "=", "fill")])
                fills = events.canonical_payload.map(lambda value: json.loads(value)["side"].lower()).value_counts()
                assert fills.get("buy", 0) > 0 and fills.get("sell", 0) > 0
                trades[ledger.strategy_id] = {side: int(count) for side, count in fills.items()}
        record_property("fills_by_candidate", json.dumps(trades))
        record_property("result_hashes", json.dumps([c["cash_native_validation"]["result_hash"] for c in children]))


@pytest.mark.parametrize("path", PUBLIC_STRATEGIES, ids=lambda path: path.stem)
def test_public_tradable_benchmark_contract(path):
    config = json.loads(path.read_text(encoding="utf-8"))
    declaration = config["data"].get("tradable_benchmark")
    if declaration is not None:
        assert declaration["kind"] == "buy_and_hold"
        from backtester.PerpetualBenchmark_backtester import validate_declaration, primary_config
        validate_declaration(config)
        assert "tradable_benchmark" not in primary_config(config)["data"]
        assert config["data"]["tradable_benchmark"] == declaration
        if "weights" in declaration:
            assert sum(declaration["weights"].values()) == pytest.approx(1.0)


@pytest.mark.parametrize("account_scope", ["cash", "margin"])
def test_missing_cash_evidence_rejects_without_publication(tmp_path, account_scope):
    config = next(config for config in (_load_example(path.name) for path in PUBLIC_STRATEGIES)
                  if config["simulation"].get("cash_quantity_capability", {}).get("account_scope") == account_scope)
    request = build_engine_request(config)
    bundle = seal_v3_bundle_for_request(request, daily_quotes, tmp_path / "bundle", include_cash_evidence=False)
    output = tmp_path / "results"
    with pytest.raises(ExecutionCapabilityPreflightError) as rejected:
        UnifiedBacktestRunnerBacktester().run(engine_request=request, market_data_bundle=bundle,
                                              export_config={"output_dir":str(output)})
    assert rejected.value.code == "cash_v3_sidecar_required"
    assert not list(output.rglob("*"))
