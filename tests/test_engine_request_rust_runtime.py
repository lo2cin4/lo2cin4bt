from __future__ import annotations

import json
from pathlib import Path
import shutil

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.support.market_data_v3_fixtures import (
    seal_execution_only_v3_bundle,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
FIXED_ALLOCATION_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
)
ROTATION_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"
)
LONG_SHORT_ROTATION_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json"
)
ADJUSTED_LONG_SHORT_CONFIG = (
    REPO_ROOT
    / "tests"
    / "fixtures"
    / "strategy-run-us-sector-etf-yfinance-monthly-adjusted-12-1-long-short-test.json"
)
CALENDAR_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
)
PAIR_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json"
)
MULTI_LEG_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json"
)
SIGNAL_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
)
KOSPI_SNDK_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
KOSPI_SNDK_GOLDEN = (
    REPO_ROOT
    / "tests"
    / "fixtures"
    / "golden"
    / "strategy-run-kospi-sndk-signed-target-weight-golden-v1.json"
)
MDBV3_DRAFT = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
MDBV3_RAW_TABLES = (
    REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1" / "tables"
)


def _seal_kospi_sndk_reference_bundle(
    tmp_path: Path, *, asof_policy: bool = False, reference_mutation=None
) -> tuple[dict, Path]:
    """Seal raw SNDK, KOSPI and both official calendars through Rust MDBv3."""

    ingress_root = tmp_path / "raw-kospi-sndk-ingress"
    tables_root = ingress_root / "tables"
    shutil.copytree(MDBV3_RAW_TABLES, tables_root)

    source = tables_root / "reference_market_direction.parquet"
    target = tables_root / "kospi_close.parquet"
    table = pq.read_table(source)
    columns = list(table.columns)
    feature_index = table.schema.get_field_index("feature_id")
    value_index = table.schema.get_field_index("value")
    columns[feature_index] = pa.chunked_array(
        [pa.array(["kospi_close"] * table.num_rows, type=pa.string())]
    )
    columns[value_index] = pa.chunked_array(
        [pa.array([100.0, 90.0, 100.0, 90.0, 99.0], type=pa.float64())]
    )
    rewritten = pa.Table.from_arrays(columns, schema=table.schema)
    if reference_mutation is not None:
        rewritten = reference_mutation(rewritten)
    pq.write_table(rewritten, target)
    source.unlink()

    draft = json.loads(MDBV3_DRAFT.read_text(encoding="utf-8"))
    draft["tables"]["eligibility_mapping"]["row_count"] = 0
    reference = draft["reference_streams"][0]
    if asof_policy:
        reference["feature_identity"]["alignment"][
            "policy_version"
        ] = "asof_available.v1"
        reference["feature_identity"]["alignment"][
            "carry_policy"
        ] = "bounded_by_max_age"
        reference["feature_identity"]["alignment"][
            "session_relation"
        ] = "latest_available_at_destination_cutoff"
        draft["lineage"]["source_units"]["eligibility_mapping"][0][
            "unit_id"
        ] = "cross_market_session_eligibility.v2"
        draft["mapping_derivation_policy"][
            "policy_id"
        ] = "cross_market_session_eligibility.v2"
        draft["mapping_derivation_policy"][
            "session_relation"
        ] = "latest_available_at_destination_cutoff"
    reference["feature_id"] = "kospi_close"
    reference["feature_identity"]["feature_id"] = "kospi_close"
    reference["table"] = "kospi_close"
    reference_table = draft["tables"]["reference_rows"].pop(
        "reference_market_direction"
    )
    reference_table["table_id"] = "reference_rows.kospi_close"
    reference_table["path"] = "tables/kospi_close.parquet"
    draft["tables"]["reference_rows"]["kospi_close"] = reference_table
    reference_lineage = draft["lineage"]["references"].pop("reference_market_direction")
    draft["lineage"]["references"]["kospi_close"] = reference_lineage
    source_units = draft["lineage"]["source_units"].pop(
        "reference_rows.reference_market_direction"
    )
    source_units[0]["unit_id"] = "dynamic-target-kospi-close"
    draft["lineage"]["source_units"]["reference_rows.kospi_close"] = source_units

    output_root = tmp_path / "sealed-kospi-sndk-bundles"
    output_root.mkdir()
    bundle_module = __import__("dataloader.market_data_bundle", fromlist=["dummy"])
    seal = bundle_module.seal_market_data_bundle_v3(
        draft,
        ingress_root,
        output_root,
        batch_rows=2,
        timeout=120,
    )
    bundle_root = Path(seal["bundle_root"])
    manifest = json.loads((bundle_root / "manifest.json").read_text(encoding="utf-8"))
    return manifest, bundle_root


def _bind_historical_weight_account(config: dict) -> None:
    # These independently checked weight-ledger fixtures predate native stock
    # quantities. Their synthetic prices carry no stock-action evidence.
    config["simulation"] = {"account": {"balance_mode": "normalized_equity", "starting_balance": 100.0}}
    config["data"].pop("tradable_benchmark", None)


def _bind_fixture_provider(
    config: dict,
    *,
    start_date: str,
    end_date: str,
) -> None:
    data = config["data"]
    # These service tests certify execution, not benchmark metrics. Keeping a
    # declared benchmark without sealed reference rows would violate v3.
    data.pop("benchmark", None)
    data.update(
        {
            "provider": "fixture",
            "start_date": start_date,
            "end_date": end_date,
        }
    )
    execution_streams = [
        stream
        for stream in data["bar_time"]["streams"]
        if stream["role"] == "execution"
    ]
    assert len(execution_streams) == 1
    execution_streams[0]["source"] = {
        "kind": "external",
        "provider_id": "fixture",
    }
    assert (
        data["stream_binding"]["execution_stream_id"]
        == (execution_streams[0]["stream_id"])
    )


@pytest.mark.golden
def test_fixed_allocation_engine_request_executes_directly_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(FIXED_ALLOCATION_CONFIG.read_text(encoding="utf-8"))
    _bind_fixture_provider(
        config,
        start_date="2023-01-03",
        end_date="2025-01-02",
    )
    config["universe"]["symbols"] = ["AAA", "BBB"]
    config["allocation"]["weights"] = {"AAA": 0.6, "BBB": 0.4}
    config["risk"]["max_positions"] = 2
    config["metadata"]["strategy_id"] = "fixed_allocation_rust_engine_request_test"
    _bind_historical_weight_account(config)
    request = request_mod.build_engine_request(config)
    dates = pd.to_datetime(["2023-01-03", "2024-01-02", "2024-12-31", "2025-01-02"])
    close = pd.DataFrame(
        {"AAA": [100.0, 110.0, 121.0, 133.1], "BBB": [100.0, 100.0, 100.0, 100.0]},
        index=dates,
    )
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close},
        engine_request=request,
        output_root=tmp_path / "bundles",
    )
    artifact_root = tmp_path / "rust-result"

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
        artifact_output_dir=str(artifact_root),
        artifact_run_id="direct-fixed-allocation",
    )

    returns = close.pct_change(fill_method=None)
    assert not returns.iloc[1:].isna().any().any()
    returns.iloc[0] = 0.0
    rebalance_dates = {dates[0], dates[1], dates[3]}
    checkpoints = []
    for date in dates:
        is_rebalance = date in rebalance_dates
        checkpoints.append(
            {
                "time": date.date().isoformat(),
                "rebalance": is_rebalance,
                "returns": {
                    symbol: float(returns.at[date, symbol]) for symbol in close.columns
                },
                "target_weights": {"AAA": 0.6, "BBB": 0.4} if is_rebalance else {},
                "selected_assets": ["AAA", "BBB"] if is_rebalance else [],
                "ranked_assets": ["AAA", "BBB"] if is_rebalance else [],
                "score": {"AAA": 0.6, "BBB": 0.4} if is_rebalance else {},
                "eligible": {"AAA": True, "BBB": True} if is_rebalance else {},
                "rank_by": "fixed_weight" if is_rebalance else None,
            }
        )
    oracle = bridge.run_accounting_via_cli(
        {
            "config": {
                "starting_equity": 100.0,
                "cost_rate": 0.0015,
                "max_gross_exposure": 1.0,
                "allow_short": False,
                "risk_gates": {"max_positions": 2},
            },
            "checkpoints": checkpoints,
        },
        timeout=60,
    )

    assert direct["final_equity"] == pytest.approx(oracle["final_equity"])
    assert (
        direct["execution_identity"]["candidate_id"]
        == request["strategy"]["strategy_id"]
    )
    assert direct["average_turnover"] == pytest.approx(oracle["average_turnover"])
    assert direct["active_rebalances"] == oracle["active_rebalances"] == 3
    artifact_equity = pd.read_parquet(
        direct["artifact_bundle"]["bundle_paths"]["equity_curve"]
    )
    assert artifact_equity["Backtest_id"].drop_duplicates().tolist() == [
        request["strategy"]["strategy_id"]
    ]
    assert len(direct["events"]) == len(oracle["events"])
    for direct_event, oracle_event in zip(direct["events"], oracle["events"]):
        assert direct_event["time"] == oracle_event["time"]
        assert direct_event["active_positions"] == oracle_event["active_positions"]
        for field in (
            "equity_before_trade",
            "equity_after_trade",
            "portfolio_return",
            "turnover",
            "cost_drag",
            "cash_weight",
            "gross_exposure",
        ):
            assert direct_event[field] == pytest.approx(oracle_event[field], abs=1e-12)
        for field in ("target_weights", "drift_weights", "contribution"):
            assert direct_event[field] == pytest.approx(oracle_event[field], abs=1e-12)
    assert (
        direct["artifact_bundle"]["schema_version"] == "rust_portfolio_result_bundle.v1"
    )

    partial_config = json.loads(json.dumps(config))
    partial_config["fill_model"]["liquidity"] = {"max_fill_fraction": 0.5}
    partial = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request_mod.build_engine_request(partial_config),
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    first_event = partial["events"][0]
    assert first_event["target_weights"] == pytest.approx({"AAA": 0.3, "BBB": 0.2})
    assert first_event["turnover"] == pytest.approx(0.5)
    assert {order["status"] for order in first_event["orders"]} == {"partially_filled"}


def test_rotation_engine_request_executes_selection_directly_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(ROTATION_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(config)
    _bind_fixture_provider(
        config,
        start_date="2024-01-02",
        end_date="2024-01-06",
    )
    config["universe"]["symbols"] = ["AAA", "BBB"]
    config["computed_fields"][0]["period"] = 1
    config["computed_fields"][1]["period"] = 2
    config["metadata"]["strategy_id"] = "rotation_rust_engine_request_test"
    request = request_mod.build_engine_request(config)
    dates = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"])
    close = pd.DataFrame(
        {"AAA": [10.0, 11.0, 12.0, 13.0], "BBB": [10.0, 9.0, 8.0, 7.0]},
        index=dates,
    )
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close},
        engine_request=request,
        output_root=tmp_path / "bundles",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
        artifact_output_dir=str(tmp_path / "rust-result"),
        artifact_run_id="direct-rotation",
    )

    assert direct["candidate_count"] == 1
    assert len(direct["results"]) == 1
    result = direct["results"][0]
    assert (
        result["candidate_id"]
        == "rotation_rust_engine_request_test:single_backtest:fixed"
    )
    assert result["days"] == 4
    assert result["active_rebalances"] == 1
    assert result["final_equity"] > 100.0
    assert (
        result["execution_identity"]["candidate_id"]
        == request["strategy"]["strategy_id"]
    )
    assert (
        direct["artifact_bundle"]["schema_version"] == "rust_portfolio_result_bundle.v1"
    )

    partial_config = json.loads(json.dumps(config))
    partial_config["fill_model"]["liquidity"] = {"max_fill_fraction": 0.5}
    partial = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request_mod.build_engine_request(partial_config),
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    partial_events = partial["results"][0]["summary"]["events"]
    partial_orders = [
        order for event in partial_events for order in event.get("orders", [])
    ]
    assert partial_orders
    assert {order["status"] for order in partial_orders} == {"partially_filled"}


@pytest.mark.golden
def test_long_short_rotation_executes_next_open_and_borrow_cost_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(LONG_SHORT_ROTATION_CONFIG.read_text(encoding="utf-8"))
    symbols = ["AAA", "BBB", "CCC", "DDD"]
    _bind_fixture_provider(
        config,
        start_date="2024-01-31",
        end_date="2024-06-28",
    )
    config["universe"]["symbols"] = symbols
    config["computed_fields"][0]["start_lag"] = 3
    config["computed_fields"][0]["end_lag"] = 1
    config["selection"]["long_top_n"] = 1
    config["selection"]["short_bottom_n"] = 1
    config["risk"]["max_positions"] = 2
    config["metadata"]["strategy_id"] = "long_short_next_open_rust_test"
    dates = pd.to_datetime(
        [
            "2024-01-31",
            "2024-02-29",
            "2024-03-28",
            "2024-04-30",
            "2024-05-31",
            "2024-06-28",
        ]
    )
    close = pd.DataFrame(
        {
            "AAA": [100, 110, 120, 130, 140, 150],
            "BBB": [100, 105, 110, 115, 120, 125],
            "CCC": [100, 95, 90, 85, 80, 75],
            "DDD": [100, 90, 80, 70, 60, 50],
        },
        index=dates,
        dtype=float,
    )
    open_prices = close.shift(1).fillna(close.iloc[0])
    _bind_historical_weight_account(config)
    request = request_mod.build_engine_request(config)
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_prices, "close": close},
        engine_request=request,
        output_root=tmp_path / "long-short-bundle",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    events = direct["results"][0]["summary"]["events"]
    executed = [
        event
        for event in events
        if event["rebalance"]
        and any(abs(weight) > 1e-12 for weight in event["executed_weights"])
    ]
    assert executed
    assert executed[0]["decision_row"] < events.index(executed[0])
    assert sum(weight > 0 for weight in executed[0]["executed_weights"]) == 1
    assert sum(weight < 0 for weight in executed[0]["executed_weights"]) == 1
    assert any(event["borrow_cost"] > 0 for event in events)


def test_generic_computed_field_chain_executes_adjusted_momentum_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(ADJUSTED_LONG_SHORT_CONFIG.read_text(encoding="utf-8"))
    symbols = ["AAA", "BBB", "CCC", "DDD"]
    _bind_fixture_provider(
        config,
        start_date="2024-01-31",
        end_date="2024-06-28",
    )
    config["universe"]["symbols"] = symbols
    config["computed_fields"][1]["start_lag"] = 3
    config["selection"]["long_top_n"] = 1
    config["selection"]["short_bottom_n"] = 1
    config["risk"]["max_positions"] = 2
    config["metadata"]["strategy_id"] = "generic_adjusted_momentum_rust_test"
    dates = pd.to_datetime(
        [
            "2024-01-31",
            "2024-02-29",
            "2024-03-28",
            "2024-04-30",
            "2024-05-31",
            "2024-06-28",
        ]
    )
    close = pd.DataFrame(
        {
            "AAA": [100, 100, 120, 60, 61, 62],
            "BBB": [100, 100, 110, 220, 221, 222],
            "CCC": [100, 100, 90, 90, 89, 88],
            "DDD": [100, 100, 80, 80, 79, 78],
        },
        index=dates,
        dtype=float,
    )
    open_prices = close.shift(1).fillna(close.iloc[0])
    request = request_mod.build_engine_request(config)
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_prices, "close": close},
        engine_request=request,
        output_root=tmp_path / "adjusted-momentum-bundle",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    events = direct["results"][0]["summary"]["events"]
    executed = [
        event
        for event in events
        if event["rebalance"]
        and any(abs(weight) > 1e-12 for weight in event["executed_weights"])
    ]
    assert executed
    first_weights = executed[0]["executed_weights"]
    assert first_weights[1] == pytest.approx(0.5)
    assert first_weights[3] == pytest.approx(-0.5)
    assert executed[0]["decision_row"] < events.index(executed[0])


def test_daily_rank_engine_request_supports_month_start_rebalance(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(ROTATION_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(config)
    _bind_fixture_provider(
        config,
        start_date="2024-01-30",
        end_date="2024-02-02",
    )
    config["universe"]["symbols"] = ["AAA", "BBB"]
    config["computed_fields"][0]["period"] = 1
    config["computed_fields"][1]["period"] = 2
    config["rebalance"]["trigger"]["op"] = "calendar.month_start"
    config["fill_model"]["price"] = "close_to_close"
    request = request_mod.build_engine_request(config)
    dates = pd.date_range("2024-01-30", periods=4, freq="D")
    close = pd.DataFrame({"AAA": [10, 11, 12, 13], "BBB": [10, 9, 8, 7]}, index=dates)
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close},
        engine_request=request,
        output_root=tmp_path / "bundles",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    summary = direct["results"][0]["summary"]
    assert [event["rebalance"] for event in summary["events"]] == [
        False,
        False,
        True,
        False,
    ]
    assert len(summary["result_tables"]["rebalance_audit"]) == 1


def test_engine_request_batch_accepts_complete_mixed_decision_requests(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    fixed = json.loads(FIXED_ALLOCATION_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(fixed)
    _bind_fixture_provider(
        fixed,
        start_date="2024-01-02",
        end_date="2024-01-06",
    )
    fixed["universe"]["symbols"] = ["AAA", "BBB"]
    fixed["allocation"]["weights"] = {"AAA": 0.5, "BBB": 0.5}
    fixed["risk"]["max_positions"] = 2
    fixed["metadata"]["strategy_id"] = "batch_fixed"
    rotation = json.loads(ROTATION_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(rotation)
    _bind_fixture_provider(
        rotation,
        start_date="2024-01-02",
        end_date="2024-01-06",
    )
    rotation["universe"]["symbols"] = ["AAA", "BBB"]
    rotation["computed_fields"][0]["period"] = 1
    rotation["computed_fields"][1]["period"] = 2
    rotation["metadata"]["strategy_id"] = "batch_rotation"
    requests = [
        request_mod.build_engine_request(fixed),
        request_mod.build_engine_request(rotation),
    ]
    dates = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"])
    close = pd.DataFrame({"AAA": [10, 11, 12, 13], "BBB": [10, 9, 8, 7]}, index=dates)
    bundle = seal_execution_only_v3_bundle(
        market_data={"close": close},
        engine_request=requests[0],
        output_root=tmp_path / "bundles",
    )

    batch = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
        requests,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    assert batch["request_count"] == 2
    assert [item["strategy_id"] for item in batch["results"]] == [
        "batch_fixed:single_backtest:fixed",
        "batch_rotation:single_backtest:fixed",
    ]
    assert all(item["result"] for item in batch["results"])
    assert (
        batch["results"][0]["result"]["execution_identity"]["candidate_id"]
        == (requests[0]["strategy"]["strategy_id"])
    )
    assert (
        batch["results"][1]["result"]["results"][0]["execution_identity"][
            "candidate_id"
        ]
        == requests[1]["strategy"]["strategy_id"]
    )

    rotation_b = json.loads(ROTATION_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(rotation_b)
    _bind_fixture_provider(
        rotation_b,
        start_date="2024-01-02",
        end_date="2024-01-06",
    )
    rotation_b["universe"]["symbols"] = ["AAA", "BBB"]
    rotation_b["computed_fields"][0]["period"] = 2
    rotation_b["computed_fields"][1]["period"] = 2
    rotation_b["metadata"]["strategy_id"] = "batch_rotation_b"
    grouped = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
        [requests[1], request_mod.build_engine_request(rotation_b)],
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    assert grouped["execution_mode"] == "grouped"
    assert grouped["shape"] == "daily_rank"
    assert grouped["request_count"] == 2
    assert grouped["result"]["candidate_count"] == 2
    assert {
        result["execution_identity"]["candidate_id"]
        for result in grouped["result"]["results"]
    } == {
        requests[1]["strategy"]["strategy_id"],
        "batch_rotation_b:single_backtest:fixed",
    }


@pytest.mark.parametrize(
    ("config_path", "symbols", "strategy_id"),
    [
        (CALENDAR_CONFIG, ["AAA"], "calendar_same_session_engine_request_test"),
        (PAIR_CONFIG, ["AAA", "BBB"], "pair_spread_engine_request_test"),
        (MULTI_LEG_CONFIG, ["AAA", "BBB", "CCC"], "multi_leg_engine_request_test"),
    ],
)
def test_calendar_timeline_shapes_execute_directly_from_engine_request(
    tmp_path: Path,
    config_path: Path,
    symbols: list[str],
    strategy_id: str,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(config_path.read_text(encoding="utf-8"))
    _bind_historical_weight_account(config)
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["platform"]["workflow_id"] = "single_backtest"
    config["parameter_domains"] = {}
    _bind_fixture_provider(
        config,
        start_date="2024-02-01",
        end_date="2024-02-15",
    )
    config["universe"]["symbols"] = symbols
    config["metadata"]["strategy_id"] = strategy_id
    if config_path == CALENDAR_CONFIG:
        config["signals"]["entry"]["ordinal"] = 1
        config["signals"]["entry"]["weekday"] = "monday"
    elif config_path == PAIR_CONFIG:
        config["fill_model"]["actions"][0]["weights"] = {"AAA": 1.0, "BBB": -1.0}
    else:
        config["signals"]["entry"]["ordinal"] = 1
        config["signals"]["entry"]["weekday"] = "monday"
        config["fill_model"]["actions"][0]["weights"] = {"AAA": 1.0}
        config["fill_model"]["actions"][1]["weights"] = {"BBB": 0.5, "CCC": 0.5}
        config["fill_model"]["actions"][2]["weights"] = {"AAA": 1.0}
    request = request_mod.build_engine_request(config)
    dates = (
        pd.date_range("2024-02-01", periods=10, freq="D")
        if config_path == CALENDAR_CONFIG
        else pd.to_datetime(
            [
                "2024-02-01",
                "2024-02-02",
                "2024-02-05",
                "2024-02-06",
                "2024-02-07",
                "2024-02-08",
                "2024-02-09",
                "2024-02-12",
                "2024-02-13",
                "2024-02-14",
            ]
        )
    )
    close = pd.DataFrame(
        {
            symbol: [100.0 + row * (index + 1) for row in range(len(dates))]
            for index, symbol in enumerate(symbols)
        },
        index=dates,
    )
    open_ = close * 0.995
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_, "close": close},
        engine_request=request,
        output_root=tmp_path / strategy_id / "bundles",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
        artifact_output_dir=str(tmp_path / strategy_id / "rust-result"),
        artifact_run_id=strategy_id,
    )

    assert direct["candidate_count"] == 1
    assert (
        direct["results"][0]["candidate_id"] == f"{strategy_id}:single_backtest:fixed"
    )
    assert direct["results"][0]["days"] == 10
    assert (
        direct["artifact_bundle"]["schema_version"] == "rust_portfolio_result_bundle.v1"
    )

    partial_config = json.loads(json.dumps(config))
    partial_config["fill_model"]["liquidity"] = {"max_fill_fraction": 0.5}
    partial = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request_mod.build_engine_request(partial_config),
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    partial_orders = [
        order
        for event in partial["results"][0]["timeline"]["events"]
        for action in event["actions"]
        for order in action["orders"]
    ]
    assert partial_orders
    assert {order["status"] for order in partial_orders} == {"partially_filled"}


def test_single_asset_cross_signal_executes_directly_from_engine_request(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(SIGNAL_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(config)
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["platform"]["workflow_id"] = "single_backtest"
    config["parameter_domains"] = {}
    config["computed_fields"][0]["period"] = 2
    config["computed_fields"][1]["period"] = 3
    _bind_fixture_provider(
        config,
        start_date="2024-01-02",
        end_date="2024-01-13",
    )
    config["universe"]["symbols"] = ["AAA"]
    config["metadata"]["strategy_id"] = "single_asset_cross_engine_request_test"
    request = request_mod.build_engine_request(config)
    dates = pd.to_datetime(
        [
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
            "2024-01-08",
            "2024-01-09",
            "2024-01-10",
            "2024-01-11",
            "2024-01-12",
        ]
    )
    close = pd.DataFrame({"AAA": [10, 9, 8, 9, 10, 9, 8, 9, 10]}, index=dates)
    open_ = close * 0.995
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_, "close": close},
        engine_request=request,
        output_root=tmp_path / "bundles",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
        artifact_output_dir=str(tmp_path / "rust-result"),
        artifact_run_id="single-asset-cross",
    )

    assert direct["candidate_count"] == 1
    result = direct["results"][0]
    assert (
        result["candidate_id"]
        == "single_asset_cross_engine_request_test:single_backtest:fixed"
    )
    assert result["days"] == 9
    assert result["active_rebalances"] >= 2
    assert (
        direct["artifact_bundle"]["schema_version"] == "rust_portfolio_result_bundle.v1"
    )

    partial_config = json.loads(json.dumps(config))
    partial_config["fill_model"]["liquidity"] = {"max_fill_fraction": 0.5}
    partial_request = request_mod.build_engine_request(partial_config)
    partial = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        partial_request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    partial_orders = [
        order
        for event in partial["results"][0]["timeline"]["events"]
        for action in event["actions"]
        for order in action["orders"]
    ]
    assert partial_orders
    assert all(order["status"] == "partially_filled" for order in partial_orders)
    assert all(abs(order["remaining_delta"]) > 0.0 for order in partial_orders)

    runner_mod = __import__(
        "backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"]
    )
    production = runner_mod.UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=bundle,
        engine_request=request,
    )
    validation = production["portfolio_result"].validation_report
    assert validation["accounting_fast_path"] == "signal_rust_engine_request_bundle"
    assert validation["signal_producer"] == "rust_engine_request_signal_timeline_v1"
    assert validation["feature_producer"] == "rust_engine_request_decision_fields_v1"


def test_f2d5a_supported_normal_route_bypasses_python_pretrim_and_uses_rust_score_rows(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    config["data"]["start_date"] = "2024-03-01"
    config["data"]["end_date"] = "2024-07-08"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2024-03-01T00:00:00Z",
        "end_exclusive": "2024-07-08T00:00:00Z",
    }
    config["data"]["bar_time"]["streams"][0]["stream_id"] = "execution_1d"
    config["data"]["stream_binding"] = {
        "execution_stream_id": "execution_1d",
        "decision_stream_id": "execution_1d",
    }
    config["data"]["external_features"][0]["alignment"][
        "destination_execution_stream_id"
    ] = "execution_1d"
    config["metadata"]["strategy_id"] = "f2d5a_supported_normal"
    _bind_historical_weight_account(config)
    request = request_mod.build_engine_request(config)
    request["data_requirements"]["external_features"][0]["alignment"][
        "policy_version"
    ] = "asof_available.v1"
    request["data_requirements"]["external_features"][0]["alignment"][
        "carry_policy"
    ] = "bounded_by_max_age"
    request["data_requirements"]["external_features"][0]["alignment"][
        "session_relation"
    ] = "latest_available_at_destination_cutoff"
    request["data_requirements"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": "cold_start",
    }
    request["workflow"]["window"] = {
        "history_start": "2024-03-01",
        "start": "2024-03-01",
        "end": "2024-07-08",
    }
    request["request_hash"] = request_mod.engine_request_hash(request)
    original_hash = request["request_hash"]
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(
        tmp_path, asof_policy=True
    )
    bundle_module = __import__("dataloader.market_data_bundle", fromlist=["dummy"])
    bundle = bundle_module.MarketDataBundleV3.open(bundle_root / "manifest.json")

    def fail_old_resolver(**_: object) -> None:
        raise AssertionError("supported F2D5A route must bypass Python pretrim")

    runner_mod = __import__(
        "backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"]
    )
    monkeypatch.setattr(runner_mod, "resolve_evaluation_interval", fail_old_resolver)
    from runtime_transport.engine_service_client import EngineServiceClient

    owned_client = EngineServiceClient(
        bridge._spawn_engine_service_process,
        availability_check=bridge.rust_core_available,
        readiness_timeout=bridge._positive_int_env(
            "LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS", 600
        ),
    )
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", owned_client)
    try:
        result = runner_mod.UnifiedBacktestRunnerBacktester().run(
            market_data_bundle=bundle,
            engine_request=request,
        )
    finally:
        owned_client.close(graceful=True)

    assert request["request_hash"] == original_hash
    assert result["engine_request_hash"] == original_hash
    portfolio_result = result["portfolio_result"]
    assert portfolio_result is not None
    assert not portfolio_result.equity_curve.empty


@pytest.mark.golden
def test_kospi_sndk_position_decision_template_executes_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    config["data"]["start_date"] = "2024-03-01"
    config["data"]["end_date"] = "2024-07-08"
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": "2024-03-01T00:00:00Z",
        "end_exclusive": "2024-07-08T00:00:00Z",
    }
    config["data"]["bar_time"]["streams"][0]["stream_id"] = "execution_1d"
    config["data"]["stream_binding"] = {
        "execution_stream_id": "execution_1d",
        "decision_stream_id": "execution_1d",
    }
    config["data"]["external_features"][0]["alignment"][
        "destination_execution_stream_id"
    ] = "execution_1d"
    config["metadata"]["strategy_id"] = "kospi_sndk_signed_target_weight_engine_test"
    _bind_historical_weight_account(config)
    request = request_mod.build_engine_request(config)
    assert "target_weight" not in request["strategy"]["decision_plan"]["signals"]
    manifest, bundle_root = _seal_kospi_sndk_reference_bundle(tmp_path)

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        manifest,
        market_data_bundle_root=str(bundle_root),
        timeout=120,
    )
    batch = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
        [request],
        manifest,
        market_data_bundle_root=str(bundle_root),
        timeout=120,
    )

    result = direct["results"][0]
    batch_result = batch["result"]["results"][0]
    assert batch["execution_mode"] == "grouped"
    assert batch["request_count"] == 1
    assert batch_result == result
    golden = json.loads(KOSPI_SNDK_GOLDEN.read_text(encoding="utf-8"))
    reference = manifest["reference_streams"][0]
    assert reference["feature_id"] == golden["raw_reference"]["feature_id"]
    assert reference["calendar_id"] == golden["raw_reference"]["calendar_id"]
    assert (
        reference["feature_identity"]["source"]["symbol"]
        == (golden["raw_reference"]["symbol"])
    )
    assert sorted(manifest["calendars"]) == golden["official_calendars"]
    assert manifest["seal"]["content_hash"] == golden["sealed_bundle"]["content_hash"]
    assert (
        manifest["tables"]["reference_rows"]["kospi_close"]["logical_rows_hash"]
        == golden["sealed_bundle"]["reference_rows_hash"]
    )
    eligibility = manifest["tables"]["eligibility_mapping"]
    assert eligibility["row_count"] == golden["sealed_bundle"]["eligibility_row_count"]
    assert (
        eligibility["logical_rows_hash"]
        == golden["sealed_bundle"]["eligibility_rows_hash"]
    )

    reference_table = pq.read_table(
        bundle_root / manifest["tables"]["reference_rows"]["kospi_close"]["path"]
    ).to_pydict()
    assert reference_table["value"] == golden["raw_reference"]["close_values"]
    assert set(reference_table["feature_id"]) == {golden["raw_reference"]["feature_id"]}

    mapping = pq.read_table(bundle_root / eligibility["path"]).to_pandas()
    eligible = mapping[mapping["eligible"]]
    assert (
        eligible["source_session_label"].tolist()
        == golden["sealed_bundle"]["eligible_source_sessions"]
    )
    assert (
        eligible["selected_available_timestamp"] <= eligible["order_cutoff_timestamp"]
    ).all()
    assert (
        eligible["order_cutoff_timestamp"] < eligible["destination_open_timestamp"]
    ).all()
    skipped = mapping[~mapping["eligible"]]
    assert (
        skipped[["source_session_label", "reason"]].to_dict("records")
        == (golden["sealed_bundle"]["no_carry_rows"])
    )

    assert result["candidate_id"] == golden["strategy_id"]
    assert result["days"] == golden["expected_execution"]["session_count"]
    assert result["execution_identity"] == {
        **golden["execution_identity"],
        "engine_request_hash": request["request_hash"],
    }
    events = result["timeline"]["events"]
    assert len(events) == result["days"] * 2
    by_session = {
        events[index]["date"]: events[index : index + 2]
        for index in range(0, len(events), 2)
    }
    for session in golden["expected_execution"]["no_action_sessions"]:
        assert all(not event["actions"] for event in by_session[session])
    for session, target in golden["expected_execution"][
        "open_targets_by_session"
    ].items():
        open_event, close_event = by_session[session]
        assert open_event["actions"][0]["action"] == "apply_position_decision"
        assert open_event["actions"][0]["target_weights"]["SNDK"] == target
        assert close_event["actions"][0]["action"] == "flatten"
        assert close_event["active_positions"] == 0
        assert close_event["gross_exposure"] == 0.0
        for event in (open_event, close_event):
            expected_cost = (
                event["equity_before_trade"]
                * event["turnover"]
                * golden["expected_execution"]["two_way_cost_rate"]
            )
            assert event["trade_cost"] == pytest.approx(expected_cost)


@pytest.mark.golden
def test_rust_request_validator_rejects_explicit_legacy_target_with_position_decision() -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    request = request_mod.build_engine_request(config)
    assert "target_weight" not in request["strategy"]["decision_plan"]["signals"]
    bridge._ENGINE_SERVICE_CLIENT.request(
        "validate_engine_request", request, timeout=30
    )

    request["strategy"]["decision_plan"]["signals"]["target_weight"] = 1.0
    request["request_hash"] = request_mod.engine_request_hash(request)
    from runtime_transport.engine_service_client import EngineServiceError

    with pytest.raises(EngineServiceError, match="legacy route field target_weight"):
        bridge._ENGINE_SERVICE_CLIENT.request(
            "validate_engine_request", request, timeout=30
        )


def test_one_minute_execution_to_five_minute_decision_runs_in_rust(
    tmp_path: Path,
) -> None:
    request_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    bridge = __import__("runtime_transport.rust_core_bridge", fromlist=["dummy"])
    if not bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    config = json.loads(SIGNAL_CONFIG.read_text(encoding="utf-8"))
    _bind_historical_weight_account(config)
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["platform"]["workflow_id"] = "single_backtest"
    config["parameter_domains"] = {}
    config["computed_fields"][0]["period"] = 1
    config["computed_fields"][1]["period"] = 2
    _bind_fixture_provider(
        config,
        start_date="2024-07-03",
        end_date="2024-07-04",
    )
    execution = next(
        stream
        for stream in config["data"]["bar_time"]["streams"]
        if stream["role"] == "execution"
    )
    execution["stream_id"] = "execution_1m"
    execution["bar_spec"]["unit"] = "minute"
    decision = json.loads(json.dumps(execution))
    decision.update(
        {
            "stream_id": "decision_5m",
            "role": "decision",
            "source": {
                "kind": "derived",
                "parent_stream_id": "execution_1m",
                "aggregation_engine": "shared_rust",
                "empty_bar_policy": "omit",
                "partial_first_bar_policy": "omit",
                "partial_final_bar_policy": "omit",
            },
        }
    )
    decision["bar_spec"]["step"] = 5
    config["data"]["bar_time"]["streams"].append(decision)
    config["data"]["stream_binding"] = {
        "execution_stream_id": "execution_1m",
        "decision_stream_id": "decision_5m",
    }
    config["universe"]["symbols"] = ["AAA"]
    config["metadata"]["strategy_id"] = "one_minute_to_five_minute_rust_test"
    request = request_mod.build_engine_request(config)

    source_bar_count = 210
    row_keys = pd.DatetimeIndex(
        pd.date_range("2024-07-03T13:31:00Z", periods=source_bar_count, freq="min"),
        name="Time",
    )
    opens = pd.Series(
        [100.0 + row for row in range(source_bar_count)],
        index=row_keys,
    )
    closes = opens + 0.5
    frames = {
        "open": opens.to_frame("AAA"),
        "high": (opens + 1.0).to_frame("AAA"),
        "low": (opens - 1.0).to_frame("AAA"),
        "close": closes.to_frame("AAA"),
        "volume": pd.Series(
            [10.0 + row for row in range(source_bar_count)],
            index=row_keys,
        ).to_frame("AAA"),
    }
    bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=request,
        output_root=tmp_path / "intraday-bundle",
    )

    direct = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )

    audit = direct["bar_time_audit"]
    assert audit["aggregated"] is True
    assert audit["mapping_count"] == (source_bar_count // 5) - 1
    assert audit["mappings"][0]["source_count"] == 5
    assert audit["mappings"][0]["source_first_external_execution_sequence"] == 0
    assert audit["mappings"][0]["decision_source_sequence"] == 4
    assert audit["mappings"][0]["execution_bar_open_time"] == "2024-07-03T13:35:00Z"
    assert audit["mappings"][0]["external_execution_sequence"] == 5
    assert audit["mappings"][0]["execution_open_price"] == 105.0
    bar_time_checks = [
        check
        for check in direct["results"][0]["result_validation"]["checks"]
        if check["check_id"] == "bar_time_no_look_ahead"
    ]
    assert len(bar_time_checks) == 1
    assert bar_time_checks[0]["status"] == "passed"


def test_shared_rust_matrix_bundle_is_filtered_per_candidate(tmp_path: Path) -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    path = tmp_path / "equity.parquet"
    pd.DataFrame(
        {
            "Backtest_id": [
                "candidate_a:parameter_matrix:short_10",
                "candidate_a:parameter_matrix:short_10",
                "candidate_b:parameter_matrix:short_20",
            ],
            "Time": ["2026-01-01", "2026-01-02", "2026-01-01"],
            "Equity_value": [100.0, 101.0, 100.0],
        }
    ).to_parquet(path, index=False)

    frame = UnifiedBacktestRunnerBacktester._artifact_bundle_frame(  # noqa: SLF001
        {"bundle_paths": {"equity_curve": str(path)}},
        "equity_curve",
        candidate_id="candidate_a:parameter_matrix:short_10",
    )

    assert len(frame) == 2
    assert frame["Backtest_id"].unique().tolist() == [
        "candidate_a:parameter_matrix:short_10"
    ]


def test_rust_artifact_bundle_reader_fails_when_table_is_missing() -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    with pytest.raises(RuntimeError, match="missing table path"):
        UnifiedBacktestRunnerBacktester._artifact_bundle_frame(  # noqa: SLF001
            {"bundle_paths": {}},
            "equity_curve",
            candidate_id="candidate_a:parameter_matrix:short_10",
        )


def test_rust_compact_result_rejects_missing_required_accounting_values() -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    item = {
        "candidate_id": "candidate_a:parameter_matrix:short_10",
        "final_equity": 101.0,
        "total_return": 0.01,
        "days": 2,
        "average_turnover": 0.5,
        "average_gross_exposure": 1.0,
        "result_validation": {
            "schema_version": "result_validation_report.v1",
            "status": "valid",
            "result_hash": "a" * 64,
        },
    }

    with pytest.raises(ValueError, match="active_rebalances"):
        UnifiedBacktestRunnerBacktester()._portfolio_matrix_row_from_rust_compact(  # noqa: SLF001
            item=item,
            config={"strategy_id": "candidate_a:parameter_matrix:short_10"},
        )


def test_rust_compact_result_preserves_valid_zero_counts() -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    item = {
        "candidate_id": "candidate_a:parameter_matrix:short_10",
        "final_equity": 100.0,
        "total_return": 0.0,
        "days": 2,
        "active_rebalances": 0,
        "average_turnover": 0.0,
        "average_gross_exposure": 0.0,
        "result_validation": {
            "schema_version": "result_validation_report.v1",
            "status": "valid",
            "result_hash": "a" * 64,
        },
    }

    row = UnifiedBacktestRunnerBacktester()._portfolio_matrix_row_from_rust_compact(  # noqa: SLF001
        item=item,
        config={"strategy_id": "candidate_a:parameter_matrix:short_10"},
    )

    assert row["rebalance_count"] == 0
    assert row["avg_turnover"] == 0.0
