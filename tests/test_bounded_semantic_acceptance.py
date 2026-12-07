"""Low-cost deterministic acceptance for signed next-open semantics.

This is a local fixture contract only.  It does not call a provider and does
not claim live-data, performance, or full parameter-matrix acceptance.
"""

import copy
import json
from pathlib import Path

import pandas as pd
import pytest

from backtester.EngineRequest_backtester import build_engine_request
from runtime_transport import rust_core_bridge as bridge
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle


REPO_ROOT = Path(__file__).resolve().parents[1]
LONG_SHORT_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json"
)


def _benchmark_request() -> tuple[dict, dict]:
    config = json.loads(LONG_SHORT_CONFIG.read_text(encoding="utf-8"))
    return config, build_engine_request(config)


def _provider_request(provider: str) -> dict:
    config = json.loads(LONG_SHORT_CONFIG.read_text(encoding="utf-8"))
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    config.pop("instrument_terms", None)
    data = config["data"]
    data.pop("benchmark", None)
    data.update(
        {
            "provider": provider,
            "start_date": "2024-01-31",
            "end_date": "2024-06-28",
        }
    )
    config["metadata"]["strategy_id"] = f"bounded_semantic_{provider}"
    config["universe"]["symbols"] = ["AAA", "BBB", "CCC", "DDD"]
    config["computed_fields"][0]["start_lag"] = 3
    config["computed_fields"][0]["end_lag"] = 1
    config["selection"]["long_top_n"] = 1
    config["selection"]["short_bottom_n"] = 1
    config["risk"]["max_positions"] = 2
    config["data"]["bar_time"]["streams"][0]["source"]["provider_id"] = provider
    return build_engine_request(config)


def _run_trace(
    request: dict,
    output_root: Path,
    *,
    mutate_future: bool,
) -> dict:
    date_labels = [
        "2024-01-31",
        "2024-02-29",
        "2024-03-28",
        "2024-04-30",
        "2024-05-31",
        "2024-06-28",
    ]
    dates = pd.to_datetime(
        date_labels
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
    if mutate_future:
        close.loc[pd.Timestamp("2024-06-28"), "AAA"] = 9_999.0
    open_prices = close.shift(1).fillna(close.iloc[0])
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_prices, "close": close},
        engine_request=request,
        output_root=output_root,
    )
    result = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(
        request,
        bundle.read_manifest(),
        market_data_bundle_root=str(bundle.manifest_path.parent),
        timeout=60,
    )
    events = result["results"][0]["summary"]["events"]
    executed = [
        event
        for event in events
        if event["rebalance"]
        and any(abs(weight) > 1e-12 for weight in event["executed_weights"])
    ]
    assert executed
    first = executed[0]
    decision_row = int(first["decision_row"])
    execution_row = date_labels.index(str(first["date"]))
    assert execution_row == decision_row + 1
    assert first["date"] == date_labels[execution_row]
    signal_close = close.iloc[decision_row]
    execution_open = open_prices.iloc[execution_row]
    assert execution_open.to_dict() == signal_close.to_dict()
    assert sum(weight > 0 for weight in first["executed_weights"]) == 1
    assert sum(weight < 0 for weight in first["executed_weights"]) == 1
    assert {order["status"] for order in first["orders"]} == {"filled"}
    return {
        "candidate_id": result["results"][0]["candidate_id"],
        "decision_row": decision_row,
        "signal_bar": date_labels[decision_row],
        "execution_row": execution_row,
        "execution_bar": date_labels[execution_row],
        "signal_close": {key: float(value) for key, value in signal_close.items()},
        "execution_open": {
            key: float(value) for key, value in execution_open.items()
        },
        "executed_weights": [float(value) for value in first["executed_weights"]],
        "orders": first["orders"],
    }


def test_benchmark_is_config_defined_reference_separate_from_execution_symbols():
    config, request = _benchmark_request()
    configured_benchmark = copy.deepcopy(config["data"]["benchmark"])
    requirements = request["data_requirements"]
    execution_symbols = set(requirements["symbols"])
    reference_features = requirements["external_features"]
    matching = [
        feature
        for feature in reference_features
        if feature["source"]["symbol"] == configured_benchmark["symbol"]
    ]

    assert requirements["benchmark"] == configured_benchmark
    assert matching and len(matching) == 1
    reference = matching[0]
    assert reference["source"]["provider_id"] == configured_benchmark["provider"]
    assert reference["feature_id"].startswith("benchmark_")
    assert configured_benchmark["symbol"] not in execution_symbols
    assert reference["alignment"]["destination_execution_stream_id"] == (
        request["strategy"]["stream_binding"]["execution_stream_id"]
    )


@pytest.mark.parametrize("provider", ["binance", "coinbase"])
def test_provider_identity_preserves_signed_next_open_and_no_lookahead(
    tmp_path: Path, provider: str
):
    bridge_module = bridge
    if not bridge_module.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request = _provider_request(provider)
    requirements = request["data_requirements"]
    assert requirements["provider"] == provider
    assert requirements["provider_config"]["provider"] == provider
    assert (
        requirements["bar_time"]["streams"][0]["source"]["provider_id"] == provider
    )

    baseline = _run_trace(
        request,
        tmp_path / f"{provider}-baseline",
        mutate_future=False,
    )
    future_mutated = _run_trace(
        request,
        tmp_path / f"{provider}-future-mutated",
        mutate_future=True,
    )
    assert baseline == future_mutated
    assert baseline["execution_row"] == baseline["decision_row"] + 1
    assert any(weight > 0 for weight in baseline["executed_weights"])
    assert any(weight < 0 for weight in baseline["executed_weights"])
