"""Frozen inputs for weight-accounting regression and canonical golden tests."""
import copy
import json
from pathlib import Path

import exchange_calendars as xcals
import pandas as pd

from backtester.EngineRequest_backtester import build_engine_request
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
GOLDEN = json.loads((FIXTURES / "golden/canonical_pipeline_golden_v1.json").read_text(encoding="utf-8"))


def load_weight_config(key):
    return json.loads((FIXTURES / "weight_baseline" / f"{key}.json").read_text(encoding="utf-8"))


def bounded_weight_matrix(config, rows):
    config = copy.deepcopy(config)
    params = [row["resolved_params"] for row in rows]
    for name, domain in config["parameter_domains"].items():
        assert domain["values"] == list(dict.fromkeys(item[name] for item in params))
    config["combo_limits"]["execution_selection"] = params
    config["fill_model"].update(matrix_result_retention=10000, matrix_workers=1)
    return config


def run_weight_baseline_case(key, tmp_path, *, export_config=None):
    config = load_weight_config(key)
    case = GOLDEN["public_strategies"][key]
    if case["bounded_matrix"]:
        config = bounded_weight_matrix(config, case["rows"])
    return run_weight_config(config, tmp_path, export_config=export_config)


def weight_frames(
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


def run_weight_config(
    config: dict,
    tmp_path: Path,
    *,
    export_config: dict | None = None,
):
    symbols = [str(item).upper() for item in config["universe"]["symbols"]]
    request = build_engine_request(config)
    bar_time = dict(request["data_requirements"].get("bar_time") or {})
    calendar_id = str(
        dict(bar_time.get("session_model") or {}).get("calendar_id", "XNYS")
    )
    frames = weight_frames(
        symbols,
        official_sessions=True,
        calendar_id=calendar_id,
    )

    bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=request,
        output_root=tmp_path / "market_data_bundle",
    )
    runner = UnifiedBacktestRunnerBacktester()
    return runner.run(
        market_data_bundle=bundle,
        engine_request=request,
        export_config=export_config if export_config is not None else {
            "output_dir": str(tmp_path / "export"), "rust_direct_artifacts": False,
        },
    )
