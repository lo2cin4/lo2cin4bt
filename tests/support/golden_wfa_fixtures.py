import tempfile
from pathlib import Path

import pandas as pd
import exchange_calendars as xcals

from backtester.EngineRequest_backtester import build_engine_request
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle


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


def canonical_strategy_config(body: dict) -> dict:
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


def market_data():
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


def wfa_runner(runner_mod, root, *, market_data, strategy_config, wfa_config):
    request = build_engine_request(
        strategy_config,
        request_id="test:wfa:market_data",
        run_scope="single",
    )
    bundle = seal_execution_only_v3_bundle(
        market_data=market_data,
        engine_request=request,
        output_root=root,
        connector_id="wfa_test_fixture_v1",
    )
    return runner_mod.UnifiedPortfolioWFARunner(
        market_data_bundle=bundle,
        strategy_config=strategy_config,
        wfa_config=wfa_config,
        artifact_output_dir=Path(
            tempfile.mkdtemp(prefix="candidate-artifacts-", dir=root)
        ),
    )
