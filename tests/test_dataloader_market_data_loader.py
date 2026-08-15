import json
from pathlib import Path

import pandas as pd
import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
XNYS_1M_FIXTURE = (
    REPO_ROOT
    / "verification"
    / "fixtures"
    / "dataloader"
    / "xnys_1m_timestamp_session.csv"
)
QQQ_DAILY_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
)
BTC_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
)


def _execution_stream(*, unit: str, row_key_kind: str) -> dict:
    return {
        "stream_id": f"execution_{unit}",
        "role": "execution",
        "source": {"kind": "external", "provider_id": "file"},
        "session_scope": "regular",
        "row_key_kind": row_key_kind,
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": unit,
            "price_type": "last",
            "alignment": "session_open",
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
        "timeline_table": "execution_timeline",
        "ohlcv_tables": {
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "volume": "volume",
        },
    }


def _xnys_session_window_authority() -> dict:
    return {
        "calendar_id": "XNYS",
        "rules_version": "fixture-2024-v1",
        "logical_rows_hash": (
            "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4"
        ),
        "table_path": str(
            REPO_ROOT
            / "tests"
            / "fixtures"
            / "v230"
            / "cross-market-replay-v1"
            / "tables"
            / "session_windows_xnys.parquet"
        ),
    }


def _provider_spec(
    provider: str,
    *,
    symbols: list[str],
    start: str = "2024-01-01",
    end: str = "2024-01-03",
    unit: str = "day",
) -> dict:
    crypto = provider in {"binance", "coinbase"}
    stream = _execution_stream(
        unit=unit,
        row_key_kind="session_label" if unit == "day" else "event_timestamp",
    )
    stream["source"] = {"kind": "external", "provider_id": provider}
    stream["session_scope"] = "24x7" if crypto else "regular"
    return {
        "provider": provider,
        "symbols": symbols,
        "start": start,
        "end": end,
        "adjustment_policy": "raw" if crypto else "split_dividend_adjusted",
        "calendar_id": "CRYPTO_24_7" if crypto else "XNYS",
        "timezone": "UTC" if crypto else "America/New_York",
        "session_model": {
            "calendar_id": "CRYPTO_24_7" if crypto else "XNYS",
            "timezone": "UTC" if crypto else "America/New_York",
            "session_scope": "24x7" if crypto else "regular",
        },
        "execution_stream": stream,
    }


def _ohlcv(index: pd.DatetimeIndex, symbol: str) -> dict[str, pd.DataFrame]:
    close = pd.DataFrame(
        {symbol: [100.0 + offset for offset in range(len(index))]},
        index=index,
    )
    return {
        "open": close,
        "high": close + 1.0,
        "low": close - 1.0,
        "close": close,
        "volume": pd.DataFrame(100.0, index=index, columns=[symbol]),
    }


def test_binance_bar_close_uses_exact_typed_boundary(
    tmp_path: Path,
) -> None:
    from dataloader.market_data_bundle import (
        SessionWindow,
        seal_execution_ingress_as_v3,
    )

    ingress = (
        REPO_ROOT
        / "tests"
        / "fixtures"
        / "v230"
        / "cross-market-replay-v1"
        / "tables"
        / "execution_rows.parquet"
    )
    sessions = pd.read_parquet(
        REPO_ROOT
        / "tests"
        / "fixtures"
        / "v230"
        / "cross-market-replay-v1"
        / "tables"
        / "session_windows_xnys.parquet"
    )
    windows = [
        SessionWindow(
            str(row.session_label),
            row.open_timestamp.isoformat().replace("+00:00", "Z"),
            row.close_timestamp.isoformat().replace("+00:00", "Z"),
        )
        for row in sessions.itertuples()
    ]
    bundle = seal_execution_ingress_as_v3(
        ingress_path=ingress,
        session_windows=windows,
        spec={
            "symbols": ["SNDK"],
            "adjustment_policy": "raw",
            "execution_stream": {
                "stream_id": "execution_1d",
                "session_scope": "regular",
                "bar_spec": {"step": 1, "unit": "day"},
                "timestamp_semantics": {
                    "timestamp_convention": "bar_close",
                    "interval_boundary": "left_open_right_closed",
                    "availability_policy": "bar_close",
                },
            },
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
                "session_scope": "regular",
                "rules_version": "fixture-v1",
            },
        },
        provider_id="binance",
        connector_id="binance_rust_v1",
        output_root=tmp_path,
    )
    assert bundle.read_manifest()["schema_version"] == "market_data_bundle.v3"
    assert bundle.load_frames()["close"].index.name == "Time"


def test_market_data_spec_selects_bound_external_execution_stream() -> None:
    from backtester.EngineRequest_backtester import build_engine_request
    from dataloader.market_data_loader import market_data_spec_from_requirements

    config = json.loads(QQQ_DAILY_CONFIG.read_text(encoding="utf-8"))
    config["data"]["end_date"] = "2024-11-30"
    request = build_engine_request(config)
    spec = market_data_spec_from_requirements(
        request["data_requirements"],
        request["strategy"]["stream_binding"],
    )

    assert spec["execution_stream"]["stream_id"] == "execution_daily"
    assert spec["execution_stream"]["bar_spec"]["unit"] == "day"
    assert spec["session_model"] == config["data"]["bar_time"]["session_model"]
    assert "execution_stream" not in request["data_requirements"]["provider_config"]


def test_market_data_spec_rejects_unsupported_monthly_provider_stream() -> None:
    from backtester.EngineRequest_backtester import build_engine_request
    from dataloader.market_data_loader import market_data_spec_from_requirements

    config = json.loads(BTC_CONFIG.read_text(encoding="utf-8"))
    config["data"]["end_date"] = "2024-01-03"
    request = build_engine_request(config)
    request["data_requirements"]["bar_time"]["streams"][0]["bar_spec"]["unit"] = "month"

    with pytest.raises(
        ValueError,
        match="only one-day session_label bars or minute/hour event_timestamp bars",
    ):
        market_data_spec_from_requirements(
            request["data_requirements"],
            request["strategy"]["stream_binding"],
        )
