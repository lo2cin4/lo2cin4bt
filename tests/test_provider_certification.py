from __future__ import annotations

from types import SimpleNamespace
import json
from pathlib import Path

import pandas as pd
import pytest
from jsonschema import Draft202012Validator

from dataloader.futu_loader import FutuMarketDataLoader
from dataloader.ibkr_loader import IBKRMarketDataLoader
from dataloader.market_data_loader import (
    MultiAssetMarketDataLoader,
    provider_timeframe_capability,
)
from dataloader.provider_bar_time import normalize_native_bar_open_keys


REPO_ROOT = Path(__file__).resolve().parents[1]
CAPABILITY_SCHEMA = json.loads(
    (
        REPO_ROOT
        / "backtester"
        / "contracts"
        / "runtime"
        / "provider-timeframe-capability-v1.schema.json"
    ).read_text(encoding="utf-8")
)
RUN_FAILURE_SCHEMA = json.loads(
    (
        REPO_ROOT
        / "backtester"
        / "contracts"
        / "runtime"
        / "run-failure-v1.schema.json"
    ).read_text(encoding="utf-8")
)


def _stream(
    provider: str,
    *,
    step: int = 1,
    unit: str = "minute",
    timestamp_convention: str = "bar_close",
) -> dict:
    row_key_kind = "session_label" if unit == "day" else "event_timestamp"
    return {
        "stream_id": f"execution_{step}_{unit}",
        "role": "execution",
        "source": {"kind": "external", "provider_id": provider},
        "session_scope": "24x7" if provider in {"binance", "coinbase"} else "regular",
        "row_key_kind": row_key_kind,
        "bar_spec": {
            "aggregation": "time",
            "step": step,
            "unit": unit,
            "price_type": "last",
            "alignment": "session_open",
        },
        "timestamp_semantics": {
            "timestamp_convention": timestamp_convention,
            "interval_boundary": "left_open_right_closed",
            "availability_policy": "bar_close",
            "external_execution_sequence_column": "external_execution_sequence",
            "bar_open_time_column": "bar_open_timestamp",
            "bar_close_time_column": "bar_close_timestamp",
            "available_time_column": "available_timestamp",
            "session_label_column": "session_label",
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


def _spec(
    provider: str,
    *,
    step: int = 1,
    unit: str = "minute",
    timestamp_convention: str = "bar_close",
) -> dict:
    is_crypto = provider in {"binance", "coinbase"}
    price_basis = "split_adjusted" if provider == "ibkr" else "raw"
    return {
        "provider": provider,
        "bundle_schema_version": "market_data_bundle.v3",
        "symbols": ["QQQ"],
        "adjustment_policy": price_basis,
        "calendar_id": "CRYPTO_24_7" if is_crypto else "XNYS",
        "timezone": "UTC" if is_crypto else "America/New_York",
        "session_model": {
            "calendar_id": "CRYPTO_24_7" if is_crypto else "XNYS",
            "timezone": "UTC" if is_crypto else "America/New_York",
            "session_scope": "24x7" if is_crypto else "regular",
        },
        "execution_stream": _stream(
            provider,
            step=step,
            unit=unit,
            timestamp_convention=timestamp_convention,
        ),
    }


@pytest.mark.parametrize(
    ("provider", "supported", "unsupported"),
    [
        ("yfinance", (1, "day"), (1, "minute")),
        ("binance", (12, "hour"), (90, "minute")),
        ("coinbase", (6, "hour"), (30, "minute")),
        ("futu", (30, "minute"), (2, "minute")),
        ("ibkr", (15, "minute"), (2, "hour")),
    ],
)
def test_provider_capability_accepts_only_exact_typed_bar_specs(
    provider: str,
    supported: tuple[int, str],
    unsupported: tuple[int, str],
) -> None:
    provider_timeframe_capability(_spec(provider, step=supported[0], unit=supported[1]))

    with pytest.raises(ValueError, match="does not support execution bar_spec"):
        provider_timeframe_capability(
            _spec(provider, step=unsupported[0], unit=unsupported[1])
        )


@pytest.mark.parametrize(
    ("provider", "step", "unit", "expected_depth", "expected_pagination"),
    [
        ("yfinance", 1, "day", ("unbounded", None), ("not_supported", None)),
        ("binance", 1, "minute", ("unbounded", None), ("required", 1000)),
        ("coinbase", 1, "minute", ("unbounded", None), ("required", 300)),
        ("futu", 1, "minute", ("unbounded", None), ("required", 1000)),
        ("ibkr", 1, "minute", ("bounded", 1), ("not_supported", None)),
        ("ibkr", 1, "day", ("bounded", 365), ("not_supported", None)),
    ],
)
def test_provider_capability_contract_is_complete_and_schema_valid(
    provider: str,
    step: int,
    unit: str,
    expected_depth: tuple[str, int | None],
    expected_pagination: tuple[str, int | None],
) -> None:
    payload = provider_timeframe_capability(_spec(provider, step=step, unit=unit))

    Draft202012Validator(CAPABILITY_SCHEMA).validate(payload)
    timeframe = payload["supported_timeframes"][0]
    assert (
        timeframe["history"]["depth"]["kind"],
        timeframe["history"]["depth"]["amount"],
    ) == expected_depth
    assert (
        timeframe["history"]["pagination"]["mode"],
        timeframe["history"]["pagination"]["max_bars_per_request"],
    ) == expected_pagination
    assert timeframe["timestamp_semantics"]["availability"] == "bar_close"
    assert timeframe["quality_policy"] == {
        "missing_bar_policy": (
            "synthesize_zero_volume_carry" if provider == "binance" else "fail"
        ),
        "duplicate_timestamp_policy": "fail",
        "out_of_order_policy": "fail",
    }


@pytest.mark.parametrize(("step", "unit"), [(1, "minute"), (1, "hour"), (1, "week")])
def test_yfinance_rejects_every_non_daily_execution_bar(
    step: int,
    unit: str,
) -> None:
    with pytest.raises(ValueError, match="does not support execution bar_spec"):
        provider_timeframe_capability(_spec("yfinance", step=step, unit=unit))


def test_futu_intraday_native_local_bar_open_becomes_exact_utc_bar_close() -> None:
    frame = pd.DataFrame(
        {
            "time_key": ["2024-03-11 09:30:00", "2024-11-29 09:30:00"],
            "open": [100, 101],
            "high": [102, 103],
            "low": [99, 100],
            "close": [101, 102],
            "volume": [10, 11],
        }
    )

    normalized = FutuMarketDataLoader._normalize_futu_frame(
        frame,
        spec=_spec("futu"),
    )

    assert normalized.index.strftime("%Y-%m-%dT%H:%M:%SZ").tolist() == [
        "2024-03-11T13:31:00Z",
        "2024-11-29T14:31:00Z",
    ]


def test_futu_direct_daily_stays_as_session_labels() -> None:
    frame = pd.DataFrame(
        {
            "time_key": ["2024-03-11 00:00:00", "2024-11-29 00:00:00"],
            "open": [100, 101],
            "high": [102, 103],
            "low": [99, 100],
            "close": [101, 102],
            "volume": [10, 11],
        }
    )

    normalized = FutuMarketDataLoader._normalize_futu_frame(
        frame,
        spec=_spec("futu", unit="day"),
    )

    assert normalized.index.tz is None
    assert normalized.index.strftime("%Y-%m-%d").tolist() == [
        "2024-03-11",
        "2024-11-29",
    ]


def test_ibkr_intraday_utc_bar_open_becomes_exact_utc_bar_close() -> None:
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(
                ["2024-03-11T13:30:00Z", "2024-11-29T14:30:00Z"],
                utc=True,
            ),
            "open": [100, 101],
            "high": [102, 103],
            "low": [99, 100],
            "close": [101, 102],
            "volume": [10, 11],
        }
    )

    normalized = IBKRMarketDataLoader._normalize_ibkr_frame(
        frame,
        spec=_spec("ibkr"),
    )

    assert normalized.index.strftime("%Y-%m-%dT%H:%M:%SZ").tolist() == [
        "2024-03-11T13:31:00Z",
        "2024-11-29T14:31:00Z",
    ]


@pytest.mark.parametrize(
    ("provider", "native_opens", "expected_closes"),
    [
        (
            "futu",
            ["2024-03-11 15:30:00", "2024-11-29 12:30:00"],
            ["2024-03-11T20:00:00Z", "2024-11-29T18:00:00Z"],
        ),
        (
            "ibkr",
            pd.to_datetime(
                ["2024-03-11T19:30:00Z", "2024-11-29T17:30:00Z"],
                utc=True,
            ),
            ["2024-03-11T20:00:00Z", "2024-11-29T18:00:00Z"],
        ),
    ],
)
def test_broker_final_partial_hour_clamps_to_exact_xnys_session_close(
    provider: str,
    native_opens: object,
    expected_closes: list[str],
) -> None:
    time_column = "time_key" if provider == "futu" else "date"
    frame = pd.DataFrame(
        {
            time_column: native_opens,
            "open": [100, 101],
            "high": [102, 103],
            "low": [99, 100],
            "close": [101, 102],
            "volume": [10, 11],
        }
    )

    if provider == "futu":
        normalized = FutuMarketDataLoader._normalize_futu_frame(
            frame,
            spec=_spec("futu", unit="hour"),
        )
    else:
        normalized = IBKRMarketDataLoader._normalize_ibkr_frame(
            frame,
            spec=_spec("ibkr", unit="hour"),
        )

    assert normalized.index.strftime("%Y-%m-%dT%H:%M:%SZ").tolist() == (expected_closes)


def test_xnys_native_bar_open_convention_still_rejects_misalignment() -> None:
    stream = _stream(
        "yfinance",
        unit="hour",
        timestamp_convention="bar_open",
    )

    with pytest.raises(ValueError, match="session-open-aligned"):
        normalize_native_bar_open_keys(
            pd.DatetimeIndex(["2024-03-11T14:00:00Z"]),
            bar_spec=stream["bar_spec"],
            timestamp_convention="bar_open",
            calendar_id="XNYS",
        )


def test_ibkr_intraday_rejects_naive_provider_timestamp() -> None:
    frame = pd.DataFrame(
        {
            "date": ["2024-03-11 09:30:00"],
            "open": [100],
            "high": [102],
            "low": [99],
            "close": [101],
            "volume": [10],
        }
    )

    with pytest.raises(
        ValueError,
        match="timezone-aware UTC timestamps",
    ):
        IBKRMarketDataLoader._normalize_ibkr_frame(
            frame,
            spec=_spec("ibkr"),
        )


def test_ibkr_direct_daily_stays_as_session_labels() -> None:
    frame = pd.DataFrame(
        {
            "date": ["2024-03-11", "2024-11-29"],
            "open": [100, 101],
            "high": [102, 103],
            "low": [99, 100],
            "close": [101, 102],
            "volume": [10, 11],
        }
    )

    normalized = IBKRMarketDataLoader._normalize_ibkr_frame(
        frame,
        spec=_spec("ibkr", unit="day"),
    )

    assert normalized.index.tz is None
    assert normalized.index.strftime("%Y-%m-%d").tolist() == [
        "2024-03-11",
        "2024-11-29",
    ]


def test_ibkr_requests_utc_aware_dates_from_gateway(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict] = []

    class FakeIB:
        def connect(self, *_args, **_kwargs) -> None:
            return None

        def disconnect(self) -> None:
            return None

        def reqHistoricalData(self, _contract, **kwargs):
            calls.append(kwargs)
            return [SimpleNamespace()]

    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(["2024-11-29T14:30:00Z"], utc=True),
            "open": [100],
            "high": [102],
            "low": [99],
            "close": [101],
            "volume": [10],
        }
    )
    fake_module = SimpleNamespace(
        IB=FakeIB,
        Stock=lambda *args: args,
        util=SimpleNamespace(df=lambda _bars: frame),
    )
    monkeypatch.setitem(__import__("sys").modules, "ib_insync", fake_module)

    spec = _spec("ibkr")
    spec.update({"start_date": "2024-11-29", "end_date": "2024-11-30"})
    IBKRMarketDataLoader().load_multi_asset(spec)

    assert calls[0]["formatDate"] == 2
    assert calls[0]["whatToShow"] == "TRADES"


def test_ibkr_dividend_adjusted_basis_selects_adjusted_last(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict] = []

    class FakeIB:
        def connect(self, *_args, **_kwargs) -> None:
            return None

        def disconnect(self) -> None:
            return None

        def reqHistoricalData(self, _contract, **kwargs):
            calls.append(kwargs)
            return [SimpleNamespace()]

    frame = pd.DataFrame(
        {
            "date": ["2024-11-29"],
            "open": [100],
            "high": [102],
            "low": [99],
            "close": [101],
            "volume": [10],
        }
    )
    fake_module = SimpleNamespace(
        IB=FakeIB,
        Stock=lambda *args: args,
        util=SimpleNamespace(df=lambda _bars: frame),
    )
    monkeypatch.setitem(__import__("sys").modules, "ib_insync", fake_module)
    spec = _spec("ibkr", unit="day")
    spec["adjustment_policy"] = "split_dividend_adjusted"
    spec.update({"start_date": "2024-11-29", "end_date": "2024-11-30"})

    IBKRMarketDataLoader().load_multi_asset(spec)

    assert calls[0]["whatToShow"] == "ADJUSTED_LAST"


def test_futu_history_pagination_consumes_every_page() -> None:
    pages = [
        (
            0,
            pd.DataFrame(
                {
                    "time_key": ["2024-11-29 09:30:00"],
                    "open": [100],
                    "high": [102],
                    "low": [99],
                    "close": [101],
                    "volume": [10],
                }
            ),
            b"next",
        ),
        (
            0,
            pd.DataFrame(
                {
                    "time_key": ["2024-11-29 09:31:00"],
                    "open": [101],
                    "high": [103],
                    "low": [100],
                    "close": [102],
                    "volume": [11],
                }
            ),
            None,
        ),
    ]
    calls: list[dict] = []

    class FakeQuoteContext:
        def request_history_kline(self, _code, **kwargs):
            calls.append(kwargs)
            return pages.pop(0)

    frame = FutuMarketDataLoader._request_history_kline(
        quote_ctx=FakeQuoteContext(),
        code="US.QQQ",
        start="2024-11-29",
        end="2024-11-29",
        ktype="K_1M",
        autype="NONE",
        ret_ok=0,
        spec=_spec("futu"),
    )

    assert len(frame) == 2
    assert [call["max_count"] for call in calls] == [1000, 1000]
    assert calls[1]["page_req_key"] == b"next"


def test_retired_python_provider_execution_routes_remain_absent() -> None:
    retired = {
        "_validate_provider_capability",
        "_validate_provider_frames",
        "_event_session_lifecycle",
        "_materialize_provider_time_domain",
        "_download_binance_symbol",
        "_download_coinbase_symbol",
    }
    assert retired.isdisjoint(vars(MultiAssetMarketDataLoader))
