"""Behavioral RED for the four non-dispatched Slice 2.4 Python connectors."""

from __future__ import annotations

import importlib
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from dataloader.market_data_loader import MarketDataContractError


REPO_ROOT = Path(__file__).resolve().parents[1]


def _request(
    provider_id: str,
    *,
    symbols: list[str] | None = None,
    stream_role: str = "execution",
    start: str = "2023-01-01T00:00:00Z",
    end: str = "2025-01-02T00:00:00Z",
) -> dict[str, Any]:
    reference = stream_role == "reference"
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": f"{provider_id}-request",
        "provider_id": provider_id,
        "connector_id": f"{provider_id}_python_v1",
        "stream_role": stream_role,
        "window": {
            "start": start,
            "end_exclusive": end,
            "boundary": "left_closed_right_open",
        },
        "symbols": symbols or (["^KS11"] if reference else ["QQQ"]),
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "split_dividend_adjusted",
        "source_calendar_id": "XKRX" if reference else "XNYS",
        "native_timezone": "Asia/Seoul" if reference else "America/New_York",
        "availability_assumption": (
            {
                "model": "source_session_close_plus_lag",
                "lag": {"value": 0, "unit": "minute"},
                "lag_semantics": "elapsed_after_source_session_close",
                "identity_component": "XKRX:session_close+0m",
                "event_time_field": "native_event_key",
                "source_calendar_field": "source_calendar_id",
                "native_timezone_field": "native_timezone",
            }
            if reference
            else None
        ),
        "feature_id": "kospi_direction" if reference else None,
        "provider_options": {},
    }


def _yf_frame(symbols: list[str], start: str, periods: int = 2) -> pd.DataFrame:
    index = pd.date_range(start, periods=periods, freq="D")
    columns = pd.MultiIndex.from_product(
        [["Open", "High", "Low", "Close", "Volume"], symbols]
    )
    values = [
        [100.0 + column for column in range(len(columns))] for _row in range(periods)
    ]
    return pd.DataFrame(values, index=index, columns=columns)


class _ProbeLock:
    def __init__(self) -> None:
        self.active = False
        self.entries = 0

    def __enter__(self) -> "_ProbeLock":
        assert not self.active
        self.active = True
        self.entries += 1
        return self

    def __exit__(self, *_args: object) -> None:
        self.active = False


def test_yfinance_uses_fixed_windows_global_lock_and_attempt_ledger(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    lock = _ProbeLock()
    calls: list[dict[str, Any]] = []

    class Client:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            assert lock.active, "every initial and retry call must hold the global lock"
            calls.append(dict(kwargs))
            return _yf_frame(list(kwargs["tickers"]), kwargs["start"])

    monkeypatch.setattr(module, "_YFINANCE_DOWNLOAD_LOCK", lock)
    result = module.produce_transport(
        _request("yfinance", symbols=["QQQ", "SQQQ"]),
        scratch_root=tmp_path,
        client=Client(),
        cancellation_check=lambda: False,
    )

    assert [(call["start"].isoformat(), call["end"].isoformat()) for call in calls] == [
        ("2023-01-01T00:00:00+00:00", "2024-01-02T00:00:00+00:00"),
        ("2024-01-02T00:00:00+00:00", "2025-01-02T00:00:00+00:00"),
    ]
    assert all(call["tickers"] == ["QQQ", "SQQQ"] for call in calls)
    assert all(call["threads"] is False for call in calls)
    assert lock.entries == len(calls)
    assert result["trust_state"] == "untrusted_python_transport"
    assert len(result["attempts"]) == len(calls)
    assert result["resource_usage"]["peak_python_live_bytes"] <= 64 * 1024 * 1024


def test_yfinance_partial_retry_stays_same_window_connector_and_price_basis(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    calls: list[dict[str, Any]] = []

    class Client:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            calls.append(dict(kwargs))
            requested = list(kwargs["tickers"])
            returned = ["QQQ"] if len(requested) > 1 else requested
            return _yf_frame(returned, kwargs["start"])

    result = module.produce_transport(
        _request(
            "yfinance",
            symbols=["QQQ", "SQQQ"],
            start="2024-01-01T00:00:00Z",
            end="2024-02-01T00:00:00Z",
        ),
        scratch_root=tmp_path,
        client=Client(),
        cancellation_check=lambda: False,
    )

    assert [call["tickers"] for call in calls] == [["QQQ", "SQQQ"], ["SQQQ"]]
    assert len({(call["start"], call["end"]) for call in calls}) == 1
    assert len({call["auto_adjust"] for call in calls}) == 1
    assert [attempt["reason"] for attempt in result["attempts"]] == [
        "initial",
        "partial_missing_symbols",
    ]
    assert all(
        attempt["connector_id"] == "yfinance_python_v1"
        and attempt["endpoint_family"] == "yfinance.download"
        for attempt in result["attempts"]
    )


def test_futu_processes_one_page_at_a_time_and_rejects_repeated_page_key(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.futu_connector")
    pages = [
        pd.DataFrame(
            {
                "time_key": ["2024-01-02"],
                "open": [1.0],
                "high": [2.0],
                "low": [0.5],
                "close": [1.5],
                "volume": [10],
            }
        ),
        pd.DataFrame(
            {
                "time_key": ["2024-01-03"],
                "open": [1.5],
                "high": [2.5],
                "low": [1.0],
                "close": [2.0],
                "volume": [11],
            }
        ),
    ]

    class QuoteContext:
        calls = 0

        def request_history_kline(
            self, *_args: Any, **_kwargs: Any
        ) -> tuple[int, Any, Any]:
            index = self.calls
            self.calls += 1
            return 0, pages[index], "repeat-key"

    request = _request(
        "futu",
        start="2024-01-02T00:00:00Z",
        end="2024-01-04T00:00:00Z",
    )
    request["price_basis"] = "raw"
    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            quote_context=QuoteContext(),
            cancellation_check=lambda: False,
        )

    assert captured.value.code == "futu_page_cursor_not_advancing"


@dataclass
class _Contract:
    symbol: str
    exchange: str = "SMART"
    currency: str = "USD"
    conId: int = 0


def test_ibkr_qualifies_contract_before_bars_and_never_uses_util_df(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.ibkr_connector")
    events: list[str] = []

    class Client:
        @staticmethod
        def qualifyContracts(contract: _Contract) -> list[_Contract]:
            events.append("qualify")
            contract.conId = 320227571
            return [contract]

        @staticmethod
        def reqHistoricalData(contract: _Contract, **_kwargs: Any) -> list[Any]:
            assert contract.conId == 320227571
            events.append("bars")
            return [
                SimpleNamespace(
                    date=datetime(2024, 1, 2, tzinfo=timezone.utc),
                    open=1.0,
                    high=2.0,
                    low=0.5,
                    close=1.5,
                    volume=10,
                )
            ]

    result = module.produce_transport(
        _request(
            "ibkr",
            start="2024-01-02T00:00:00Z",
            end="2024-01-03T00:00:00Z",
        ),
        scratch_root=tmp_path,
        client=Client(),
        contract_factory=_Contract,
        cancellation_check=lambda: False,
    )

    assert events == ["qualify", "bars"]
    assert (
        result["request_identity"]["provider_contract_identity"]["con_id"] == 320227571
    )
    assert result["resource_usage"]["max_native_response_rows"] <= 8192
    assert "util.df" not in inspect_source(module)


def inspect_source(module: Any) -> str:
    return Path(module.__file__).read_text(encoding="utf-8")


@pytest.mark.parametrize(
    ("provider_id", "module_name", "expected_code"),
    [
        (
            "yfinance",
            "dataloader.connectors.yfinance_connector",
            "yfinance_provider_timeout",
        ),
        ("futu", "dataloader.connectors.futu_connector", "futu_entitlement_denied"),
        ("ibkr", "dataloader.connectors.ibkr_connector", "ibkr_entitlement_denied"),
    ],
)
def test_provider_native_errors_are_typed(
    provider_id: str,
    module_name: str,
    expected_code: str,
) -> None:
    module = importlib.import_module(module_name)

    with pytest.raises(MarketDataContractError) as captured:
        module.map_native_error(module.TEST_NATIVE_ERROR)

    assert captured.value.code == expected_code
    assert captured.value.details["connector_id"] == f"{provider_id}_python_v1"


def test_xlsx_uses_read_only_sheet_iterator_and_rejects_oversized_cell_before_arrow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    calls: list[dict[str, Any]] = []

    class Worksheet:
        @staticmethod
        def iter_rows(*, values_only: bool) -> Any:
            assert values_only is True
            yield ("Time", "QQQ")
            yield ("2024-01-02", "x" * (module.MAX_NATIVE_CELL_BYTES + 1))

    class Workbook:
        sheetnames = ["prices"]

        def __getitem__(self, name: str) -> Worksheet:
            assert name == "prices"
            return Worksheet()

        @staticmethod
        def close() -> None:
            return None

    def load_workbook(_path: Path, **kwargs: Any) -> Workbook:
        calls.append(dict(kwargs))
        return Workbook()

    monkeypatch.setattr(module.openpyxl, "load_workbook", load_workbook)
    request = _request(
        "xlsx",
        start="2024-01-01T00:00:00Z",
        end="2024-02-01T00:00:00Z",
    )
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}

    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            cancellation_check=lambda: False,
        )

    assert captured.value.code == "xlsx_native_cell_limit_exceeded"
    assert calls == [{"read_only": True, "data_only": True}]


def test_spreadsheet_connector_rejects_unknown_legacy_suffix(tmp_path: Path) -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    request = _request(
        "xlsx",
        start="2024-01-01T00:00:00Z",
        end="2024-02-01T00:00:00Z",
    )
    request["provider_options"] = {"path": "legacy.xlsm", "sheet": "prices"}

    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            cancellation_check=lambda: False,
        )

    assert captured.value.code == "xlsx_source_selector_invalid"
    assert not list(tmp_path.iterdir())


def test_xlsx_target_execution_requires_explicit_ohlcv_columns() -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    request = _request("xlsx")
    request["execution_contract"] = "canonical_ohlcv_v1"
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}
    with pytest.raises(MarketDataContractError) as captured:
        module._transport_rows(  # pylint: disable=protected-access
            [("2024-01-02", 100.0)],
            header=("Time", "QQQ"),
            request=request,
        )
    assert captured.value.code == "xlsx_execution_ohlcv_columns_required"


def test_xlsx_target_execution_preserves_all_ohlcv_fields() -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    request = _request("xlsx")
    request["execution_contract"] = "canonical_ohlcv_v1"
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}
    request["symbols"] = ["QQQ"]
    rows = module._transport_rows(  # pylint: disable=protected-access
        [("2024-01-02T00:00:00Z", "QQQ", 100.0, 102.0, 99.0, 101.0, 12.5)],
        header=("Time", "Symbol", "Open", "High", "Low", "Close", "Volume"),
        request=request,
    )
    assert rows == [
        {
            "source_unit_id": "xlsx:prices.xlsx:prices",
            "source_unit_ordinal": 1,
            "symbol": "QQQ",
            "native_event_key": "2024-01-02T00:00:00Z",
            "open": 100.0,
            "high": 102.0,
            "low": 99.0,
            "close": 101.0,
            "volume": 12.5,
            "native_row_ordinal": 1,
        }
    ]


def test_futu_intraday_event_key_is_closed_utc_timestamp() -> None:
    module = importlib.import_module("dataloader.connectors.futu_connector")
    request = _request("futu", start="2024-01-02T14:30:00Z", end="2024-01-02T15:00:00Z")
    request["bar_spec"] = {"aggregation": "time", "step": 5, "unit": "minute"}
    request["native_timezone"] = "America/New_York"
    frame = pd.DataFrame(
        [
            {
                "time_key": "2024-01-02 09:30:00",
                "open": 100,
                "high": 101,
                "low": 99,
                "close": 100.5,
                "volume": 1.5,
            }
        ]
    )
    rows = module._page_rows(  # pylint: disable=protected-access
        frame,
        request=request,
        symbol="QQQ",
        source_unit_id="page-1",
        source_unit_ordinal=1,
    )
    assert rows[0]["native_event_key"] == "2024-01-02T14:35:00Z"


def test_yfinance_daily_event_key_is_canonical_session_label() -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    request = _request("yfinance")
    frame = _yf_frame(["QQQ"], "2024-01-02", periods=1)
    rows = module._rows_from_frame(  # pylint: disable=protected-access
        frame,
        symbols=["QQQ"],
        request=request,
        source_unit_id="window-1",
        source_unit_ordinal=1,
    )
    assert rows[0]["native_event_key"] == "2024-01-02"


def test_ibkr_intraday_event_key_is_closed_utc_timestamp() -> None:
    module = importlib.import_module("dataloader.connectors.ibkr_connector")
    request = _request("ibkr", start="2024-01-02T14:30:00Z", end="2024-01-02T15:00:00Z")
    request["bar_spec"] = {"aggregation": "time", "step": 5, "unit": "minute"}
    request["native_timezone"] = "UTC"
    bar = SimpleNamespace(
        date=datetime(2024, 1, 2, 14, 30),
        open=100,
        high=101,
        low=99,
        close=100.5,
        volume=1.5,
    )
    rows = module._bar_rows(  # pylint: disable=protected-access
        [bar],
        request=request,
        symbol="QQQ",
        source_unit_id="bar-1",
        source_unit_ordinal=1,
    )
    assert rows[0]["native_event_key"] == "2024-01-02T14:35:00Z"


class _SizedFrame(pd.DataFrame):
    """Real DataFrame shape with an observable SDK-native deep-size estimate."""

    _metadata = ["forced_native_bytes"]

    @property
    def _constructor(self) -> type["_SizedFrame"]:
        return _SizedFrame

    def memory_usage(self, *args: Any, **kwargs: Any) -> pd.Series:
        if getattr(self, "forced_native_bytes", None) is not None:
            return pd.Series([self.forced_native_bytes], dtype="int64")
        return super().memory_usage(*args, **kwargs)


class _NoArrowBeforeCapSpy:
    def __init__(self) -> None:
        self.builder_calls = 0
        self.writer_calls = 0

    def new_builder(self, *_args: Any, **_kwargs: Any) -> object:
        self.builder_calls += 1
        raise AssertionError("Arrow builder must not run before native cap acceptance")

    def new_writer(self, *_args: Any, **_kwargs: Any) -> object:
        self.writer_calls += 1
        raise AssertionError("IPC writer must not run before native cap acceptance")


def _inject_no_arrow_spy(
    module: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> _NoArrowBeforeCapSpy:
    spy = _NoArrowBeforeCapSpy()
    monkeypatch.setattr(module, "_new_arrow_builder", spy.new_builder)
    monkeypatch.setattr(module, "_new_ipc_writer", spy.new_writer)
    return spy


def _assert_no_arrow_publication(root: Path) -> None:
    assert not list(root.rglob("*.arrow"))
    assert not list(root.rglob("*manifest*.json"))


@pytest.mark.parametrize(
    ("row_count", "forced_bytes", "expected_code"),
    [
        (8193, 1024, "python_connector_native_row_limit_exceeded"),
        (1, 64 * 1024 * 1024 + 1, "python_connector_native_byte_limit_exceeded"),
    ],
)
def test_yfinance_actual_producer_rejects_native_cap_before_arrow_and_closes_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    row_count: int,
    forced_bytes: int,
    expected_code: str,
) -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    arrow_spy = _inject_no_arrow_spy(module, monkeypatch)
    frame = _SizedFrame(_yf_frame(["QQQ"], "2024-01-01", periods=row_count))
    frame.forced_native_bytes = forced_bytes

    class Client:
        closed = False

        @staticmethod
        def download(**_kwargs: Any) -> pd.DataFrame:
            return frame

        @classmethod
        def close(cls) -> None:
            cls.closed = True

    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            _request(
                "yfinance", start="2024-01-01T00:00:00Z", end="2024-02-01T00:00:00Z"
            ),
            scratch_root=tmp_path,
            client=Client(),
            cancellation_check=lambda: False,
        )

    assert captured.value.code == expected_code
    assert Client.closed
    assert (arrow_spy.builder_calls, arrow_spy.writer_calls) == (0, 0)
    _assert_no_arrow_publication(tmp_path)


@pytest.mark.parametrize(
    ("row_count", "forced_bytes", "expected_code"),
    [
        (8193, 1024, "python_connector_native_row_limit_exceeded"),
        (1, 64 * 1024 * 1024 + 1, "python_connector_native_byte_limit_exceeded"),
    ],
)
def test_futu_actual_producer_rejects_native_cap_before_arrow_and_closes_context(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    row_count: int,
    forced_bytes: int,
    expected_code: str,
) -> None:
    module = importlib.import_module("dataloader.connectors.futu_connector")
    arrow_spy = _inject_no_arrow_spy(module, monkeypatch)
    frame = _SizedFrame(
        {
            "time_key": ["2024-01-02"] * row_count,
            "open": [1.0] * row_count,
            "high": [2.0] * row_count,
            "low": [0.5] * row_count,
            "close": [1.5] * row_count,
            "volume": [10.0] * row_count,
        }
    )
    frame.forced_native_bytes = forced_bytes

    class QuoteContext:
        closed = False

        @staticmethod
        def request_history_kline(*_args: Any, **_kwargs: Any) -> tuple[int, Any, Any]:
            return 0, frame, None

        @classmethod
        def close(cls) -> None:
            cls.closed = True

    request = _request("futu", start="2024-01-01T00:00:00Z", end="2024-02-01T00:00:00Z")
    request["price_basis"] = "raw"
    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            quote_context=QuoteContext(),
            cancellation_check=lambda: False,
        )

    assert captured.value.code == expected_code
    assert QuoteContext.closed
    assert (arrow_spy.builder_calls, arrow_spy.writer_calls) == (0, 0)
    _assert_no_arrow_publication(tmp_path)


@pytest.mark.parametrize(
    ("row_count", "heavy_bytes", "expected_code"),
    [
        (8193, 1024, "python_connector_native_row_limit_exceeded"),
        (1, 64 * 1024 * 1024 + 1, "python_connector_native_byte_limit_exceeded"),
    ],
)
def test_ibkr_actual_producer_rejects_native_cap_before_arrow_and_disconnects(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    row_count: int,
    heavy_bytes: int,
    expected_code: str,
) -> None:
    module = importlib.import_module("dataloader.connectors.ibkr_connector")
    arrow_spy = _inject_no_arrow_spy(module, monkeypatch)

    class Bar(SimpleNamespace):
        def __sizeof__(self) -> int:
            return heavy_bytes

    bars = [
        Bar(
            date=datetime(2024, 1, 2, tzinfo=timezone.utc),
            open=1.0,
            high=2.0,
            low=0.5,
            close=1.5,
            volume=10.0,
        )
        for _ in range(row_count)
    ]

    class Client:
        disconnected = False

        @staticmethod
        def qualifyContracts(contract: _Contract) -> list[_Contract]:
            contract.conId = 320227571
            return [contract]

        @staticmethod
        def reqHistoricalData(*_args: Any, **_kwargs: Any) -> list[Any]:
            return bars

        @classmethod
        def disconnect(cls) -> None:
            cls.disconnected = True

    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            _request("ibkr", start="2024-01-01T00:00:00Z", end="2024-02-01T00:00:00Z"),
            scratch_root=tmp_path,
            client=Client(),
            contract_factory=_Contract,
            cancellation_check=lambda: False,
        )

    assert captured.value.code == expected_code
    assert Client.disconnected
    assert (arrow_spy.builder_calls, arrow_spy.writer_calls) == (0, 0)
    _assert_no_arrow_publication(tmp_path)


def test_xlsx_actual_producer_rejects_native_row_cap_before_arrow_and_closes_workbook(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    arrow_spy = _inject_no_arrow_spy(module, monkeypatch)

    class Worksheet:
        @staticmethod
        def iter_rows(*, values_only: bool) -> Any:
            assert values_only
            yield ("Time", "QQQ")
            for ordinal in range(8193):
                yield (f"2024-01-{ordinal % 28 + 1:02d}", "1.0")

    class Workbook:
        sheetnames = ["prices"]
        closed = False

        def __getitem__(self, _name: str) -> Worksheet:
            return Worksheet()

        @classmethod
        def close(cls) -> None:
            cls.closed = True

    monkeypatch.setattr(
        module.openpyxl,
        "load_workbook",
        lambda *_args, **_kwargs: Workbook(),
    )
    request = _request("xlsx", start="2024-01-01T00:00:00Z", end="2024-02-01T00:00:00Z")
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}
    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            cancellation_check=lambda: False,
        )

    assert captured.value.code == "python_connector_native_row_limit_exceeded"
    assert Workbook.closed
    assert (arrow_spy.builder_calls, arrow_spy.writer_calls) == (0, 0)
    _assert_no_arrow_publication(tmp_path)


def test_xlsx_actual_utf8_bytes_hit_injected_ledger_limit_before_arrow(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")
    arrow_spy = _inject_no_arrow_spy(module, monkeypatch)

    class EncodedByteLedger:
        limit_bytes = 22

        def __init__(self) -> None:
            self.trace: list[tuple[str, int, int]] = []
            self.observed_bytes = 0

        def account_cell(self, value: object) -> int:
            encoded_bytes = len(str(value).encode("utf-8"))
            self.observed_bytes += encoded_bytes
            self.trace.append((str(value), encoded_bytes, self.observed_bytes))
            return self.observed_bytes

    ledger = EncodedByteLedger()

    class Worksheet:
        @staticmethod
        def iter_rows(*, values_only: bool) -> Any:
            assert values_only
            yield ("Time", "QQQ")
            yield ("2024-01-02", "漢字")

    class Workbook:
        sheetnames = ["prices"]
        closed = False

        def __getitem__(self, _name: str) -> Worksheet:
            return Worksheet()

        @classmethod
        def close(cls) -> None:
            cls.closed = True

    monkeypatch.setattr(module.openpyxl, "load_workbook", lambda *_a, **_k: Workbook())
    request = _request("xlsx", start="2024-01-01T00:00:00Z", end="2024-02-01T00:00:00Z")
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}
    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            cancellation_check=lambda: False,
            native_byte_ledger=ledger,
        )

    assert captured.value.code == "python_connector_native_byte_limit_exceeded"
    assert ledger.trace == [
        ("Time", 4, 4),
        ("QQQ", 3, 7),
        ("2024-01-02", 10, 17),
        ("漢字", 6, 23),
    ]
    assert captured.value.details["observed_bytes"] == 23
    assert captured.value.details["limit_bytes"] == 22
    assert Workbook.closed
    assert (arrow_spy.builder_calls, arrow_spy.writer_calls) == (0, 0)
    _assert_no_arrow_publication(tmp_path)


def test_yfinance_dynamic_plan_covers_symbol_window_cartesian_product_exactly_once() -> (
    None
):
    module = importlib.import_module("dataloader.connectors.yfinance_connector")

    class ReservationSpy:
        def __init__(self) -> None:
            self.active: set[str] = set()
            self.reserved: list[str] = []
            self.released: list[str] = []

        def reserve(self, reservation_id: str) -> str:
            assert reservation_id not in self.active
            self.active.add(reservation_id)
            self.reserved.append(reservation_id)
            return reservation_id

        def release(self, reservation_id: str) -> None:
            assert reservation_id in self.active
            self.active.remove(reservation_id)
            self.released.append(reservation_id)

    reservations = ReservationSpy()
    request = _request(
        "yfinance",
        symbols=[f"SYM{index:03d}" for index in range(200)],
        start="2020-01-01T00:00:00Z",
        end="2025-01-01T00:00:00Z",
    )

    units = module.plan_safe_request_units(request, reservation_ledger=reservations)

    assert units
    assert units[0]["window"]["start"] == request["window"]["start"]
    assert units[-1]["window"]["end_exclusive"] == request["window"]["end_exclusive"]
    assert all(unit["estimated_native_rows"] <= 8192 for unit in units)
    assert all(
        unit["estimated_native_bytes"] <= module.MAX_NATIVE_RESPONSE_BYTES
        for unit in units
    )
    assert all(
        unit["estimated_native_rows"]
        == unit["estimated_sessions"] * len(unit["symbols"])
        for unit in units
    )
    assert all(
        left["window"]["end_exclusive"] == right["window"]["start"]
        for left, right in zip(units, units[1:])
        if left["symbols"] == right["symbols"]
    )
    start = datetime.fromisoformat(request["window"]["start"].replace("Z", "+00:00"))
    end = datetime.fromisoformat(
        request["window"]["end_exclusive"].replace("Z", "+00:00")
    )
    expected_windows: list[tuple[str, str]] = []
    cursor = start
    while cursor < end:
        next_cursor = min(cursor + timedelta(days=366), end)
        expected_windows.append(
            (
                cursor.isoformat().replace("+00:00", "Z"),
                next_cursor.isoformat().replace("+00:00", "Z"),
            )
        )
        cursor = next_cursor
    expected = Counter(
        (symbol, window_start, window_end)
        for symbol in request["symbols"]
        for window_start, window_end in expected_windows
    )
    actual = Counter(
        (symbol, unit["window"]["start"], unit["window"]["end_exclusive"])
        for unit in units
        for symbol in unit["symbols"]
    )
    assert actual == expected
    assert all(count == 1 for count in actual.values())
    assert Counter(reservations.reserved) == Counter(reservations.released)
    assert not reservations.active


def test_yfinance_actual_producer_live_cap_is_proven_by_reservation_trace(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")

    class SpyLedger:
        def __init__(self) -> None:
            self.active: dict[str, int] = {}
            self.trace: list[tuple[str, str, int, int, frozenset[str]]] = []
            self.peak = 0

        def reserve(self, category: str, byte_count: int) -> str:
            assert category not in self.active
            self.active[category] = byte_count
            current = sum(self.active.values())
            self.peak = max(self.peak, current)
            self.trace.append(
                ("reserve", category, byte_count, current, frozenset(self.active))
            )
            assert current <= 64 * 1024 * 1024
            return category

        def release(self, reservation: str) -> None:
            byte_count = self.active.pop(reservation)
            self.trace.append(
                (
                    "release",
                    reservation,
                    byte_count,
                    sum(self.active.values()),
                    frozenset(self.active),
                )
            )

    ledger = SpyLedger()

    class Client:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return _yf_frame(list(kwargs["tickers"]), kwargs["start"], periods=3)

    module.produce_transport(
        _request(
            "yfinance",
            start="2024-01-01T00:00:00Z",
            end="2024-02-01T00:00:00Z",
        ),
        scratch_root=tmp_path,
        client=Client(),
        cancellation_check=lambda: False,
        live_byte_ledger=ledger,
    )

    observed = {entry[1] for entry in ledger.trace if entry[0] == "reserve"}
    assert observed >= {
        "native_response",
        "extracted_values",
        "arrow_builder",
        "record_batch",
        "ipc_writer",
    }
    assert any(
        {"native_response", "extracted_values", "arrow_builder"} <= set(entry[4])
        for entry in ledger.trace
    )
    assert any(
        {"record_batch", "ipc_writer"} <= set(entry[4]) for entry in ledger.trace
    )
    assert ledger.peak == max(entry[3] for entry in ledger.trace)
    assert ledger.peak <= 64 * 1024 * 1024
    assert not ledger.active


def test_xlsx_mid_batch_cancel_cleans_exact_scratch_and_publishes_nothing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = importlib.import_module("dataloader.connectors.xlsx_connector")

    class Worksheet:
        @staticmethod
        def iter_rows(*, values_only: bool) -> Any:
            assert values_only
            yield ("Time", "QQQ")
            for day in range(1, 20):
                yield (f"2024-01-{day:02d}", float(day))

    class Workbook:
        sheetnames = ["prices"]

        def __getitem__(self, _name: str) -> Worksheet:
            return Worksheet()

        @staticmethod
        def close() -> None:
            return None

    monkeypatch.setattr(
        module.openpyxl,
        "load_workbook",
        lambda *_args, **_kwargs: Workbook(),
    )
    checks = 0

    def canceled() -> bool:
        nonlocal checks
        checks += 1
        return checks >= 5

    request = _request(
        "xlsx",
        start="2024-01-01T00:00:00Z",
        end="2024-02-01T00:00:00Z",
    )
    request["provider_options"] = {"path": "prices.xlsx", "sheet": "prices"}

    with pytest.raises(MarketDataContractError) as captured:
        module.produce_transport(
            request,
            scratch_root=tmp_path,
            cancellation_check=canceled,
        )

    assert captured.value.code == "python_connector_canceled"
    assert not list(tmp_path.iterdir())
